//! The core's log lines, handed to Python's `logging`.
//!
//! The worker host and the SDK core log with `tracing`. Their lines are
//! queued here and a Python thread writes them to the `orcher.core` logger
//! ([`_next_core_log`]), so they appear wherever the application sends its
//! logs, formatted as it formats them, as Go's and Java's workers do.
//!
//! Only lines from Orcher's own crates are queued, and of those only what
//! [`_set_core_log_level`] lets through: warnings and errors unless debug
//! lines are asked for. With `RUST_LOG` set, the lines it selects are also
//! written to stderr as they were before, for debugging the native side.

use once_cell::sync::Lazy;
use pyo3::prelude::*;
use std::sync::atomic::{AtomicU8, Ordering};
use std::sync::mpsc::{sync_channel, Receiver, SyncSender};
use std::sync::Mutex;
use std::time::Duration;
use tracing::field::{Field, Visit};
use tracing::{Event, Level, Metadata, Subscriber};
use tracing_subscriber::layer::{Context, Layer};

/// The least severe level queued: 1 error, 2 warn, 3 info, 4 debug, 5 trace.
static LEVEL: AtomicU8 = AtomicU8::new(2);

/// Lines not yet written. Past this many, new lines are dropped rather than
/// held: a Python side that stopped reading must not grow memory.
const QUEUED_AT_MOST: usize = 4096;

/// A queued line: its level (as [`LEVEL`] numbers it), target and text.
type Line = (u8, String, String);

static QUEUE: Lazy<(SyncSender<Line>, Mutex<Receiver<Line>>)> = Lazy::new(|| {
    let (sender, receiver) = sync_channel(QUEUED_AT_MOST);
    (sender, Mutex::new(receiver))
});

fn number(level: &Level) -> u8 {
    match *level {
        Level::ERROR => 1,
        Level::WARN => 2,
        Level::INFO => 3,
        Level::DEBUG => 4,
        Level::TRACE => 5,
    }
}

fn queued(metadata: &Metadata<'_>) -> bool {
    metadata.target().starts_with("orcher")
        && number(metadata.level()) <= LEVEL.load(Ordering::Relaxed)
}

/// The layer that queues the core's lines for Python.
pub(crate) struct ToPython;

/// [`ToPython`], filtered on its own: a filter of a plain layer would hold
/// back every other layer's lines too. The level can change while the
/// process runs, so it is asked at each line.
pub(crate) fn to_python<S>() -> impl Layer<S>
where
    S: Subscriber + for<'a> tracing_subscriber::registry::LookupSpan<'a>,
{
    ToPython.with_filter(Queued)
}

/// The filter of [`ToPython`]: the lines [`queued`] lets through.
struct Queued;

impl<S> tracing_subscriber::layer::Filter<S> for Queued {
    fn enabled(&self, metadata: &Metadata<'_>, _ctx: &Context<'_, S>) -> bool {
        queued(metadata)
    }

    fn callsite_enabled(
        &self,
        _metadata: &'static Metadata<'static>,
    ) -> tracing::subscriber::Interest {
        tracing::subscriber::Interest::sometimes()
    }
}

impl<S: Subscriber> Layer<S> for ToPython {
    fn on_event(&self, event: &Event<'_>, _ctx: Context<'_, S>) {
        let metadata = event.metadata();
        if !queued(metadata) {
            return;
        }
        let mut text = Text::default();
        event.record(&mut text);
        let _ = QUEUE.0.try_send((
            number(metadata.level()),
            metadata.target().to_string(),
            text.finish(),
        ));
    }
}

/// An event's message, then its other fields as `name=value`.
#[derive(Default)]
struct Text {
    message: String,
    fields: Vec<String>,
}

impl Text {
    fn finish(self) -> String {
        if self.fields.is_empty() {
            self.message
        } else {
            format!("{} {}", self.message, self.fields.join(" "))
        }
    }
}

impl Visit for Text {
    fn record_str(&mut self, field: &Field, value: &str) {
        if field.name() == "message" {
            self.message = value.to_string();
        } else {
            self.fields.push(format!("{}={}", field.name(), value));
        }
    }

    fn record_debug(&mut self, field: &Field, value: &dyn std::fmt::Debug) {
        if field.name() == "message" {
            self.message = format!("{value:?}");
        } else {
            self.fields.push(format!("{}={:?}", field.name(), value));
        }
    }
}

/// Queue the core's lines from `level` up: 1 error, 2 warn, 3 info, 4 debug,
/// 5 trace.
#[pyfunction]
pub fn _set_core_log_level(level: u8) {
    LEVEL.store(level.clamp(1, 5), Ordering::Relaxed);
}

/// The next queued line of the core, as (level, target, text), waiting up to
/// `timeout` seconds; `None` when none came.
#[pyfunction]
pub fn _next_core_log(py: Python<'_>, timeout: f64) -> Option<Line> {
    py.detach(|| {
        let receiver = QUEUE.1.lock().unwrap_or_else(|e| e.into_inner());
        receiver
            .recv_timeout(Duration::from_secs_f64(timeout.max(0.0)))
            .ok()
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn lines_below_the_level_or_from_elsewhere_are_not_queued() {
        use tracing_subscriber::prelude::*;
        let subscriber = tracing_subscriber::registry().with(to_python());
        tracing::subscriber::with_default(subscriber, || {
            _set_core_log_level(2);
            tracing::info!(target: "orcher_sdk_core::worker", "quiet");
            tracing::warn!(target: "h2::proto", "not ours");
            tracing::warn!(target: "orcher_sdk_core::worker", attempt = 3, "loud");
        });
        let receiver = QUEUE.1.lock().unwrap();
        let line = receiver.try_recv().expect("one line");
        assert_eq!(
            line,
            (
                2,
                "orcher_sdk_core::worker".to_string(),
                "loud attempt=3".to_string()
            )
        );
        assert!(receiver.try_recv().is_err(), "only the one line");
    }
}

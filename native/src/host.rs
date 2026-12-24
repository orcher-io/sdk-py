//! The worker, as a binding over sdk-core's worker host.
//!
//! The host runs one worker's plumbing: core's workflow, task and actor
//! drivers built from one configuration, the worker's registration and
//! heartbeats, sessions, and a draining shutdown. Python pulls work from it
//! when it has room to run some, runs it, and hands back the outcome:
//!
//! - `next_activation` / `complete_activation`: a workflow activation as the
//!   kernel protocol's `RunActivation`, answered with a `RunActivationResult`,
//!   both encoded, as the host's encoded view takes and gives them.
//! - `next_task` / `complete_task`: a task as an `orcher.host.v1`
//!   `TaskAssignment`, answered with a `TaskOutcome`, with `heartbeat`
//!   (a `TaskHeartbeat`, answered with a `HeartbeatAnswer`) and
//!   `task_cancelled` while it runs.
//! - `next_actor_operation` / `complete_actor_operation`: an actor operation
//!   as an `ActorOperation`, answered with an `ActorResult`, with the actor
//!   state calls the operation makes, on the worker's connection.
//!
//! Every message crosses encoded: Python builds and reads them with its own
//! generated code, and this module passes the bytes through.
//!
//! A pull resolves `None` once the host has stopped and handed over
//! everything it took; it never wakes up empty-handed before then.

use std::borrow::Cow;
use std::future::Future;
use std::task::{Context, Poll, Waker};
use std::time::Duration;

use orcher_sdk_core::payload::PayloadSeal;
use orcher_sdk_core::{
    ActorHandler, EncodedHost, Host, HostConfig, PressureLimits, Registrations, StateScope,
};
use pyo3::exceptions::{PyRuntimeError, PyStopIteration, PyValueError};
use pyo3::prelude::*;
use pyo3::IntoPyObjectExt;
use serde::Deserialize;

use crate::seal::PyPayloadSeal;

/// An awaitable that is already done: awaiting it gives its value at once,
/// without a trip through the event loop.
#[pyclass(module = "orcher._native", frozen)]
pub struct Ready {
    value: Py<PyAny>,
}

#[pymethods]
impl Ready {
    fn __await__(slf: Py<Self>) -> Py<Self> {
        slf
    }

    fn __next__(&self, py: Python<'_>) -> PyResult<()> {
        Err(PyStopIteration::new_err((self.value.clone_ref(py),)))
    }
}

/// Runs `future` as an awaitable, answering at once when it is already done.
///
/// Most host calls are done on their first poll: an answer or an outcome is
/// a send on a channel with room, and under load the next piece of work is
/// usually already waiting. Handing those to the runtime would cost a task
/// on it, the GIL taken from a runtime thread and a wakeup of the event loop
/// for each, which is most of the worker's CPU per step. So the future is
/// polled once here, inside the runtime, and given to the runtime only when
/// it has to wait.
fn now_or_later<'py, F, T>(py: Python<'py>, future: F) -> PyResult<Bound<'py, PyAny>>
where
    F: Future<Output = PyResult<T>> + Send + 'static,
    T: for<'a> IntoPyObject<'a> + Send + 'static,
{
    let mut future = Box::pin(future);
    let first = {
        let _runtime = pyo3_async_runtimes::tokio::get_runtime().enter();
        future
            .as_mut()
            .poll(&mut Context::from_waker(Waker::noop()))
    };
    match first {
        Poll::Ready(result) => {
            let value = result?.into_py_any(py)?;
            Ok(Bound::new(py, Ready { value })?.into_any())
        }
        Poll::Pending => pyo3_async_runtimes::tokio::future_into_py(py, future),
    }
}

/// The worker's configuration, as `WorkerHost.start` reads it from JSON.
/// Every option left out keeps the host's default.
#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
struct ConfigJson {
    server_url: String,
    task_queue: String,
    namespace: String,
    identity: Option<String>,
    api_key: Option<String>,
    organization_id: Option<String>,
    version_id: Option<String>,
    tls_ca_cert_path: Option<String>,
    tls_client_cert_path: Option<String>,
    tls_client_key_path: Option<String>,
    max_concurrent_workflows: Option<u32>,
    max_concurrent_tasks: Option<u32>,
    max_concurrent_actor_operations: Option<u32>,
    workflow_pollers: Option<usize>,
    task_pollers: Option<usize>,
    actor_pollers: Option<usize>,
    max_sessions: Option<usize>,
    /// How the worker takes work: `poll` (the default) or `stream`.
    transport: Option<String>,
    shutdown_grace_ms: Option<u64>,
    max_live_runs: Option<usize>,
    verify_activations: Option<bool>,
    max_loop_delay_ms: Option<u64>,
    max_queue_depth: Option<u32>,
    max_memory_bytes: Option<u64>,
    max_cpu: Option<f64>,
    sdk_name: Option<String>,
    sdk_version: Option<String>,
}

/// What the worker runs, as `WorkerHost.start` reads it from JSON.
#[derive(Debug, Default, Deserialize)]
#[serde(default, deny_unknown_fields)]
struct RegistrationsJson {
    workflow_types: Vec<String>,
    task_types: Vec<String>,
    actor_handlers: Vec<ActorHandlerJson>,
}

#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
struct ActorHandlerJson {
    actor_name: String,
    operation: String,
    #[serde(default)]
    shared: bool,
}

/// An API key that is set must be sendable as a header, or it would be
/// dropped and the worker would connect with no credentials at all. A blank
/// one means none.
fn checked_api_key(api_key: Option<String>) -> Result<Option<String>, String> {
    let Some(key) = api_key.filter(|k| !k.trim().is_empty()) else {
        return Ok(None);
    };
    // A header value is visible ASCII, spaces and tabs.
    if !key
        .bytes()
        .all(|b| b == b'\t' || (0x20..=0x7e).contains(&b))
    {
        return Err(
            "api_key contains characters that cannot be sent in the authorization header"
                .to_string(),
        );
    }
    Ok(Some(key))
}

impl ConfigJson {
    /// The host's configuration. `payload_seal` is applied to every payload
    /// the worker exchanges with the engine, on the one connection all its
    /// drivers, its registration and its actor state calls share. It is not
    /// part of the JSON, so that no key is ever in a string.
    fn into_host_config(self, payload_seal: Option<PayloadSeal>) -> Result<HostConfig, String> {
        let defaults = HostConfig::new(&self.server_url, &self.task_queue);
        // TLS follows the URL scheme and the paths, as for the client.
        let tls = crate::tls::tls_from_paths(
            &self.server_url,
            self.tls_ca_cert_path.as_deref(),
            self.tls_client_cert_path.as_deref(),
            self.tls_client_key_path.as_deref(),
        )?;
        let mut config = defaults
            .clone()
            .with_namespace(self.namespace)
            .with_concurrency(
                self.max_concurrent_workflows
                    .unwrap_or(defaults.max_concurrent_workflows),
                self.max_concurrent_tasks
                    .unwrap_or(defaults.max_concurrent_tasks),
                self.max_concurrent_actor_operations
                    .unwrap_or(defaults.max_concurrent_actor_operations),
            )
            .with_pollers(
                self.workflow_pollers.unwrap_or(defaults.workflow_pollers),
                self.task_pollers.unwrap_or(defaults.task_pollers),
                self.actor_pollers.unwrap_or(defaults.actor_pollers),
            )
            .with_sdk(
                self.sdk_name.unwrap_or_default(),
                self.sdk_version.unwrap_or_default(),
            )
            // A workflow failure is marked non-retryable only when the
            // workflow code raised it so (`workflow_failure` in
            // `orcher.worker.activation`).
            .with_protocol_version(orcher_sdk_core::worker_protocol::WORKFLOW_FAILURE_RETRYABILITY)
            // New runs take the kernel's step ids, random values and child
            // ids (`orcher.worker.activation`); runs this SDK started before
            // keep its own.
            .with_step_ids([
                orcher_sdk_core::StepIdScheme::Kernel,
                orcher_sdk_core::StepIdScheme::PythonV0,
            ]);
        if let Some(identity) = self.identity {
            config = config.with_identity(identity);
        }
        if let Some(api_key) = checked_api_key(self.api_key)? {
            config = config.with_api_key(api_key);
        }
        if let Some(organization_id) = self.organization_id {
            config = config.with_organization_id(organization_id);
        }
        if let Some(version_id) = self.version_id {
            config = config.with_version_id(version_id);
        }
        if let Some(tls) = tls {
            config = config.with_tls(tls);
        }
        if let Some(max_sessions) = self.max_sessions {
            config = config.with_max_sessions(max_sessions);
        }
        match self.transport.as_deref() {
            None | Some("poll") => {}
            Some("stream") => config = config.with_transport(orcher_sdk_core::Transport::Stream),
            Some(other) => {
                return Err(format!(
                    "transport must be 'poll' or 'stream', not '{other}'"
                ))
            }
        }
        if let Some(ms) = self.shutdown_grace_ms {
            config = config.with_shutdown_grace(Duration::from_millis(ms));
        }
        // The worker holds runs between activations, and answers a
        // continuation of one it no longer holds as such
        // (`orcher.worker.live`). It holds a run only when the activation
        // says to and drops the runs it is told to release, so the kernel
        // decides which runs are held.
        if let Some(max_runs) = self.max_live_runs {
            config = config.with_live_runs(max_runs).with_kernel_held_live_runs();
        }
        // The SDK runs verify activations (`orcher.worker.activation`), so
        // a worker with a release takes part in release checks of it.
        if self.verify_activations == Some(true) {
            config = config.with_verify_activations();
        }
        // Over any of these the worker claims no new work; the loop delay and
        // queue depth are what the worker reports (`orcher.worker.pressure`).
        let mut limits = PressureLimits::new();
        if let Some(ms) = self.max_loop_delay_ms {
            limits = limits.with_max_loop_delay(Duration::from_millis(ms));
        }
        if let Some(depth) = self.max_queue_depth {
            limits = limits.with_max_queue_depth(depth);
        }
        if let Some(bytes) = self.max_memory_bytes {
            limits = limits.with_max_memory_bytes(bytes);
        }
        if let Some(share) = self.max_cpu {
            limits = limits.with_max_cpu(share);
        }
        config = config.with_pressure_limits(limits);
        if let Some(seal) = payload_seal {
            config.connection = config.connection.with_payload_seal(seal);
        }
        Ok(config)
    }
}

impl RegistrationsJson {
    fn into_registrations(self) -> Registrations {
        Registrations::new(self.workflow_types, self.task_types, [] as [&str; 0])
            .with_actor_handlers(self.actor_handlers.into_iter().map(|handler| {
                if handler.shared {
                    ActorHandler::shared(handler.actor_name, handler.operation)
                } else {
                    ActorHandler::exclusive(handler.actor_name, handler.operation)
                }
            }))
    }
}

fn host_error(what: &str, error: impl std::fmt::Display) -> PyErr {
    PyRuntimeError::new_err(format!("{what}: {error}"))
}

/// An answer the host did not take: `ValueError` for bytes that are not the
/// message it expects, `RuntimeError` for anything else.
fn answer_error(what: &str, error: orcher_sdk_core::Error) -> PyErr {
    match error {
        orcher_sdk_core::Error::Protocol(_) => PyValueError::new_err(error.to_string()),
        error => host_error(what, error),
    }
}

/// A running worker host.
#[pyclass(name = "WorkerHost", frozen)]
pub struct PyWorkerHost {
    host: Host,
    /// The same host, taking and giving its messages encoded, as Python
    /// reads and writes them.
    encoded: EncodedHost,
}

#[pymethods]
impl PyWorkerHost {
    /// `WorkerHost.start(config_json, registrations_json, payload_seal=None) -> Awaitable[WorkerHost]`
    ///
    /// Starts a worker: its drivers, its registration with the engine, and its
    /// actor handlers' registration with the actor service. Raises
    /// `ValueError` for a configuration it cannot use (a TLS file it cannot
    /// read, an API key that cannot be a header), and `RuntimeError` when
    /// nothing is registered, the engine cannot be reached, or the actor
    /// service refuses the handlers.
    ///
    /// `payload_seal` (a `PayloadSeal`) encrypts or compresses every payload
    /// the worker sends and decodes every payload it receives.
    #[staticmethod]
    #[pyo3(signature = (config_json, registrations_json, payload_seal = None))]
    fn start<'py>(
        py: Python<'py>,
        config_json: String,
        registrations_json: String,
        payload_seal: Option<PyRef<'py, PyPayloadSeal>>,
    ) -> PyResult<Bound<'py, PyAny>> {
        let config: ConfigJson = serde_json::from_str(&config_json)
            .map_err(|e| PyValueError::new_err(format!("invalid worker configuration: {e}")))?;
        let registrations: RegistrationsJson = serde_json::from_str(&registrations_json)
            .map_err(|e| PyValueError::new_err(format!("invalid worker registrations: {e}")))?;
        let payload_seal = payload_seal.and_then(|seal| seal.seal());
        let config = config
            .into_host_config(payload_seal)
            .map_err(PyValueError::new_err)?;
        pyo3_async_runtimes::tokio::future_into_py(py, async move {
            let host = Host::start(config, registrations.into_registrations())
                .await
                .map_err(|e| host_error("the worker could not start", e))?;
            let encoded = host.encoded();
            Ok(PyWorkerHost { host, encoded })
        })
    }

    /// The worker's identity, as it registered.
    #[getter]
    fn identity(&self) -> String {
        self.host.config().identity.clone()
    }

    /// `wire_metrics() -> str`
    ///
    /// The worker's measurements so far, as JSON: per gRPC method its calls,
    /// status errors by code, transport errors, retries and latency, and the
    /// activations and tasks it ran.
    fn wire_metrics(&self) -> PyResult<String> {
        serde_json::to_string(&self.host.wire_metrics())
            .map_err(|e| PyRuntimeError::new_err(format!("the measurements did not encode: {e}")))
    }

    /// `next_activation() -> Awaitable[bytes | None]`
    ///
    /// The next workflow activation, an encoded `RunActivation`; `None` once
    /// the worker has stopped and handed over every activation it took.
    fn next_activation<'py>(&self, py: Python<'py>) -> PyResult<Bound<'py, PyAny>> {
        let host = self.encoded.clone();
        now_or_later(py, async move {
            Ok(host
                .next_activation()
                .await
                .map(Cow::<'static, [u8]>::Owned))
        })
    }

    /// `complete_activation(result: bytes) -> Awaitable[None]`
    ///
    /// Answers an activation with its encoded `RunActivationResult`. Raises
    /// `ValueError` for bytes that are not one, and `RuntimeError` for an
    /// answer the host does not take (the activation was already answered,
    /// or the worker stopped).
    fn complete_activation<'py>(
        &self,
        py: Python<'py>,
        result: &[u8],
    ) -> PyResult<Bound<'py, PyAny>> {
        let answer = result.to_vec();
        let host = self.encoded.clone();
        now_or_later(py, async move {
            host.complete_activation(&answer)
                .await
                .map_err(|e| answer_error("the activation's answer was not taken", e))
        })
    }

    /// `checkpoint_activation(progress: bytes) -> None`
    ///
    /// Hands over the calls the workflow's code has made so far in an
    /// activation it is still running, an encoded `RunActivationResult` whose
    /// commands are every call so far, in issue order, as the answer will
    /// carry them. Call it when an inline step finishes: the engine records
    /// its result at once, so a crash later in the activation does not run
    /// the step again. Never waits. Raises `ValueError` for bytes that are not
    /// one, and `RuntimeError` for an activation the host does not hold.
    fn checkpoint_activation(&self, progress: &[u8]) -> PyResult<()> {
        self.encoded
            .checkpoint_activation(progress)
            .map_err(|e| answer_error("the calls made so far were not taken", e))
    }

    /// The worker no longer holds `run_id`'s code: its next activation is a
    /// full one. Never waits.
    fn release_run(&self, run_id: &str) {
        self.encoded.release_run(run_id);
    }

    /// `report_pressure(pressure: bytes) -> None`
    ///
    /// How loaded the event loop is, an encoded `Pressure`: with a loop
    /// delay or queue depth limit set, the worker claims no new work while a
    /// report is over one. Never waits. Raises `ValueError` for bytes that
    /// are not one.
    fn report_pressure(&self, pressure: &[u8]) -> PyResult<()> {
        self.encoded
            .report_pressure(pressure)
            .map_err(|e| PyValueError::new_err(format!("not a pressure report: {e}")))
    }

    /// `next_task() -> Awaitable[bytes | None]`
    ///
    /// The next task, an encoded `TaskAssignment`; `None` once the worker has
    /// stopped and handed
    /// over every task it took. The built-in session tasks are run by the
    /// host and never handed over.
    fn next_task<'py>(&self, py: Python<'py>) -> PyResult<Bound<'py, PyAny>> {
        let host = self.encoded.clone();
        now_or_later(py, async move {
            Ok(host.next_task().await.map(Cow::<'static, [u8]>::Owned))
        })
    }

    /// `heartbeat(heartbeat: bytes) -> bytes`
    ///
    /// Records a heartbeat from a running task's code, an encoded
    /// `orcher.host.v1.TaskHeartbeat` whose details are sent with the next
    /// heartbeat due, and answers with an encoded `HeartbeatAnswer`: whether
    /// the task has been asked to cancel, which a task the host does not hold
    /// never has. Never waits: the host heartbeats every task it handed over on
    /// its own. Raises `ValueError` for bytes that are not a `TaskHeartbeat`.
    fn heartbeat(&self, heartbeat: &[u8]) -> PyResult<Cow<'static, [u8]>> {
        self.encoded
            .heartbeat(heartbeat)
            .map(Cow::Owned)
            .map_err(|e| answer_error("the heartbeat was not taken", e))
    }

    /// `task_cancelled(token: bytes) -> Awaitable[bool]`
    ///
    /// Resolves `True` once a running task is asked to cancel (its workflow
    /// was cancelled, the attempt is no longer running, or the worker is
    /// stopping past its grace), and `False` once its outcome is reported (at
    /// once for a task the host does not hold).
    fn task_cancelled<'py>(&self, py: Python<'py>, token: Vec<u8>) -> PyResult<Bound<'py, PyAny>> {
        let host = self.encoded.clone();
        now_or_later(py, async move { Ok(host.task_cancelled(&token).await) })
    }

    /// `complete_task(outcome: bytes) -> Awaitable[None]`
    ///
    /// Reports how a task ended, an encoded `orcher.host.v1.TaskOutcome`: its
    /// result, or its failure, whose type and `non_retryable` the engine
    /// decides a retry from. Raises `ValueError` for bytes that are not one,
    /// and `RuntimeError` for an outcome the host does not take.
    fn complete_task<'py>(&self, py: Python<'py>, outcome: &[u8]) -> PyResult<Bound<'py, PyAny>> {
        let outcome = outcome.to_vec();
        let host = self.encoded.clone();
        now_or_later(py, async move {
            host.complete_task(&outcome)
                .await
                .map_err(|e| answer_error("the task's outcome was not taken", e))
        })
    }

    /// `append_stream(append: bytes) -> Awaitable[bytes]`
    ///
    /// Appends chunks to a stream, an encoded `orcher.host.v1.StreamAppend`
    /// from a running task or an exclusive actor operation, and resolves to
    /// an encoded `StreamAppended`: each chunk's offset, and whether the task
    /// has been asked to cancel. The host resends a write that did not get
    /// through, so each chunk is sent once. Raises `ValueError` for bytes that
    /// are not one, and `RuntimeError` for a writer the host does not hold.
    fn append_stream<'py>(&self, py: Python<'py>, append: &[u8]) -> PyResult<Bound<'py, PyAny>> {
        let append = append.to_vec();
        let host = self.encoded.clone();
        now_or_later(py, async move {
            host.append_stream(&append)
                .await
                .map(Cow::<'static, [u8]>::Owned)
                .map_err(|e| answer_error("the stream write was not taken", e))
        })
    }

    /// `next_actor_operation() -> Awaitable[bytes | None]`
    ///
    /// The next actor operation, an encoded `orcher.host.v1.ActorOperation`;
    /// `None` once the worker has stopped.
    fn next_actor_operation<'py>(&self, py: Python<'py>) -> PyResult<Bound<'py, PyAny>> {
        let host = self.encoded.clone();
        pyo3_async_runtimes::tokio::future_into_py(py, async move {
            Ok(host
                .next_actor_operation()
                .await
                .map(Cow::<'static, [u8]>::Owned))
        })
    }

    /// `complete_actor_operation(result: bytes) -> Awaitable[None]`
    ///
    /// Reports how an actor operation ended, an encoded
    /// `orcher.host.v1.ActorResult`: its result or its failure. Raises
    /// `ValueError` for bytes that are not one, and `RuntimeError` for a
    /// result the host does not take.
    fn complete_actor_operation<'py>(
        &self,
        py: Python<'py>,
        result: &[u8],
    ) -> PyResult<Bound<'py, PyAny>> {
        let result = result.to_vec();
        let host = self.encoded.clone();
        pyo3_async_runtimes::tokio::future_into_py(py, async move {
            host.complete_actor_operation(&result)
                .await
                .map_err(|e| answer_error("the actor operation's result was not taken", e))
        })
    }

    /// `actor_get_state(actor_name, key, state_key, execution_id) -> Awaitable[bytes | None]`
    ///
    /// One key of an actor's state; `None` when it is not set.
    fn actor_get_state<'py>(
        &self,
        py: Python<'py>,
        actor_name: String,
        key: String,
        state_key: String,
        execution_id: String,
    ) -> PyResult<Bound<'py, PyAny>> {
        let host = self.host.clone();
        pyo3_async_runtimes::tokio::future_into_py(py, async move {
            let scope = StateScope::new(actor_name, key, execution_id);
            let value = host
                .get_actor_state(&scope, &state_key)
                .await
                .map_err(|e| host_error("reading actor state", e))?;
            Ok(value.map(|value| value.value))
        })
    }

    /// `actor_set_state(actor_name, key, state_key, value, execution_id, operation_id="") -> Awaitable[None]`
    ///
    /// Writes one key of an actor's state, on behalf of operation
    /// `operation_id` (empty outside an operation): the engine refuses a
    /// write from an operation it is no longer running on the instance.
    #[pyo3(signature = (actor_name, key, state_key, value, execution_id, operation_id = String::new()))]
    #[allow(clippy::too_many_arguments)]
    fn actor_set_state<'py>(
        &self,
        py: Python<'py>,
        actor_name: String,
        key: String,
        state_key: String,
        value: Vec<u8>,
        execution_id: String,
        operation_id: String,
    ) -> PyResult<Bound<'py, PyAny>> {
        let host = self.host.clone();
        pyo3_async_runtimes::tokio::future_into_py(py, async move {
            let scope =
                StateScope::new(actor_name, key, execution_id).with_operation_id(operation_id);
            host.set_actor_state(&scope, &state_key, value, None)
                .await
                .map(|_version| ())
                .map_err(|e| host_error("writing actor state", e))
        })
    }

    /// `actor_delete_state(actor_name, key, state_key, execution_id, operation_id="") -> Awaitable[bool]`
    ///
    /// Deletes one key of an actor's state, on behalf of operation
    /// `operation_id` as `actor_set_state` writes; resolves whether it was
    /// set.
    #[pyo3(signature = (actor_name, key, state_key, execution_id, operation_id = String::new()))]
    fn actor_delete_state<'py>(
        &self,
        py: Python<'py>,
        actor_name: String,
        key: String,
        state_key: String,
        execution_id: String,
        operation_id: String,
    ) -> PyResult<Bound<'py, PyAny>> {
        let host = self.host.clone();
        pyo3_async_runtimes::tokio::future_into_py(py, async move {
            let scope =
                StateScope::new(actor_name, key, execution_id).with_operation_id(operation_id);
            host.delete_actor_state(&scope, &state_key)
                .await
                .map_err(|e| host_error("deleting actor state", e))
        })
    }

    /// `actor_list_state_keys(actor_name, key, execution_id, prefix) -> Awaitable[list[str]]`
    ///
    /// The keys of an actor's state that start with `prefix`.
    fn actor_list_state_keys<'py>(
        &self,
        py: Python<'py>,
        actor_name: String,
        key: String,
        execution_id: String,
        prefix: String,
    ) -> PyResult<Bound<'py, PyAny>> {
        let host = self.host.clone();
        pyo3_async_runtimes::tokio::future_into_py(py, async move {
            let scope = StateScope::new(actor_name, key, execution_id);
            host.actor_state_keys(&scope, &prefix)
                .await
                .map_err(|e| host_error("listing actor state keys", e))
        })
    }

    /// `shutdown() -> Awaitable[None]`
    ///
    /// Stops the worker: it stops claiming work, gives the work running its
    /// shutdown grace to finish, hands back the activations still unanswered,
    /// asks the tasks still running to cancel, closes its sessions and
    /// deregisters. Pulls then resolve `None`. A second call resolves at once.
    fn shutdown<'py>(&self, py: Python<'py>) -> PyResult<Bound<'py, PyAny>> {
        let host = self.host.clone();
        pyo3_async_runtimes::tokio::future_into_py(py, async move {
            host.shutdown().await;
            Ok(())
        })
    }

    fn __repr__(&self) -> String {
        let config = self.host.config();
        format!(
            "WorkerHost(server_url='{}', namespace='{}', task_queue='{}', identity='{}')",
            config.connection.url, config.connection.namespace, config.task_queue, config.identity
        )
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn config(json: &str) -> Result<HostConfig, String> {
        serde_json::from_str::<ConfigJson>(json)
            .map_err(|e| e.to_string())?
            .into_host_config(None)
    }

    #[test]
    fn the_transport_is_poll_unless_stream_is_asked_for() {
        let with = |transport: &str| {
            config(&format!(
                r#"{{ "server_url": "http://x:1", "task_queue": "q", "namespace": "n"{transport} }}"#
            ))
        };
        assert_eq!(
            with("").unwrap().transport,
            orcher_sdk_core::Transport::Poll
        );
        assert_eq!(
            with(r#", "transport": "poll""#).unwrap().transport,
            orcher_sdk_core::Transport::Poll
        );
        assert_eq!(
            with(r#", "transport": "stream""#).unwrap().transport,
            orcher_sdk_core::Transport::Stream
        );
        assert!(with(r#", "transport": "grpc""#).is_err());
    }

    #[test]
    fn the_host_connects_with_the_payload_seal() {
        let json = r#"{ "server_url": "http://x:1", "task_queue": "q", "namespace": "n" }"#;
        let seal = crate::seal::build_seal(Some(&[7u8; 32]), Some("k1"), &[], Some("gzip"))
            .unwrap()
            .expect("a seal");
        let sealed = serde_json::from_str::<ConfigJson>(json)
            .unwrap()
            .into_host_config(Some(seal))
            .unwrap();
        assert!(sealed.connection.payload_seal.is_some());
        // Without one, payloads are sent as they are.
        assert!(config(json).unwrap().connection.payload_seal.is_none());
    }

    /// A key has no place in the JSON, where it would be a string that can
    /// be printed.
    #[test]
    fn the_json_configuration_takes_no_key() {
        for option in ["encryption", "key", "payload_seal", "compression"] {
            let json = format!(
                r#"{{ "server_url": "http://x:1", "task_queue": "q", "namespace": "n", "{option}": "x" }}"#
            );
            assert!(config(&json).is_err(), "{option}");
        }
    }

    #[test]
    fn a_configuration_maps_every_option_onto_the_host() {
        let config = config(
            r#"{
                "server_url": "http://localhost:50051",
                "task_queue": "orders",
                "namespace": "shop",
                "identity": "worker-1",
                "api_key": "key",
                "organization_id": "org",
                "version_id": "v7",
                "max_concurrent_workflows": 3,
                "max_concurrent_tasks": 4,
                "max_concurrent_actor_operations": 5,
                "workflow_pollers": 6,
                "task_pollers": 7,
                "actor_pollers": 8,
                "max_sessions": 9,
                "shutdown_grace_ms": 2500,
                "max_live_runs": 7,
                "verify_activations": true,
                "max_loop_delay_ms": 250,
                "max_queue_depth": 40,
                "max_memory_bytes": 1000,
                "max_cpu": 0.5,
                "sdk_name": "python",
                "sdk_version": "1.2.3"
            }"#,
        )
        .unwrap();
        assert_eq!(config.connection.url, "http://localhost:50051");
        assert_eq!(config.task_queue, "orders");
        assert_eq!(config.connection.namespace, "shop");
        assert_eq!(config.identity, "worker-1");
        assert_eq!(config.connection.api_key.as_deref(), Some("key"));
        assert_eq!(config.connection.organization_id.as_deref(), Some("org"));
        assert_eq!(config.version_id.as_deref(), Some("v7"));
        assert!(config.connection.tls.is_none());
        assert_eq!(
            (
                config.max_concurrent_workflows,
                config.max_concurrent_tasks,
                config.max_concurrent_actor_operations
            ),
            (3, 4, 5)
        );
        assert_eq!(
            (
                config.workflow_pollers,
                config.task_pollers,
                config.actor_pollers
            ),
            (6, 7, 8)
        );
        assert_eq!(config.max_sessions, 9);
        assert_eq!(config.shutdown_grace, Duration::from_millis(2500));
        assert_eq!(config.max_live_runs, 7);
        assert!(config.kernel_holds_live_runs);
        assert!(config.verify_activations);
        assert_eq!(
            config.pressure_limits,
            PressureLimits::new()
                .with_max_loop_delay(Duration::from_millis(250))
                .with_max_queue_depth(40)
                .with_max_memory_bytes(1000)
                .with_max_cpu(0.5)
        );
        assert_eq!(
            (config.sdk_name.as_str(), config.sdk_version.as_str()),
            ("python", "1.2.3")
        );
    }

    #[test]
    fn unset_options_keep_the_host_defaults() {
        let config = config(
            r#"{ "server_url": "http://x:1", "task_queue": "q", "namespace": "n",
                 "version_id": " ", "api_key": "  " }"#,
        )
        .unwrap();
        let defaults = HostConfig::new("http://x:1", "q");
        assert_eq!(
            config.max_concurrent_workflows,
            defaults.max_concurrent_workflows
        );
        assert_eq!(config.task_pollers, defaults.task_pollers);
        assert_eq!(config.shutdown_grace, defaults.shutdown_grace);
        assert!(config.identity.starts_with("orcher-worker-"));
        // A blank release is no release, and a blank key no key.
        assert!(config.version_id.is_none());
        assert!(config.connection.api_key.is_none());
    }

    /// The worker reports that its workflow failures carry the mark the
    /// workflow code raised.
    #[test]
    fn the_worker_reports_meaningful_workflow_failure_marks() {
        let config =
            config(r#"{ "server_url": "http://x:1", "task_queue": "q", "namespace": "n" }"#)
                .unwrap();
        assert_eq!(
            config.protocol_version,
            orcher_sdk_core::worker_protocol::WORKFLOW_FAILURE_RETRYABILITY
        );
    }

    #[test]
    fn https_means_tls_on_the_system_trust_store() {
        let tls = config(r#"{ "server_url": "https://x:1", "task_queue": "q", "namespace": "n" }"#)
            .unwrap()
            .connection
            .tls
            .expect("tls");
        assert!(tls.ca_cert.is_none() && tls.client_cert.is_none());
    }

    #[test]
    fn what_cannot_be_used_is_refused_rather_than_dropped() {
        for json in [
            // A key that cannot be a header would be sent as no key.
            r#"{ "server_url": "http://x:1", "task_queue": "q", "namespace": "n", "api_key": "a\nb" }"#,
            r#"{ "server_url": "http://x:1", "task_queue": "q", "namespace": "n",
                 "tls_ca_cert_path": "/no/such/file.pem" }"#,
            r#"{ "server_url": "http://x:1", "task_queue": "q", "namespace": "n",
                 "tls_client_cert_path": "/a.pem" }"#,
            r#"{ "server_url": "http://x:1", "task_queue": "q", "namespace": "n", "poll_ms": 1 }"#,
        ] {
            assert!(config(json).is_err(), "{json}");
        }
    }

    #[test]
    fn registrations_carry_actor_handlers_with_their_modes() {
        let registrations: RegistrationsJson = serde_json::from_str(
            r#"{ "workflow_types": ["wf"], "task_types": ["t"],
                 "actor_handlers": [
                   { "actor_name": "Cart", "operation": "add" },
                   { "actor_name": "Cart", "operation": "total", "shared": true }
                 ] }"#,
        )
        .unwrap();
        let registrations = registrations.into_registrations();
        assert_eq!(registrations.workflow_types, ["wf"]);
        assert_eq!(registrations.task_types, ["t"]);
        assert_eq!(registrations.actor_types, ["Cart"]);
        assert_eq!(
            registrations.actor_handlers,
            [
                ActorHandler::exclusive("Cart", "add"),
                ActorHandler::shared("Cart", "total")
            ]
        );
    }
}

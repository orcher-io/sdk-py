from google.protobuf import duration_pb2 as _duration_pb2
from google.protobuf import timestamp_pb2 as _timestamp_pb2
from . import kernel_pb2 as _kernel_pb2
from google.protobuf.internal import containers as _containers
from google.protobuf.internal import enum_type_wrapper as _enum_type_wrapper
from google.protobuf import descriptor as _descriptor
from google.protobuf import message as _message
from typing import ClassVar as _ClassVar, Iterable as _Iterable, Mapping as _Mapping, Optional as _Optional, Union as _Union

DESCRIPTOR: _descriptor.FileDescriptor

class ActorMode(int, metaclass=_enum_type_wrapper.EnumTypeWrapper):
    __slots__ = []
    ACTOR_MODE_UNSPECIFIED: _ClassVar[ActorMode]
    ACTOR_MODE_EXCLUSIVE: _ClassVar[ActorMode]
    ACTOR_MODE_SHARED: _ClassVar[ActorMode]

class PayloadCompression(int, metaclass=_enum_type_wrapper.EnumTypeWrapper):
    __slots__ = []
    PAYLOAD_COMPRESSION_NONE: _ClassVar[PayloadCompression]
    PAYLOAD_COMPRESSION_GZIP: _ClassVar[PayloadCompression]

class Transport(int, metaclass=_enum_type_wrapper.EnumTypeWrapper):
    __slots__ = []
    TRANSPORT_POLL: _ClassVar[Transport]
    TRANSPORT_STREAM: _ClassVar[Transport]

class LogLevel(int, metaclass=_enum_type_wrapper.EnumTypeWrapper):
    __slots__ = []
    LOG_LEVEL_UNSPECIFIED: _ClassVar[LogLevel]
    LOG_LEVEL_TRACE: _ClassVar[LogLevel]
    LOG_LEVEL_DEBUG: _ClassVar[LogLevel]
    LOG_LEVEL_INFO: _ClassVar[LogLevel]
    LOG_LEVEL_WARN: _ClassVar[LogLevel]
    LOG_LEVEL_ERROR: _ClassVar[LogLevel]
ACTOR_MODE_UNSPECIFIED: ActorMode
ACTOR_MODE_EXCLUSIVE: ActorMode
ACTOR_MODE_SHARED: ActorMode
PAYLOAD_COMPRESSION_NONE: PayloadCompression
PAYLOAD_COMPRESSION_GZIP: PayloadCompression
TRANSPORT_POLL: Transport
TRANSPORT_STREAM: Transport
LOG_LEVEL_UNSPECIFIED: LogLevel
LOG_LEVEL_TRACE: LogLevel
LOG_LEVEL_DEBUG: LogLevel
LOG_LEVEL_INFO: LogLevel
LOG_LEVEL_WARN: LogLevel
LOG_LEVEL_ERROR: LogLevel

class TaskAssignment(_message.Message):
    __slots__ = ["token", "task_id", "task_type", "run", "input", "attempt", "attempt_timeout", "heartbeat_timeout", "headers", "rate_limit"]
    class HeadersEntry(_message.Message):
        __slots__ = ["key", "value"]
        KEY_FIELD_NUMBER: _ClassVar[int]
        VALUE_FIELD_NUMBER: _ClassVar[int]
        key: str
        value: _kernel_pb2.Payload
        def __init__(self, key: _Optional[str] = ..., value: _Optional[_Union[_kernel_pb2.Payload, _Mapping]] = ...) -> None: ...
    TOKEN_FIELD_NUMBER: _ClassVar[int]
    TASK_ID_FIELD_NUMBER: _ClassVar[int]
    TASK_TYPE_FIELD_NUMBER: _ClassVar[int]
    RUN_FIELD_NUMBER: _ClassVar[int]
    INPUT_FIELD_NUMBER: _ClassVar[int]
    ATTEMPT_FIELD_NUMBER: _ClassVar[int]
    ATTEMPT_TIMEOUT_FIELD_NUMBER: _ClassVar[int]
    HEARTBEAT_TIMEOUT_FIELD_NUMBER: _ClassVar[int]
    HEADERS_FIELD_NUMBER: _ClassVar[int]
    RATE_LIMIT_FIELD_NUMBER: _ClassVar[int]
    token: bytes
    task_id: str
    task_type: str
    run: _kernel_pb2.RunRef
    input: _containers.RepeatedCompositeFieldContainer[_kernel_pb2.Payload]
    attempt: int
    attempt_timeout: _duration_pb2.Duration
    heartbeat_timeout: _duration_pb2.Duration
    headers: _containers.MessageMap[str, _kernel_pb2.Payload]
    rate_limit: _kernel_pb2.RateLimit
    def __init__(self, token: _Optional[bytes] = ..., task_id: _Optional[str] = ..., task_type: _Optional[str] = ..., run: _Optional[_Union[_kernel_pb2.RunRef, _Mapping]] = ..., input: _Optional[_Iterable[_Union[_kernel_pb2.Payload, _Mapping]]] = ..., attempt: _Optional[int] = ..., attempt_timeout: _Optional[_Union[_duration_pb2.Duration, _Mapping]] = ..., heartbeat_timeout: _Optional[_Union[_duration_pb2.Duration, _Mapping]] = ..., headers: _Optional[_Mapping[str, _kernel_pb2.Payload]] = ..., rate_limit: _Optional[_Union[_kernel_pb2.RateLimit, _Mapping]] = ...) -> None: ...

class TaskHeartbeat(_message.Message):
    __slots__ = ["token", "details"]
    TOKEN_FIELD_NUMBER: _ClassVar[int]
    DETAILS_FIELD_NUMBER: _ClassVar[int]
    token: bytes
    details: _kernel_pb2.Payload
    def __init__(self, token: _Optional[bytes] = ..., details: _Optional[_Union[_kernel_pb2.Payload, _Mapping]] = ...) -> None: ...

class HeartbeatAnswer(_message.Message):
    __slots__ = ["cancel_requested"]
    CANCEL_REQUESTED_FIELD_NUMBER: _ClassVar[int]
    cancel_requested: bool
    def __init__(self, cancel_requested: bool = ...) -> None: ...

class TaskOutcome(_message.Message):
    __slots__ = ["token", "value", "failure", "rate_limit_used_cost", "rate_limited_for", "usage"]
    TOKEN_FIELD_NUMBER: _ClassVar[int]
    VALUE_FIELD_NUMBER: _ClassVar[int]
    FAILURE_FIELD_NUMBER: _ClassVar[int]
    RATE_LIMIT_USED_COST_FIELD_NUMBER: _ClassVar[int]
    RATE_LIMITED_FOR_FIELD_NUMBER: _ClassVar[int]
    USAGE_FIELD_NUMBER: _ClassVar[int]
    token: bytes
    value: _kernel_pb2.Payload
    failure: _kernel_pb2.Failure
    rate_limit_used_cost: int
    rate_limited_for: _duration_pb2.Duration
    usage: TaskUsage
    def __init__(self, token: _Optional[bytes] = ..., value: _Optional[_Union[_kernel_pb2.Payload, _Mapping]] = ..., failure: _Optional[_Union[_kernel_pb2.Failure, _Mapping]] = ..., rate_limit_used_cost: _Optional[int] = ..., rate_limited_for: _Optional[_Union[_duration_pb2.Duration, _Mapping]] = ..., usage: _Optional[_Union[TaskUsage, _Mapping]] = ...) -> None: ...

class TaskUsage(_message.Message):
    __slots__ = ["input_tokens", "output_tokens", "finish_reason", "cost_micro_usd", "cost_micros", "currency"]
    INPUT_TOKENS_FIELD_NUMBER: _ClassVar[int]
    OUTPUT_TOKENS_FIELD_NUMBER: _ClassVar[int]
    FINISH_REASON_FIELD_NUMBER: _ClassVar[int]
    COST_MICRO_USD_FIELD_NUMBER: _ClassVar[int]
    COST_MICROS_FIELD_NUMBER: _ClassVar[int]
    CURRENCY_FIELD_NUMBER: _ClassVar[int]
    input_tokens: int
    output_tokens: int
    finish_reason: str
    cost_micro_usd: int
    cost_micros: int
    currency: str
    def __init__(self, input_tokens: _Optional[int] = ..., output_tokens: _Optional[int] = ..., finish_reason: _Optional[str] = ..., cost_micro_usd: _Optional[int] = ..., cost_micros: _Optional[int] = ..., currency: _Optional[str] = ...) -> None: ...

class StreamAppend(_message.Message):
    __slots__ = ["task_token", "actor_operation", "chunks"]
    TASK_TOKEN_FIELD_NUMBER: _ClassVar[int]
    ACTOR_OPERATION_FIELD_NUMBER: _ClassVar[int]
    CHUNKS_FIELD_NUMBER: _ClassVar[int]
    task_token: bytes
    actor_operation: ActorOperationRef
    chunks: _containers.RepeatedCompositeFieldContainer[StreamChunk]
    def __init__(self, task_token: _Optional[bytes] = ..., actor_operation: _Optional[_Union[ActorOperationRef, _Mapping]] = ..., chunks: _Optional[_Iterable[_Union[StreamChunk, _Mapping]]] = ...) -> None: ...

class ActorOperationRef(_message.Message):
    __slots__ = ["operation_id", "execution_id"]
    OPERATION_ID_FIELD_NUMBER: _ClassVar[int]
    EXECUTION_ID_FIELD_NUMBER: _ClassVar[int]
    operation_id: str
    execution_id: str
    def __init__(self, operation_id: _Optional[str] = ..., execution_id: _Optional[str] = ...) -> None: ...

class StreamChunk(_message.Message):
    __slots__ = ["stream", "data"]
    STREAM_FIELD_NUMBER: _ClassVar[int]
    DATA_FIELD_NUMBER: _ClassVar[int]
    stream: str
    data: _kernel_pb2.Payload
    def __init__(self, stream: _Optional[str] = ..., data: _Optional[_Union[_kernel_pb2.Payload, _Mapping]] = ...) -> None: ...

class StreamAppended(_message.Message):
    __slots__ = ["offsets", "cancel_requested"]
    OFFSETS_FIELD_NUMBER: _ClassVar[int]
    CANCEL_REQUESTED_FIELD_NUMBER: _ClassVar[int]
    offsets: _containers.RepeatedScalarFieldContainer[int]
    cancel_requested: bool
    def __init__(self, offsets: _Optional[_Iterable[int]] = ..., cancel_requested: bool = ...) -> None: ...

class ActorOperation(_message.Message):
    __slots__ = ["operation_id", "execution_id", "actor_name", "key", "operation", "payload", "mode", "metadata"]
    class MetadataEntry(_message.Message):
        __slots__ = ["key", "value"]
        KEY_FIELD_NUMBER: _ClassVar[int]
        VALUE_FIELD_NUMBER: _ClassVar[int]
        key: str
        value: str
        def __init__(self, key: _Optional[str] = ..., value: _Optional[str] = ...) -> None: ...
    OPERATION_ID_FIELD_NUMBER: _ClassVar[int]
    EXECUTION_ID_FIELD_NUMBER: _ClassVar[int]
    ACTOR_NAME_FIELD_NUMBER: _ClassVar[int]
    KEY_FIELD_NUMBER: _ClassVar[int]
    OPERATION_FIELD_NUMBER: _ClassVar[int]
    PAYLOAD_FIELD_NUMBER: _ClassVar[int]
    MODE_FIELD_NUMBER: _ClassVar[int]
    METADATA_FIELD_NUMBER: _ClassVar[int]
    operation_id: str
    execution_id: str
    actor_name: str
    key: str
    operation: str
    payload: _kernel_pb2.Payload
    mode: ActorMode
    metadata: _containers.ScalarMap[str, str]
    def __init__(self, operation_id: _Optional[str] = ..., execution_id: _Optional[str] = ..., actor_name: _Optional[str] = ..., key: _Optional[str] = ..., operation: _Optional[str] = ..., payload: _Optional[_Union[_kernel_pb2.Payload, _Mapping]] = ..., mode: _Optional[_Union[ActorMode, str]] = ..., metadata: _Optional[_Mapping[str, str]] = ...) -> None: ...

class ActorResult(_message.Message):
    __slots__ = ["operation_id", "execution_id", "value", "failure"]
    OPERATION_ID_FIELD_NUMBER: _ClassVar[int]
    EXECUTION_ID_FIELD_NUMBER: _ClassVar[int]
    VALUE_FIELD_NUMBER: _ClassVar[int]
    FAILURE_FIELD_NUMBER: _ClassVar[int]
    operation_id: str
    execution_id: str
    value: _kernel_pb2.Payload
    failure: _kernel_pb2.Failure
    def __init__(self, operation_id: _Optional[str] = ..., execution_id: _Optional[str] = ..., value: _Optional[_Union[_kernel_pb2.Payload, _Mapping]] = ..., failure: _Optional[_Union[_kernel_pb2.Failure, _Mapping]] = ...) -> None: ...

class StateScope(_message.Message):
    __slots__ = ["actor_name", "key", "execution_id", "operation_id"]
    ACTOR_NAME_FIELD_NUMBER: _ClassVar[int]
    KEY_FIELD_NUMBER: _ClassVar[int]
    EXECUTION_ID_FIELD_NUMBER: _ClassVar[int]
    OPERATION_ID_FIELD_NUMBER: _ClassVar[int]
    actor_name: str
    key: str
    execution_id: str
    operation_id: str
    def __init__(self, actor_name: _Optional[str] = ..., key: _Optional[str] = ..., execution_id: _Optional[str] = ..., operation_id: _Optional[str] = ...) -> None: ...

class GetState(_message.Message):
    __slots__ = ["scope", "state_key"]
    SCOPE_FIELD_NUMBER: _ClassVar[int]
    STATE_KEY_FIELD_NUMBER: _ClassVar[int]
    scope: StateScope
    state_key: str
    def __init__(self, scope: _Optional[_Union[StateScope, _Mapping]] = ..., state_key: _Optional[str] = ...) -> None: ...

class StateEntry(_message.Message):
    __slots__ = ["found", "value", "version"]
    FOUND_FIELD_NUMBER: _ClassVar[int]
    VALUE_FIELD_NUMBER: _ClassVar[int]
    VERSION_FIELD_NUMBER: _ClassVar[int]
    found: bool
    value: bytes
    version: str
    def __init__(self, found: bool = ..., value: _Optional[bytes] = ..., version: _Optional[str] = ...) -> None: ...

class SetState(_message.Message):
    __slots__ = ["scope", "state_key", "value", "expected_version"]
    SCOPE_FIELD_NUMBER: _ClassVar[int]
    STATE_KEY_FIELD_NUMBER: _ClassVar[int]
    VALUE_FIELD_NUMBER: _ClassVar[int]
    EXPECTED_VERSION_FIELD_NUMBER: _ClassVar[int]
    scope: StateScope
    state_key: str
    value: bytes
    expected_version: str
    def __init__(self, scope: _Optional[_Union[StateScope, _Mapping]] = ..., state_key: _Optional[str] = ..., value: _Optional[bytes] = ..., expected_version: _Optional[str] = ...) -> None: ...

class StateWritten(_message.Message):
    __slots__ = ["version"]
    VERSION_FIELD_NUMBER: _ClassVar[int]
    version: str
    def __init__(self, version: _Optional[str] = ...) -> None: ...

class DeleteState(_message.Message):
    __slots__ = ["scope", "state_key"]
    SCOPE_FIELD_NUMBER: _ClassVar[int]
    STATE_KEY_FIELD_NUMBER: _ClassVar[int]
    scope: StateScope
    state_key: str
    def __init__(self, scope: _Optional[_Union[StateScope, _Mapping]] = ..., state_key: _Optional[str] = ...) -> None: ...

class StateDeleted(_message.Message):
    __slots__ = ["deleted"]
    DELETED_FIELD_NUMBER: _ClassVar[int]
    deleted: bool
    def __init__(self, deleted: bool = ...) -> None: ...

class ListStateKeys(_message.Message):
    __slots__ = ["scope", "prefix"]
    SCOPE_FIELD_NUMBER: _ClassVar[int]
    PREFIX_FIELD_NUMBER: _ClassVar[int]
    scope: StateScope
    prefix: str
    def __init__(self, scope: _Optional[_Union[StateScope, _Mapping]] = ..., prefix: _Optional[str] = ...) -> None: ...

class StateKeys(_message.Message):
    __slots__ = ["keys"]
    KEYS_FIELD_NUMBER: _ClassVar[int]
    keys: _containers.RepeatedScalarFieldContainer[str]
    def __init__(self, keys: _Optional[_Iterable[str]] = ...) -> None: ...

class ConnectOptions(_message.Message):
    __slots__ = ["url", "namespace", "api_key", "organization_id", "tls", "connect_timeout", "max_message_bytes", "payload_seal", "task_queue_check"]
    URL_FIELD_NUMBER: _ClassVar[int]
    NAMESPACE_FIELD_NUMBER: _ClassVar[int]
    API_KEY_FIELD_NUMBER: _ClassVar[int]
    ORGANIZATION_ID_FIELD_NUMBER: _ClassVar[int]
    TLS_FIELD_NUMBER: _ClassVar[int]
    CONNECT_TIMEOUT_FIELD_NUMBER: _ClassVar[int]
    MAX_MESSAGE_BYTES_FIELD_NUMBER: _ClassVar[int]
    PAYLOAD_SEAL_FIELD_NUMBER: _ClassVar[int]
    TASK_QUEUE_CHECK_FIELD_NUMBER: _ClassVar[int]
    url: str
    namespace: str
    api_key: str
    organization_id: str
    tls: Tls
    connect_timeout: _duration_pb2.Duration
    max_message_bytes: int
    payload_seal: PayloadSeal
    task_queue_check: bool
    def __init__(self, url: _Optional[str] = ..., namespace: _Optional[str] = ..., api_key: _Optional[str] = ..., organization_id: _Optional[str] = ..., tls: _Optional[_Union[Tls, _Mapping]] = ..., connect_timeout: _Optional[_Union[_duration_pb2.Duration, _Mapping]] = ..., max_message_bytes: _Optional[int] = ..., payload_seal: _Optional[_Union[PayloadSeal, _Mapping]] = ..., task_queue_check: bool = ...) -> None: ...

class Tls(_message.Message):
    __slots__ = ["ca_cert", "client_cert", "client_key", "domain_name"]
    CA_CERT_FIELD_NUMBER: _ClassVar[int]
    CLIENT_CERT_FIELD_NUMBER: _ClassVar[int]
    CLIENT_KEY_FIELD_NUMBER: _ClassVar[int]
    DOMAIN_NAME_FIELD_NUMBER: _ClassVar[int]
    ca_cert: bytes
    client_cert: bytes
    client_key: bytes
    domain_name: str
    def __init__(self, ca_cert: _Optional[bytes] = ..., client_cert: _Optional[bytes] = ..., client_key: _Optional[bytes] = ..., domain_name: _Optional[str] = ...) -> None: ...

class PayloadSeal(_message.Message):
    __slots__ = ["encryption_key", "key_id", "decryption_keys", "compression", "max_opened_bytes", "reject_unencrypted"]
    class DecryptionKeysEntry(_message.Message):
        __slots__ = ["key", "value"]
        KEY_FIELD_NUMBER: _ClassVar[int]
        VALUE_FIELD_NUMBER: _ClassVar[int]
        key: str
        value: bytes
        def __init__(self, key: _Optional[str] = ..., value: _Optional[bytes] = ...) -> None: ...
    ENCRYPTION_KEY_FIELD_NUMBER: _ClassVar[int]
    KEY_ID_FIELD_NUMBER: _ClassVar[int]
    DECRYPTION_KEYS_FIELD_NUMBER: _ClassVar[int]
    COMPRESSION_FIELD_NUMBER: _ClassVar[int]
    MAX_OPENED_BYTES_FIELD_NUMBER: _ClassVar[int]
    REJECT_UNENCRYPTED_FIELD_NUMBER: _ClassVar[int]
    encryption_key: bytes
    key_id: str
    decryption_keys: _containers.ScalarMap[str, bytes]
    compression: PayloadCompression
    max_opened_bytes: int
    reject_unencrypted: bool
    def __init__(self, encryption_key: _Optional[bytes] = ..., key_id: _Optional[str] = ..., decryption_keys: _Optional[_Mapping[str, bytes]] = ..., compression: _Optional[_Union[PayloadCompression, str]] = ..., max_opened_bytes: _Optional[int] = ..., reject_unencrypted: bool = ...) -> None: ...

class HostOptions(_message.Message):
    __slots__ = ["connection", "task_queue", "identity", "version_id", "sdk_name", "sdk_version", "workflow_types", "task_types", "actor_handlers", "max_concurrent_workflows", "max_concurrent_tasks", "max_concurrent_actor_operations", "workflow_pollers", "task_pollers", "actor_pollers", "heartbeat_interval", "max_sessions", "shutdown_grace", "protocol_version", "step_ids", "work_budget", "pressure_limits", "transport", "max_live_runs", "kernel_holds_live_runs", "verify_activations"]
    CONNECTION_FIELD_NUMBER: _ClassVar[int]
    TASK_QUEUE_FIELD_NUMBER: _ClassVar[int]
    IDENTITY_FIELD_NUMBER: _ClassVar[int]
    VERSION_ID_FIELD_NUMBER: _ClassVar[int]
    SDK_NAME_FIELD_NUMBER: _ClassVar[int]
    SDK_VERSION_FIELD_NUMBER: _ClassVar[int]
    WORKFLOW_TYPES_FIELD_NUMBER: _ClassVar[int]
    TASK_TYPES_FIELD_NUMBER: _ClassVar[int]
    ACTOR_HANDLERS_FIELD_NUMBER: _ClassVar[int]
    MAX_CONCURRENT_WORKFLOWS_FIELD_NUMBER: _ClassVar[int]
    MAX_CONCURRENT_TASKS_FIELD_NUMBER: _ClassVar[int]
    MAX_CONCURRENT_ACTOR_OPERATIONS_FIELD_NUMBER: _ClassVar[int]
    WORKFLOW_POLLERS_FIELD_NUMBER: _ClassVar[int]
    TASK_POLLERS_FIELD_NUMBER: _ClassVar[int]
    ACTOR_POLLERS_FIELD_NUMBER: _ClassVar[int]
    HEARTBEAT_INTERVAL_FIELD_NUMBER: _ClassVar[int]
    MAX_SESSIONS_FIELD_NUMBER: _ClassVar[int]
    SHUTDOWN_GRACE_FIELD_NUMBER: _ClassVar[int]
    PROTOCOL_VERSION_FIELD_NUMBER: _ClassVar[int]
    STEP_IDS_FIELD_NUMBER: _ClassVar[int]
    WORK_BUDGET_FIELD_NUMBER: _ClassVar[int]
    PRESSURE_LIMITS_FIELD_NUMBER: _ClassVar[int]
    TRANSPORT_FIELD_NUMBER: _ClassVar[int]
    MAX_LIVE_RUNS_FIELD_NUMBER: _ClassVar[int]
    KERNEL_HOLDS_LIVE_RUNS_FIELD_NUMBER: _ClassVar[int]
    VERIFY_ACTIVATIONS_FIELD_NUMBER: _ClassVar[int]
    connection: ConnectOptions
    task_queue: str
    identity: str
    version_id: str
    sdk_name: str
    sdk_version: str
    workflow_types: _containers.RepeatedScalarFieldContainer[str]
    task_types: _containers.RepeatedScalarFieldContainer[str]
    actor_handlers: _containers.RepeatedCompositeFieldContainer[ActorHandler]
    max_concurrent_workflows: int
    max_concurrent_tasks: int
    max_concurrent_actor_operations: int
    workflow_pollers: int
    task_pollers: int
    actor_pollers: int
    heartbeat_interval: _duration_pb2.Duration
    max_sessions: int
    shutdown_grace: _duration_pb2.Duration
    protocol_version: int
    step_ids: _containers.RepeatedScalarFieldContainer[_kernel_pb2.StepIdScheme]
    work_budget: WorkBudget
    pressure_limits: PressureLimits
    transport: Transport
    max_live_runs: int
    kernel_holds_live_runs: bool
    verify_activations: bool
    def __init__(self, connection: _Optional[_Union[ConnectOptions, _Mapping]] = ..., task_queue: _Optional[str] = ..., identity: _Optional[str] = ..., version_id: _Optional[str] = ..., sdk_name: _Optional[str] = ..., sdk_version: _Optional[str] = ..., workflow_types: _Optional[_Iterable[str]] = ..., task_types: _Optional[_Iterable[str]] = ..., actor_handlers: _Optional[_Iterable[_Union[ActorHandler, _Mapping]]] = ..., max_concurrent_workflows: _Optional[int] = ..., max_concurrent_tasks: _Optional[int] = ..., max_concurrent_actor_operations: _Optional[int] = ..., workflow_pollers: _Optional[int] = ..., task_pollers: _Optional[int] = ..., actor_pollers: _Optional[int] = ..., heartbeat_interval: _Optional[_Union[_duration_pb2.Duration, _Mapping]] = ..., max_sessions: _Optional[int] = ..., shutdown_grace: _Optional[_Union[_duration_pb2.Duration, _Mapping]] = ..., protocol_version: _Optional[int] = ..., step_ids: _Optional[_Iterable[_Union[_kernel_pb2.StepIdScheme, str]]] = ..., work_budget: _Optional[_Union[WorkBudget, _Mapping]] = ..., pressure_limits: _Optional[_Union[PressureLimits, _Mapping]] = ..., transport: _Optional[_Union[Transport, str]] = ..., max_live_runs: _Optional[int] = ..., kernel_holds_live_runs: bool = ..., verify_activations: bool = ...) -> None: ...

class ActorHandler(_message.Message):
    __slots__ = ["actor_name", "operation", "mode"]
    ACTOR_NAME_FIELD_NUMBER: _ClassVar[int]
    OPERATION_FIELD_NUMBER: _ClassVar[int]
    MODE_FIELD_NUMBER: _ClassVar[int]
    actor_name: str
    operation: str
    mode: ActorMode
    def __init__(self, actor_name: _Optional[str] = ..., operation: _Optional[str] = ..., mode: _Optional[_Union[ActorMode, str]] = ...) -> None: ...

class WorkBudget(_message.Message):
    __slots__ = ["units", "workflow_weight", "task_weight", "actor_weight"]
    UNITS_FIELD_NUMBER: _ClassVar[int]
    WORKFLOW_WEIGHT_FIELD_NUMBER: _ClassVar[int]
    TASK_WEIGHT_FIELD_NUMBER: _ClassVar[int]
    ACTOR_WEIGHT_FIELD_NUMBER: _ClassVar[int]
    units: int
    workflow_weight: int
    task_weight: int
    actor_weight: int
    def __init__(self, units: _Optional[int] = ..., workflow_weight: _Optional[int] = ..., task_weight: _Optional[int] = ..., actor_weight: _Optional[int] = ...) -> None: ...

class PressureLimits(_message.Message):
    __slots__ = ["max_loop_delay", "max_queue_depth", "max_memory_bytes", "max_cpu"]
    MAX_LOOP_DELAY_FIELD_NUMBER: _ClassVar[int]
    MAX_QUEUE_DEPTH_FIELD_NUMBER: _ClassVar[int]
    MAX_MEMORY_BYTES_FIELD_NUMBER: _ClassVar[int]
    MAX_CPU_FIELD_NUMBER: _ClassVar[int]
    max_loop_delay: _duration_pb2.Duration
    max_queue_depth: int
    max_memory_bytes: int
    max_cpu: float
    def __init__(self, max_loop_delay: _Optional[_Union[_duration_pb2.Duration, _Mapping]] = ..., max_queue_depth: _Optional[int] = ..., max_memory_bytes: _Optional[int] = ..., max_cpu: _Optional[float] = ...) -> None: ...

class LogRecord(_message.Message):
    __slots__ = ["level", "target", "message", "fields", "time", "dropped_before"]
    class FieldsEntry(_message.Message):
        __slots__ = ["key", "value"]
        KEY_FIELD_NUMBER: _ClassVar[int]
        VALUE_FIELD_NUMBER: _ClassVar[int]
        key: str
        value: str
        def __init__(self, key: _Optional[str] = ..., value: _Optional[str] = ...) -> None: ...
    LEVEL_FIELD_NUMBER: _ClassVar[int]
    TARGET_FIELD_NUMBER: _ClassVar[int]
    MESSAGE_FIELD_NUMBER: _ClassVar[int]
    FIELDS_FIELD_NUMBER: _ClassVar[int]
    TIME_FIELD_NUMBER: _ClassVar[int]
    DROPPED_BEFORE_FIELD_NUMBER: _ClassVar[int]
    level: LogLevel
    target: str
    message: str
    fields: _containers.ScalarMap[str, str]
    time: _timestamp_pb2.Timestamp
    dropped_before: int
    def __init__(self, level: _Optional[_Union[LogLevel, str]] = ..., target: _Optional[str] = ..., message: _Optional[str] = ..., fields: _Optional[_Mapping[str, str]] = ..., time: _Optional[_Union[_timestamp_pb2.Timestamp, _Mapping]] = ..., dropped_before: _Optional[int] = ...) -> None: ...

class ReplayCheck(_message.Message):
    __slots__ = ["violations"]
    VIOLATIONS_FIELD_NUMBER: _ClassVar[int]
    violations: _containers.RepeatedCompositeFieldContainer[ReplayViolation]
    def __init__(self, violations: _Optional[_Iterable[_Union[ReplayViolation, _Mapping]]] = ...) -> None: ...

class ReplayViolation(_message.Message):
    __slots__ = ["kind", "severity", "event_id", "step_id", "description", "expected", "actual"]
    KIND_FIELD_NUMBER: _ClassVar[int]
    SEVERITY_FIELD_NUMBER: _ClassVar[int]
    EVENT_ID_FIELD_NUMBER: _ClassVar[int]
    STEP_ID_FIELD_NUMBER: _ClassVar[int]
    DESCRIPTION_FIELD_NUMBER: _ClassVar[int]
    EXPECTED_FIELD_NUMBER: _ClassVar[int]
    ACTUAL_FIELD_NUMBER: _ClassVar[int]
    kind: str
    severity: str
    event_id: int
    step_id: str
    description: str
    expected: str
    actual: str
    def __init__(self, kind: _Optional[str] = ..., severity: _Optional[str] = ..., event_id: _Optional[int] = ..., step_id: _Optional[str] = ..., description: _Optional[str] = ..., expected: _Optional[str] = ..., actual: _Optional[str] = ...) -> None: ...

class WireMetrics(_message.Message):
    __slots__ = ["methods", "work", "latency_bucket_bounds_ms"]
    class MethodsEntry(_message.Message):
        __slots__ = ["key", "value"]
        KEY_FIELD_NUMBER: _ClassVar[int]
        VALUE_FIELD_NUMBER: _ClassVar[int]
        key: str
        value: MethodMetrics
        def __init__(self, key: _Optional[str] = ..., value: _Optional[_Union[MethodMetrics, _Mapping]] = ...) -> None: ...
    METHODS_FIELD_NUMBER: _ClassVar[int]
    WORK_FIELD_NUMBER: _ClassVar[int]
    LATENCY_BUCKET_BOUNDS_MS_FIELD_NUMBER: _ClassVar[int]
    methods: _containers.MessageMap[str, MethodMetrics]
    work: WorkMetrics
    latency_bucket_bounds_ms: _containers.RepeatedScalarFieldContainer[int]
    def __init__(self, methods: _Optional[_Mapping[str, MethodMetrics]] = ..., work: _Optional[_Union[WorkMetrics, _Mapping]] = ..., latency_bucket_bounds_ms: _Optional[_Iterable[int]] = ...) -> None: ...

class MethodMetrics(_message.Message):
    __slots__ = ["calls", "status_errors", "transport_errors", "retries", "latency_buckets", "latency_total_us"]
    class StatusErrorsEntry(_message.Message):
        __slots__ = ["key", "value"]
        KEY_FIELD_NUMBER: _ClassVar[int]
        VALUE_FIELD_NUMBER: _ClassVar[int]
        key: int
        value: int
        def __init__(self, key: _Optional[int] = ..., value: _Optional[int] = ...) -> None: ...
    CALLS_FIELD_NUMBER: _ClassVar[int]
    STATUS_ERRORS_FIELD_NUMBER: _ClassVar[int]
    TRANSPORT_ERRORS_FIELD_NUMBER: _ClassVar[int]
    RETRIES_FIELD_NUMBER: _ClassVar[int]
    LATENCY_BUCKETS_FIELD_NUMBER: _ClassVar[int]
    LATENCY_TOTAL_US_FIELD_NUMBER: _ClassVar[int]
    calls: int
    status_errors: _containers.ScalarMap[int, int]
    transport_errors: int
    retries: int
    latency_buckets: _containers.RepeatedScalarFieldContainer[int]
    latency_total_us: int
    def __init__(self, calls: _Optional[int] = ..., status_errors: _Optional[_Mapping[int, int]] = ..., transport_errors: _Optional[int] = ..., retries: _Optional[int] = ..., latency_buckets: _Optional[_Iterable[int]] = ..., latency_total_us: _Optional[int] = ...) -> None: ...

class WorkMetrics(_message.Message):
    __slots__ = ["activations", "activation_journal_entries", "workflow_reports", "workflow_commands", "workflow_failures", "tasks", "task_input_bytes", "task_reports", "task_result_bytes", "task_failures"]
    ACTIVATIONS_FIELD_NUMBER: _ClassVar[int]
    ACTIVATION_JOURNAL_ENTRIES_FIELD_NUMBER: _ClassVar[int]
    WORKFLOW_REPORTS_FIELD_NUMBER: _ClassVar[int]
    WORKFLOW_COMMANDS_FIELD_NUMBER: _ClassVar[int]
    WORKFLOW_FAILURES_FIELD_NUMBER: _ClassVar[int]
    TASKS_FIELD_NUMBER: _ClassVar[int]
    TASK_INPUT_BYTES_FIELD_NUMBER: _ClassVar[int]
    TASK_REPORTS_FIELD_NUMBER: _ClassVar[int]
    TASK_RESULT_BYTES_FIELD_NUMBER: _ClassVar[int]
    TASK_FAILURES_FIELD_NUMBER: _ClassVar[int]
    activations: int
    activation_journal_entries: int
    workflow_reports: int
    workflow_commands: int
    workflow_failures: int
    tasks: int
    task_input_bytes: int
    task_reports: int
    task_result_bytes: int
    task_failures: int
    def __init__(self, activations: _Optional[int] = ..., activation_journal_entries: _Optional[int] = ..., workflow_reports: _Optional[int] = ..., workflow_commands: _Optional[int] = ..., workflow_failures: _Optional[int] = ..., tasks: _Optional[int] = ..., task_input_bytes: _Optional[int] = ..., task_reports: _Optional[int] = ..., task_result_bytes: _Optional[int] = ..., task_failures: _Optional[int] = ...) -> None: ...

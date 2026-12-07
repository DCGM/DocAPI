import enum
from datetime import datetime, timezone
from typing import Optional, get_origin, Union, get_args, List, Any, Annotated, Literal
from uuid import UUID

from pydantic import AfterValidator, AnyHttpUrl, BaseModel, ConfigDict, EmailStr, Field, field_validator, model_serializer, model_validator


JobSort = Literal['created_date', 'started_date', 'finished_date', 'last_change']
SortOrder = Literal['asc', 'desc']


def normalize_utc_datetime(value: datetime) -> datetime:
    """Treat timezone-free input as UTC and reject dates unsafe for PostgreSQL."""
    try:
        # Applying an offset near year 1/9999 can overflow even for valid local dates.
        value = value.replace(tzinfo=timezone.utc) if value.tzinfo is None else value.astimezone(timezone.utc)
    except OverflowError as exc:
        raise ValueError("Timestamp must be representable in UTC.") from exc
    # asyncpg reserves the exact Python boundaries for PostgreSQL infinity.
    if value in (datetime.min.replace(tzinfo=timezone.utc), datetime.max.replace(tzinfo=timezone.utc)):
        raise ValueError("Timestamp must be strictly between the minimum and maximum supported dates.")
    return value


UTCDateTime = Annotated[datetime, AfterValidator(normalize_utc_datetime)]


class ProcessingState(enum.StrEnum):
    NEW = 'new'
    QUEUED = 'queued'
    PROCESSING = 'processing'
    ERROR = 'error'
    DONE = 'done'
    CANCELLED = 'cancelled'
    FAILED = 'failed'


class KeyRole(enum.StrEnum):
    READONLY = 'readonly'
    USER = 'user'
    WORKER = 'worker'
    MANAGER = 'manager'
    ADMIN = 'admin'


class Image(BaseModel):
    id: Optional[UUID] = Field(
        None,
        examples=["550e8400-e29b-41d4-a716-446655440000"],
        description="Unique identifier of the image."
    )

    name: str = Field(
        ...,
        examples=["page_001.jpg"],
        description="Original file name of the image."
    )

    order: int = Field(
        ...,
        examples=[1],
        description="Sequential order of the image within the associated document or job."
    )

    image_uploaded: bool = Field(
        ...,
        examples=[True],
        description="Indicates whether the image file has been successfully uploaded."
    )

    alto_uploaded: bool = Field(
        ...,
        examples=[False],
        description="Indicates whether the corresponding ALTO (OCR) file has been uploaded."
    )

    page_uploaded: bool = Field(
        ...,
        examples=[False],
        description="Indicates whether the corresponding PAGE XML file has been uploaded."
    )

    image_url: Optional[str] = Field(None, description="Image download URL for direct worker access.")
    alto_url: Optional[str] = Field(None, description="ALTO XML download URL for direct worker access.")
    page_url: Optional[str] = Field(None, description="PAGE XML download URL for direct worker access.")

    @model_serializer(mode="wrap")
    def serialize_input_urls(self, serialize):
        data = serialize(self)
        # URL keys are supplied together for the whole job during enrichment.
        # Preserve explicit nulls even when the user response omits other nulls.
        for field in ("image_url", "alto_url", "page_url"):
            if field in self.model_fields_set:
                data[field] = getattr(self, field)
            else:
                data.pop(field, None)
        return data

    model_config = ConfigDict(from_attributes=True, extra="ignore")


class ImageUpdate(BaseModel):
    image_uploaded: Optional[bool] = Field(
        None,
        examples=[True],
        description="Indicates whether the image file has been successfully uploaded."
    )

    alto_uploaded: Optional[bool] = Field(
        None,
        examples=[False],
        description="Indicates whether the corresponding ALTO XML file has been uploaded."
    )

    page_uploaded: Optional[bool] = Field(
        None,
        examples=[False],
        description="Indicates whether the corresponding PAGE XML file has been uploaded."
    )

    imagehash: Optional[str] = Field(
        None,
        examples=["d41d8cd98f00b204e9800998ecf8427e"],
        description="MD5 hash of the image file for integrity verification."
    )


# One image of a job definition. The server checks the name's extension against
# its settings when the job is created (check_image_extensions in user_routes).
class ImageForJobDefinition(BaseModel):
    name: str = Field(description="Image filename. The server may require an extension or restrict allowed extensions.")
    order: int = Field(ge=0, le=2_147_483_647, strict=True)
    image_url: Optional[AnyHttpUrl] = Field(None, description="Optional HTTP(S) URL downloaded directly by the worker.")
    alto_url: Optional[AnyHttpUrl] = Field(None, description="Optional HTTP(S) URL downloaded directly by the worker.")
    page_url: Optional[AnyHttpUrl] = Field(None, description="Optional HTTP(S) URL downloaded directly by the worker.")

    model_config = ConfigDict(extra="forbid")


JOB_LOG_FIELDS = frozenset({'log', 'log_user', 'final_log', 'final_log_user'})


class JobProper(BaseModel):
    id: UUID = Field(
        ...,
        examples=["550e8400-e29b-41d4-a716-446655440000"],
        description="Unique identifier of the job."
    )

    state: ProcessingState = Field(
        ...,
        examples=[ProcessingState.QUEUED.value],
        description="Current state of the job."
    )

    progress: float = Field(
        ...,
        examples=[0.65],
        description="Progress of the job (0.0 - 1.0)."
    )

    image_count: int = Field(
        0, ge=0, description="Number of images in the original job definition, retained after input cleanup."
    )

    previous_attempts: Optional[int] = Field(
        None,
        examples=[1],
        description="Number of previous attempts if the job was retried."
    )

    meta_json_uploaded :  bool = Field(
        ...,
        examples=[False],
        description="Whether Meta JSON file has been uploaded for this job."
    )

    meta_json_required : bool = Field(
        ...,
        examples=[True],
        description="Whether Meta JSON file is required for this job."
    )

    alto_required : bool = Field(
        ...,
        examples=[True],
        description="Whether ALTO XML file is required for this job."
    )

    page_required : bool = Field(
        ...,
        examples=[False],
        description="Whether PAGE XML file is required for this job."
    )

    created_date: datetime = Field(
        ...,
        examples=["2025-10-18T21:30:00+00:00"],
        description="UTC timestamp when the job was created."
    )

    started_date: Optional[datetime] = Field(
        None,
        examples=["2025-10-18T21:30:00+00:00"],
        description="UTC timestamp when processing started."
    )

    last_change: datetime = Field(
        ...,
        examples=["2025-10-18T21:30:00+00:00"],
        description="UTC timestamp of the last state change."
    )

    finished_date: Optional[datetime] = Field(
        None,
        examples=["2025-10-18T21:30:00+00:00"],
        description="UTC timestamp when the job was finished."
    )

    log: Optional[str] = Field(
        None,
        examples=["Technical process log."],
        description="Technical process log for the latest attempt; admins receive all attempts joined as text."
    )

    log_user: Optional[str] = Field(
        None,
        examples=["User process log."],
        description="User-facing process log for the latest attempt; admins receive all attempts joined as text."
    )

    final_log: Optional[str] = Field(
        None,
        examples=["Technical final report."],
        description="Final technical report for the latest attempt; admins receive all attempts joined as text."
    )

    final_log_user: Optional[str] = Field(
        None,
        examples=["User final report."],
        description="Final user-facing report for the latest attempt; admins receive all attempts joined as text."
    )

    @field_validator("log", "log_user", "final_log", "final_log_user", mode="before")
    @classmethod
    def format_attempt_logs(cls, value, info):
        if isinstance(value, dict):
            if (info.context or {}).get("all_attempt_logs", False):
                return "\n\n".join(value[key] for key in sorted(value, key=int)) or None
            previous_attempts = info.data.get("previous_attempts")
            index = 0 if previous_attempts is None else previous_attempts
            return value.get(str(index))
        return value

    inputs_deleted_at: Optional[datetime] = Field(
        None, description="UTC time input cleanup removed files or detected their absence."
    )
    results_deleted_at: Optional[datetime] = Field(
        None, description="UTC time result cleanup removed the ZIP or detected its absence."
    )
    artifacts_deleted_at: Optional[datetime] = Field(
        None, description="Admin only: UTC time artifact cleanup removed the ZIP or detected its absence."
    )
    result_available: bool = Field(
        False, description="Whether the job is DONE and results_deleted_at is unset; files are not checked."
    )

    model_config = ConfigDict(from_attributes=True, extra="ignore")


class JobWithEngine(JobProper):
    engine_name: Optional[str] = Field(
        None,
        examples=["Engine A"],
        description="Name of the engine assigned to this job."
    )
    engine_version: Optional[str] = Field(
        None,
        examples=["v1.0.0"],
        description="Version of the engine assigned to this job."
    )
    engine_settings: Optional[dict] = Field(
        None,
        examples=[{"param1": "value1", "param2": 42}],
        description="JSON settings/configuration of the engine assigned to this job."
    )


class JobListItem(JobWithEngine):
    owner_label: Optional[str] = Field(None, description="Admin/manager only: label of the job owner's API key.")
    worker_label: Optional[str] = Field(None, description="Admin/manager only: label of the assigned worker's API key, or null if unassigned.")


class Job(JobWithEngine):
    engine_id: Optional[UUID] = Field(
        None,
        examples=["a1b2c3d4-e5f6-47a8-9abc-def012345678"],
        description="Unique identifier of the engine assigned to this job."
    )
    engine_files_updated: Optional[datetime] = Field(
        None,
        examples=["2025-10-15T09:15:00+00:00"],
        description="UTC timestamp of the last time files related to the engine were updated."
    )
    engine_definition: Optional[dict] = Field(
        None,
        examples=[{"param1": "value1", "param2": 42}],
        description="JSON definition/configuration of the engine assigned to this job."
    )
    images: List[Image] = Field(
        ...,
        description="List of images associated with this job."
    )


# A new job, as a user submits it.
class JobDefinition(BaseModel):
    images: List[ImageForJobDefinition]
    meta_json_required: bool = False
    alto_required: bool = False
    page_required: bool = False

    engine_name: Optional[str] = None
    engine_version: Optional[str] = None
    engine_settings: Optional[dict] = None

    model_config = ConfigDict(extra="forbid")


class JobUpdate(BaseModel):
    model_config = ConfigDict(extra="forbid")
    # The server checks last_change against its job timeout before saving
    # (general_routes.require_lease_date_in_range); schemas read no server config.

    state: Optional[ProcessingState] = Field(
        None,
        description="New state of the job.",
        examples=[ProcessingState.PROCESSING.value]
    )

    progress: Optional[float] = Field(
        None,
        allow_inf_nan=False,
        ge=0,
        le=1,
        strict=True,
        description=(
            "Current progress of the job (0.0–1.0). "
            "Omit if progress has not changed since the last update."
        ),
        examples=[0.5]
    )

    previous_attempts: Optional[int] = Field(
        None,
        ge=0,
        le=1000,
        strict=True,
        examples=[1],
        description="Number of previous attempts if the job was retried. "
                    "Use an integer from 0 to 1000, null to reset, or omit to leave unchanged."
    )

    meta_json_uploaded: Optional[bool] = Field(
        None,
        description="Whether the metadata JSON has been uploaded for this job.",
        examples=[True]
    )

    meta_json_required: Optional[bool] = Field(
        None,
        examples=[True],
        description="Whether Meta JSON file is required for this job."
    )

    alto_required: Optional[bool] = Field(
        None,
        examples=[True],
        description="Whether ALTO XML file is required for this job."
    )

    page_required: Optional[bool] = Field(
        None,
        examples=[False],
        description="Whether PAGE XML file is required for this job."
    )

    created_date: Optional[UTCDateTime] = Field(
        None,
        examples=["2025-10-18T21:30:00+00:00"],
        description="UTC timestamp when the job was created."
    )

    started_date: Optional[UTCDateTime] = Field(
        None,
        examples=["2025-10-18T21:30:00+00:00"],
        description="UTC timestamp when processing started."
    )

    last_change: Optional[UTCDateTime] = Field(
        None,
        examples=["2025-10-18T21:30:00+00:00"],
        description="UTC timestamp of the last state change."
    )

    finished_date: Optional[UTCDateTime] = Field(
        None,
        examples=["2025-10-18T21:30:00+00:00"],
        description="UTC timestamp when the job was finished."
    )

    log: Optional[str] = Field(
        None,
        description=(
            "Technical log text for the current attempt."
        ),
        examples=["Loaded 500 image tiles and initialized OCR engine."]
    )

    log_user: Optional[str] = Field(
        None,
        description=(
            "User-facing log message displayed in the interface. "
            "Helps indicate current processing step or progress in human-readable form."
        ),
        examples=["Processing page 12 of 58."]
    )

    final_log: Optional[str] = Field(
        None,
        examples=["Technical final report."],
        description="Final technical report for the current attempt; replaces its previous report."
    )

    final_log_user: Optional[str] = Field(
        None,
        examples=["User final report."],
        description="Final user-facing report for the current attempt; replaces its previous report."
    )


class JobProgressUpdate(BaseModel):
    state: Optional[ProcessingState] = Field(
        None,
        description="New state of the job.",
        examples=[ProcessingState.PROCESSING.value]
    )

    progress: Optional[float] = Field(
        None,
        allow_inf_nan=False,
        ge=0,
        le=1,
        strict=True,
        description=(
            "Current progress of the job (0.0–1.0). "
            "Omit if progress has not changed since the last update."
        ),
        examples=[0.5]
    )

    log: Optional[str] = Field(
        None,
        description=(
            "Technical log text for the current attempt."
        ),
        examples=["Loaded 500 image tiles and initialized OCR engine."]
    )

    log_user: Optional[str] = Field(
        None,
        description=(
            "User-facing log message displayed in the interface. "
            "Helps indicate current processing step or progress in human-readable form."
        ),
        examples=["Processing page 12 of 58."]
    )

    final_log: Optional[str] = Field(
        None,
        examples=["Technical final report."],
        description="Final technical report for the current attempt; replaces its previous report."
    )

    final_log_user: Optional[str] = Field(
        None,
        examples=["User final report."],
        description="Final user-facing report for the current attempt; replaces its previous report."
    )

    @model_validator(mode="after")
    def require_final_state_for_reports(self):
        if (self.final_log is not None or self.final_log_user is not None) and self.state not in {
            ProcessingState.DONE, ProcessingState.ERROR, ProcessingState.FAILED,
        }:
            raise ValueError("Final reports require a done, error, or failed state update.")
        return self

    model_config = ConfigDict(extra="forbid")


class JobLease(BaseModel):
    """
    Represents a temporary lease (heartbeat) information for a processing job.
    Returned when a worker reports activity to confirm that it is still alive.
    """
    id: UUID = Field(
        ...,
        description="Unique identifier of the job whose lease was renewed.",
        examples=["9fdc1a4c-022c-4ba3-9ea4-69dcfeb1b9d3"]
    )
    lease_expire_at: Optional[datetime] = Field(
        ...,
        description=(
            "UTC timestamp when the job's lease will expire if no further heartbeats are received. "
            "After this moment, the job may be considered stale and reassigned. "
            "Null means the lease does not expire and heartbeats are not required."
        ),
        examples=["2025-10-18T21:30:00+00:00"]
    )
    server_time: datetime = Field(
        ...,
        description=(
            "UTC time on the server when this lease information was generated. "
            "Workers can use this to estimate when to send the next heartbeat."
        ),
        examples=["2025-10-18T21:30:00+00:00"]
    )


class Key(BaseModel):
    """
    Represents an API key that authorizes access to the system.
    Each key has a unique identifier, descriptive label, assigned role,
    and timestamps for creation and last usage.
    """

    id: UUID = Field(
        ...,
        description="Unique identifier of the API key (UUIDv4).",
        examples=["c69bb0b5-16b8-47d4-9f78-c5a1d3f4f2d7"],
    )

    label: str = Field(
        ...,
        description="Human-readable label for identifying the key, e.g., the client or worker name.",
        examples=["My Application Key"],
    )

    role: KeyRole = Field(
        ...,
        description="Role associated with this key, determining access level (e.g., ADMIN, USER, WORKER).",
        examples=[KeyRole.USER.value],
    )

    active: bool = Field(
        ...,
        description="Whether the key is currently active and permitted to access the API.",
        examples=[True],
    )

    created_date: datetime = Field(
        ...,
        description="Timestamp when the key was created (in UTC).",
        examples=["2025-01-15T10:24:30+00:00"],
    )

    last_used: Optional[datetime] = Field(
        None,
        description="Timestamp of the last successful usage of this key (in UTC). May be null if unused.",
        examples=["2025-10-20T07:55:10+00:00"],
    )

    email: Optional[EmailStr] = Field(None, description="Address for job notifications.")
    email_notifications: bool = Field(False, description="Send final job reports to this key’s email address.")

    model_config = ConfigDict(from_attributes=True, extra="ignore")


class KeyNew(BaseModel):
    label: str = Field(
        ...,
        description="Human-readable label for identifying the key, e.g., the client or worker name.",
        examples=["My Application Key"],
    )
    role: KeyRole = Field(
        ...,
        description=f"Role to assign to the new key, determining access level (e.g. {', '.join(r.value for r in KeyRole)}).",
        examples=[KeyRole.USER.value, KeyRole.WORKER.value, KeyRole.ADMIN.value],
    )

    email: Optional[EmailStr] = Field(None, description="Address for job notifications.")
    email_notifications: bool = Field(False, description="Send final job reports to this key’s email address.")

    model_config = ConfigDict(extra="forbid")


class KeyUpdate(BaseModel):
    label: Optional[str] = None
    role: Optional[KeyRole] = None

    active: Optional[bool] = None
    email: Optional[EmailStr] = Field(None, description="Address for job notifications; send null to remove the address.")
    email_notifications: Optional[bool] = None

    model_config = ConfigDict(extra="forbid")


class KeySecret(BaseModel):
    """
    Represents the secret value of an API key.
    This value is only shown at creation time and is required for authentication.
    """

    secret: str = Field(
        ...,
        description="The secret value of the API key used for authentication.",
        examples=["abcd1234efgh5678ijkl9012mnop3456qrst7890uvwx"],
    )


class Engine(BaseModel):
    id: Optional[UUID] = Field(
        None,
        description="Unique identifier of the engine (UUIDv4).",
        examples=["a1b2c3d4-e5f6-47a8-9abc-def012345678"],
    )
    name: str = Field(
        ...,
        description="Name of the engine.",
        examples=["Engine A"],
    )
    version: str = Field(
        ...,
        description="Version of the engine.",
        examples=["v1.0.0"],
    )
    description: str = Field(
        ...,
        description="Description of the engine.",
        examples=["An advanced OCR engine optimized for historical documents."],
    )
    definition: Optional[dict] = Field(
        None,
        description="JSON definition/configuration of the engine.",
        examples=[{"param1": "value1", "param2": 42}],
    )
    default: bool = Field(
        ...,
        description="Whether this engine is the default choice for jobs.",
        examples=[True],
    )
    active: Optional[bool] = Field(
        None,
        description="Whether this engine is currently active and available for use.",
        examples=[True],
    )
    public: bool = Field(
        True,
        description="Whether this engine is visible and selectable by regular users when active.",
        examples=[True],
    )
    created_date: Optional[datetime] = Field(
        None,
        description="Timestamp when the engine was added (in UTC).",
        examples=["2025-02-20T14:45:00+00:00"],
    )
    last_used: Optional[datetime] = Field(
        None,
        description="Timestamp of the last time this engine was used (in UTC). May be null if unused.",
        examples=["2025-10-22T11:30:00+00:00"],
    )
    files_updated: Optional[datetime] = Field(
        None,
        description="Timestamp of the last time files related to this engine were updated (in UTC).",
        examples=["2025-10-15T09:15:00+00:00"],
    )

    model_config = ConfigDict(from_attributes=True, extra="ignore")


class EngineNew(BaseModel):
    name: str = Field(
        ...,
        description="Name of the engine.",
        examples=["Engine A"],
    )
    version: str = Field(
        ...,
        description="Version of the engine.",
        examples=["v1.0.0"],
    )
    description: str = Field(
        ...,
        description="Description of the engine.",
        examples=["An advanced OCR engine optimized for historical documents."],
    )
    definition: Optional[dict] = Field(
        None,
        description="JSON definition/configuration of the engine.",
        examples=[{"param1": "value1", "param2": 42}],
    )
    default: Optional[bool] = Field(
        False,
        description="Whether this engine should be the default choice for jobs.",
        examples=[False],
    )
    active: Optional[bool] = Field(
        True,
        description="Whether this engine is currently active and available for use.",
        examples=[True],
    )
    public: bool = Field(
        True,
        description="Whether this engine should be visible and selectable by regular users when active.",
        examples=[True],
    )

    model_config = ConfigDict(extra="forbid")


class EngineUpdate(BaseModel):
    name: Optional[str] = Field(
        None,
        description="Name of the engine.",
        examples=["Engine A"],
    )
    version: Optional[str] = Field(
        None,
        description="Version of the engine.",
        examples=["v1.0.0"],
    )
    description: Optional[str] = Field(
        None,
        description="Description of the engine.",
        examples=["An advanced OCR engine optimized for historical documents."],
    )
    definition: Optional[dict] = Field(
        None,
        description="JSON definition/configuration of the engine.",
        examples=[{"param1": "value1", "param2": 42}],
    )
    default: Optional[bool] = Field(
        None,
        description="Whether this engine should be the default choice for jobs.",
        examples=[True],
    )
    active: Optional[bool] = Field(
        None,
        description="Whether this engine is currently active and available for use.",
        examples=[True],
    )
    public: Optional[bool] = Field(
        None,
        description="Whether this engine should be visible and selectable by regular users when active.",
        examples=[True],
    )

    model_config = ConfigDict(extra="forbid")


# Monitoring: public payloads that never include credentials or job
# definitions and logs.


class MonitorInfo(BaseModel):
    server_name: str
    hostname: str
    ip_addresses: list[str]
    version: str
    commit: str | None
    started_at: datetime
    uptime_seconds: float
    server_time: datetime
    database_connected: bool
    refresh_interval_seconds: int
    worker_offline_after_seconds: int


class MonitorDatabase(BaseModel):
    database_name: str
    size_bytes: int
    connections: int
    active_connections: int
    idle_connections: int
    idle_in_transaction_connections: int
    lock_waiting_connections: int
    longest_active_query_seconds: float | None
    deadlocks: int
    stats_reset: datetime | None


class MonitorTotals(BaseModel):
    job_count: int
    image_count: int
    runtime_seconds: float | None


class MonitorStateStats(BaseModel):
    done: MonitorTotals
    failed: MonitorTotals
    cancelled: MonitorTotals
    attempts: MonitorTotals


class MonitorGroupStats(MonitorStateStats):
    """Totals cover all matching states, independently of the DONE/FAILED/CANCELLED breakdown."""
    total: MonitorTotals


class MonitorKeyStats(MonitorGroupStats):
    id: UUID | None
    label: str | None


class MonitorEngineStats(MonitorGroupStats):
    name: str | None


class MonitorEngineVersionStats(MonitorEngineStats):
    version: str | None


class MonitorStats(MonitorStateStats):
    owners: list[MonitorKeyStats]
    workers: list[MonitorKeyStats]
    engines: list[MonitorEngineStats]
    engine_versions: list[MonitorEngineVersionStats]


class MonitorJob(BaseModel):
    id: UUID
    state: ProcessingState
    image_count: int
    progress: float
    previous_attempts: int | None
    created_date: datetime
    started_date: datetime | None
    finished_date: datetime | None
    last_change: datetime
    owner_label: str | None
    worker_label: str | None
    engine_name: str | None
    engine_version: str | None


class MonitorProcessingTotals(BaseModel):
    processing: int
    queued: int
    new: int


class MonitorProcessing(BaseModel):
    jobs: list[MonitorJob]
    totals: MonitorProcessingTotals
    image_totals: MonitorProcessingTotals


class MonitorWorker(BaseModel):
    id: UUID
    label: str
    last_used: datetime | None
    status: Literal['active', 'idle', 'off']
    processing_jobs: int


def model_example(model_type: Any) -> Any:
    """
    Build a simple example for:
      - a Pydantic model class
      - List[<Model>] / list[<Model>]
      - Optional[...] wrappers around the above
    Resolves $ref/$defs, arrays, enums, and common formats.
    """
    origin = get_origin(model_type)

    # Optional[T] / Union[T, None]
    if origin is Union:
        args = [a for a in get_args(model_type) if a is not type(None)]
        if len(args) == 1:
            return model_example(args[0])

    # List[T]
    if origin in (list, List):
        (item_type,) = get_args(model_type) or (Any,)
        return [model_example(item_type)]

    # Direct Pydantic model
    try:
        if issubclass(model_type, BaseModel):
            root_schema = model_type.model_json_schema()
            # The model schema itself describes an object; reuse the same resolver
            return _example_from_schema(root_schema, root_schema)
    except TypeError:
        pass  # not a class

    # Primitive fallbacks
    primitives = {str: "<string>", int: 0, float: 0.0, bool: False}
    if model_type in primitives:
        return primitives[model_type]

    return "<value>"

def _get_root_defs(schema: dict) -> dict:
    # pydantic v2 uses "$defs"; keep "definitions" fallback just in case
    return schema.get("$defs") or schema.get("definitions") or {}

def _resolve_ref(ref: str, root_schema: dict) -> dict:
    # only supports internal refs like "#/$defs/Model"
    if not ref.startswith("#/"):
        return {}
    target = root_schema
    for part in ref[2:].split("/"):
        if part not in target:
            return {}
        target = target[part]
    return target

def _first_present(d: dict, *keys: str) -> Optional[Any]:
    for k in keys:
        if k in d:
            return d[k]
    return None

def _primitive_example(type_: str, fmt: Optional[str]) -> Any:
    if type_ == "string":
        if fmt in ("uuid", "uuid4"):
            return "550e8400-e29b-41d4-a716-446655440000"
        if fmt in ("date-time",):
            return "2025-10-18T21:30:00+00:00"
        if fmt in ("date",):
            return "2025-10-18"
        if fmt in ("email",):
            return "user@example.com"
        if fmt in ("uri", "url"):
            return "https://example.com/resource"
        return "<string>"
    if type_ == "integer":
        return 0
    if type_ == "number":
        return 0.0
    if type_ == "boolean":
        return False
    return "<value>"

def _example_from_schema(schema: dict, root_schema: dict) -> Any:
    # 0) direct example(s)
    if "examples" in schema and schema["examples"]:
        return schema["examples"][0]
    if "example" in schema:
        return schema["example"]

    # 1) $ref
    if "$ref" in schema:
        ref_schema = _resolve_ref(schema["$ref"], root_schema)
        if ref_schema:
            return _example_from_schema(ref_schema, root_schema)

    # 2) combinators
    for key in ("allOf", "oneOf", "anyOf"):
        if key in schema and schema[key]:
            if key == "allOf":
                # merge object parts if possible; else take first resolvable
                acc = None
                for part in schema[key]:
                    ex = _example_from_schema(part, root_schema)
                    if isinstance(ex, dict):
                        acc = (acc or {}) | ex
                    elif acc is None:
                        acc = ex
                if acc is not None:
                    return acc
            else:
                return _example_from_schema(schema[key][0], root_schema)

    # 3) enum
    if "enum" in schema and schema["enum"]:
        return schema["enum"][0]

    # 4) arrays
    if _first_present(schema, "type") == "array" or "items" in schema:
        items_schema = schema.get("items", {})
        return [_example_from_schema(items_schema, root_schema)]

    # 5) objects
    if _first_present(schema, "type") == "object" or "properties" in schema:
        props = schema.get("properties", {}) or {}
        result = {}
        for name, ps in props.items():
            result[name] = _example_from_schema(ps, root_schema)
        return result

    # 6) primitives
    typ = schema.get("type")
    fmt = schema.get("format")
    if typ:
        return _primitive_example(typ, fmt)

    # 7) last resort
    return "<value>"


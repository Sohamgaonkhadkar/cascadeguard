from enum import StrEnum
from typing import Annotated, Literal
from uuid import UUID

from pydantic import AwareDatetime, BaseModel, ConfigDict, Field, JsonValue


class Backend(StrEnum):
    LOCAL = "local"
    AWS = "aws"


class Scenario(StrEnum):
    UNSAFE = "unsafe"
    PROTECTED = "protected"
    DROP = "drop"
    NO_CHECKPOINT = "no-checkpoint"

    @property
    def worker_mode(self) -> str:
        return "protected" if self is Scenario.NO_CHECKPOINT else self.value


class Status(StrEnum):
    PASS = "PASS"
    FAIL = "FAIL"
    INCONCLUSIVE = "INCONCLUSIVE"


class ReplayWorker(StrEnum):
    UNSAFE = "unsafe"
    PROTECTED = "protected"


class Operation(BaseModel):
    model_config = ConfigDict(extra="forbid", frozen=True)

    operation_id: UUID
    customer_id: Annotated[str, Field(min_length=1, max_length=120, strict=True)]
    currency: Annotated[str, Field(pattern=r"^[A-Z]{3}$", strict=True)]
    amount_minor: Annotated[int, Field(gt=0, le=2**63 - 1, strict=True)]


class Message(BaseModel):
    model_config = ConfigDict(extra="forbid")

    run_id: UUID
    operation: Operation


class Event(BaseModel):
    event_id: int
    run_id: UUID
    at: AwareDatetime
    kind: str
    source: Literal["supervisor", "worker", "postgres", "local_queue", "aws_sqs"]
    attempt_id: UUID | None = None
    details: dict[str, JsonValue]


class Attempt(BaseModel):
    attempt_id: UUID
    message_id: str
    operation_id: UUID
    worker_pid: int
    phase: Literal["first", "replacement"]
    receive_count: int
    received_at: AwareDatetime
    queue_sent_at: AwareDatetime | None
    queue_first_received_at: AwareDatetime | None
    receive_request_id: str | None
    disposition: Literal["inserted", "duplicate", "conflict", "dropped"] | None
    acknowledged_at: AwareDatetime | None
    delete_request_id: str | None


class Effect(Operation):
    effect_id: int
    attempt_id: UUID


class FaultEvidence(BaseModel):
    checkpoint_received: bool = False
    first_transaction_verified: bool = False
    worker_exit_confirmed: bool = False
    first_worker_exit_code: int | None = None
    redelivery_confirmed: bool = False
    replacement_acknowledged: bool = False
    observation_completed: bool = False
    issue: str | None = None


class Verdict(BaseModel):
    run_id: UUID
    status: Status
    reason_code: str
    reason: str
    expected: Operation
    observed_amounts_minor: dict[str, int] | None
    effect_count: int | None


class RunSummary(BaseModel):
    run_id: UUID
    scenario: Scenario
    queue_backend: Backend
    status: Status
    started_at: AwareDatetime
    finished_at: AwareDatetime
    attempt_count: int
    effect_count: int | None
    recovery_ms: int | None


class Report(BaseModel):
    schema_version: Literal["1.0"] = "1.0"
    summary: RunSummary
    queue_message_id: str | None
    visibility_timeout_seconds: int | None
    observation_seconds: int
    fault: FaultEvidence
    verdict: Verdict
    attempts: list[Attempt]
    effects: list[Effect] | None
    events: list[Event]
    reproduction_command: str


class ReplayReport(BaseModel):
    schema_version: Literal["1.0"] = "1.0"
    evidence_kind: Literal["local_replay"] = "local_replay"
    replay_id: UUID
    source_run_id: UUID
    source_effect_id: int
    worker: ReplayWorker
    finished_at: AwareDatetime
    status: Status
    reason: str
    operation: Operation
    baseline: Effect
    final_effects: list[Effect] | None
    replay_attempts: list[Attempt]
    observation_completed: bool
    disposable_state_removed: bool
    reproduction_command: str


class EventList(BaseModel):
    run_id: UUID
    events: list[Event]


class RunList(BaseModel):
    runs: list[RunSummary]


class Comparison(BaseModel):
    left: RunSummary
    right: RunSummary
    left_verdict: Verdict
    right_verdict: Verdict
    observed_delta_minor: dict[str, int] | None


class Health(BaseModel):
    status: Literal["ok"] = "ok"


class ErrorResponse(BaseModel):
    detail: str

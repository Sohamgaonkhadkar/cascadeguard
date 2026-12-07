import os
import time
from datetime import UTC, datetime
from uuid import UUID, uuid4

from . import db
from .config import ConfigurationError, Settings
from .models import Backend, Effect, FaultEvidence, Message, ReplayReport, ReplayWorker, Scenario, Status
from .queue import LocalQueue, safe_error
from .supervisor import observe_replacement
from .worker import WorkerJob


def seed_copy(conn, replay_id: UUID, source_id: UUID, source_effect: Effect, scenario: Scenario) -> UUID:
    seed_attempt_id = uuid4()
    attempt = conn.execute(
        """INSERT INTO cascadeguard.attempts
           (attempt_id, run_id, message_id, operation_id, worker_pid, phase, receive_count, disposition)
           SELECT %s, %s, message_id, operation_id, worker_pid, phase, receive_count, disposition
           FROM cascadeguard.attempts WHERE run_id = %s AND attempt_id = %s""",
        (seed_attempt_id, replay_id, source_id, source_effect.attempt_id),
    )
    effect = conn.execute(
        """INSERT INTO cascadeguard.effects
           (run_id, worker_mode, attempt_id, operation_id, customer_id, currency, amount_minor)
           SELECT %s, %s, %s, operation_id, customer_id, currency, amount_minor
           FROM cascadeguard.effects WHERE run_id = %s AND effect_id = %s""",
        (replay_id, scenario.worker_mode, seed_attempt_id, source_id, source_effect.effect_id),
    )
    if attempt.rowcount != 1 or effect.rowcount != 1:
        raise ConfigurationError("The original ledger snapshot changed before it could be copied.")
    return seed_attempt_id


def remove_copy(conn, replay_id: UUID) -> None:
    with conn.transaction():
        for table in ("local_messages", "events", "effects", "attempts", "runs"):
            # Table names are fixed here. Every statement is scoped to the generated replay ID.
            conn.execute(f"DELETE FROM cascadeguard.{table} WHERE run_id = %s", (replay_id,))


def run_preflight(settings: Settings, source_id: UUID, worker: ReplayWorker) -> ReplayReport:
    if os.name != "posix" or settings.backend is not Backend.LOCAL:
        raise ConfigurationError("Run the local replay preflight in Docker Compose or on Linux/WSL.")

    source = db.get_report(settings.reader_dsn, source_id)
    if source is None or not source.effects or len(source.effects) != 1:
        raise ConfigurationError("Select a finalized source run with exactly one verified ledger effect.")
    operation = source.verdict.expected
    source_effect = source.effects[0]
    historical_payload = source_effect.model_dump(exclude={"effect_id", "attempt_id"})
    if historical_payload != operation.model_dump():
        raise ConfigurationError("The source effect must match the historical operation.")
    if db.read_effects(settings.reader_dsn, source_id) != source.effects:
        raise ConfigurationError("The source ledger differs from its finalized report.")

    replay_id = uuid4()
    scenario = Scenario(worker.value)
    cleanup_ok = False
    problem = None
    final_effects = None
    attempts = []
    observation_completed = False
    fault = FaultEvidence()
    with db.connect(settings.writer_dsn) as conn:
        with conn.transaction():
            db.create_run(conn, replay_id, scenario, Backend.LOCAL, operation)
            seed_attempt_id = seed_copy(conn, replay_id, source_id, source_effect, scenario)

        try:
            seeded = db.read_effects(settings.reader_dsn, replay_id)
            if (
                len(seeded) != 1
                or seeded[0].model_dump(exclude={"effect_id", "attempt_id"}) != historical_payload
            ):
                raise ConfigurationError("The disposable ledger differs from the original snapshot.")
            baseline = seeded[0]
            try:
                sent = LocalQueue(conn, replay_id).send(Message(run_id=replay_id, operation=operation))
                job = WorkerJob(replay_id, sent.message_id, scenario, "replacement", time.monotonic() + 12, 1)
                observe_replacement(conn, settings, job, fault)
            except Exception as error:
                problem = safe_error(error)

            try:
                attempts, events = db.load_evidence(conn, replay_id)
                attempts = [attempt for attempt in attempts if attempt.attempt_id != seed_attempt_id]
                observation_completed = any(event.kind == "observation_completed" for event in events)
                final_effects = db.read_effects(settings.reader_dsn, replay_id)
            except Exception as error:
                problem = safe_error(error)
        finally:
            try:
                remove_copy(conn, replay_id)
                cleanup_ok = True
            except Exception as error:
                problem = f"disposable state cleanup failed ({safe_error(error)})"

    if final_effects is None:
        status, reason = Status.INCONCLUSIVE, "The replay ledger could not be read."
    elif final_effects != [baseline]:
        status, reason = Status.FAIL, "Replaying the operation changed the committed ledger."
    elif (
        not fault.issue and not problem and observation_completed and len(attempts) == 1
        and attempts[0].disposition == "duplicate" and attempts[0].acknowledged_at is not None
    ):
        status, reason = Status.PASS, "The worker acknowledged the replay and preserved the original effect."
    else:
        status, reason = Status.INCONCLUSIVE, "The replay did not produce a complete acknowledgment trail."
    if fault.issue:
        reason += f" Worker outcome was {fault.issue}."
    if problem:
        reason += f" Diagnostic reported {problem}."
    return ReplayReport(
        replay_id=replay_id, source_run_id=source_id, source_effect_id=source_effect.effect_id, worker=worker,
        finished_at=datetime.now(UTC), status=status, reason=reason, operation=operation, baseline=baseline,
        final_effects=final_effects, replay_attempts=attempts, observation_completed=observation_completed,
        disposable_state_removed=cleanup_ok,
        reproduction_command=f"cascadeguard replay-preflight {source_id} --worker {worker.value}",
    )

import multiprocessing
import os
import shlex
import signal
import time
from collections.abc import Callable
from dataclasses import dataclass
from datetime import UTC, datetime
from multiprocessing.connection import wait
from uuid import UUID, uuid4

from . import db
from .config import ConfigurationError, Settings
from .models import Attempt, Backend, Effect, Event, FaultEvidence, Message, Operation, Report, RunSummary, Scenario
from .queue import LocalQueue, open_queue, safe_error
from .verify import evaluate
from .worker import Checkpoint, WorkerJob, worker_main


@dataclass(frozen=True)
class Limits:
    checkpoint_seconds: int = 12
    recovery_seconds: int = 60
    observation_seconds: int = 2


def launch(settings: Settings, job: WorkerJob):
    ctx = multiprocessing.get_context("spawn")
    parent, child = ctx.Pipe()
    process = ctx.Process(target=worker_main, args=(settings, job, child), daemon=True)
    try:
        process.start()
    except BaseException:
        parent.close()
        raise
    finally:
        child.close()
    return process, parent


def force_exit(process) -> int | None:
    if process.is_alive():
        process.terminate()
        process.join(2)
    if process.is_alive():
        process.kill()
        process.join(2)
    return process.exitcode


def first_worker(conn, settings: Settings, job: WorkerJob, fault: FaultEvidence) -> tuple[Checkpoint | None, float]:
    process, channel = launch(settings, job)
    checkpoint = None
    try:
        with channel:
            ready = wait([channel, process.sentinel], max(0, job.deadline - time.monotonic()))
            if channel in ready:
                try:
                    candidate = channel.recv()
                except EOFError:
                    candidate = None
                if isinstance(candidate, Checkpoint) and candidate.pid == process.pid:
                    checkpoint = candidate
                    fault.checkpoint_received = True
                    db.log_event(
                        conn, job.run_id, "checkpoint_received", "supervisor", checkpoint.attempt_id,
                        worker_pid=process.pid,
                    )
            if checkpoint is None:
                fault.issue = "checkpoint_timeout" if not ready else "worker_exited_before_checkpoint"
            exit_code = force_exit(process)
            confirmed_exit_at = time.monotonic()
    finally:
        force_exit(process)
        if process.exitcode is not None:
            process.close()

    fault.first_worker_exit_code = exit_code
    forced_exit = exit_code in (-signal.SIGTERM, -signal.SIGKILL)
    fault.worker_exit_confirmed = checkpoint is not None and forced_exit
    db.log_event(
        conn, job.run_id, "first_worker_exit", "supervisor",
        checkpoint.attempt_id if checkpoint else None,
        exit_code=exit_code, forced_exit=forced_exit, injected_fault_confirmed=fault.worker_exit_confirmed,
    )
    return checkpoint, confirmed_exit_at


def observe_replacement(conn, settings: Settings, job: WorkerJob, fault: FaultEvidence) -> None:
    process, channel = launch(settings, job)
    timed_out = False
    try:
        with channel:
            # Allow a bounded interval for the process to release its connection after polling.
            process.join(max(0, job.deadline - time.monotonic()) + 1)
            timed_out = process.is_alive()
            exit_code = force_exit(process)
    finally:
        force_exit(process)
        if process.exitcode is not None:
            process.close()
    db.log_event(conn, job.run_id, "replacement_exit", "supervisor", exit_code=exit_code, timed_out=timed_out)
    if timed_out or exit_code != 0:
        fault.issue = "replacement_timeout" if timed_out else "replacement_error"


def correlate(
    attempts: list[Attempt], events: list[Event], checkpoint: Checkpoint | None,
    message_id: str | None, fault: FaultEvidence,
) -> int | None:
    first = next((attempt for attempt in attempts if checkpoint and attempt.attempt_id == checkpoint.attempt_id), None)
    exit_event = next((event for event in events if event.kind == "first_worker_exit"), None)
    receives_after_exit = {
        event.attempt_id for event in events
        if exit_event and event.event_id > exit_event.event_id and event.kind == "message_received"
    }
    matching_attempts = [
        attempt for attempt in attempts
        if first and attempt.phase == "replacement" and attempt.message_id == message_id
        and attempt.operation_id == first.operation_id and attempt.attempt_id in receives_after_exit
        and attempt.receive_count > first.receive_count
    ]
    fault.redelivery_confirmed = bool(first and first.acknowledged_at is None and matching_attempts)
    acknowledgments = [
        attempt.acknowledged_at
        for attempt in attempts
        if attempt.phase == "replacement" and attempt.message_id == message_id and attempt.acknowledged_at
    ]
    fault.replacement_acknowledged = bool(acknowledgments)
    fault.observation_completed = any(event.kind == "observation_completed" for event in events)
    matching_ids = {attempt.attempt_id for attempt in matching_attempts}
    return next(
        (event.details["recovery_ms"] for event in events
         if event.kind == "delete_acknowledged" and event.attempt_id in matching_ids),
        None,
    )


def run_experiment(
    settings: Settings,
    scenario: Scenario,
    limits: Limits = Limits(),
    *,
    reader: Callable[[str, UUID], list[Effect]] = db.read_effects,
) -> Report:
    if os.name != "posix":
        raise ConfigurationError("Run crash experiments in Docker Compose or WSL on Windows.")
    run_id = uuid4()
    expected = Operation(operation_id=uuid4(), customer_id="customer-500", currency="INR", amount_minor=50_000)
    fault = FaultEvidence()
    checkpoint = None
    message_id = None
    visibility = None
    with db.connect(settings.writer_dsn) as conn:
        started_at = db.create_run(conn, run_id, scenario, settings.backend, expected)
        db.log_event(conn, run_id, "run_started", "supervisor", worker_mode=scenario.worker_mode)
        queue = None
        try:
            queue = open_queue(settings, conn, run_id)
            queue_info = queue.inspect()
            visibility = queue_info.visibility_timeout
            if limits.recovery_seconds <= visibility + limits.observation_seconds:
                raise ConfigurationError("Recovery timeout must exceed visibility plus the observation window.")
            if settings.backend is Backend.AWS and visibility < limits.checkpoint_seconds + 3:
                raise ConfigurationError("AWS visibility must exceed the checkpoint timeout by at least three seconds.")
            if not db.acquire_queue_lock(conn, queue_info.identity):
                fault.issue = "queue_busy"
                db.log_event(conn, run_id, "queue_busy", "supervisor")
            else:
                sent = queue.send(Message(run_id=run_id, operation=expected))
                message_id = sent.message_id
                db.log_event(conn, run_id, "message_sent", queue.source, message_id=message_id, request_id=sent.request_id)
                checkpoint, confirmed_exit_at = first_worker(
                    conn, settings,
                    WorkerJob(run_id, message_id, scenario, "first", time.monotonic() + limits.checkpoint_seconds,
                              limits.observation_seconds),
                    fault,
                )
                if fault.worker_exit_confirmed:
                    try:
                        first_effects = reader(settings.reader_dsn, run_id)
                        initial_attempts, _ = db.load_evidence(conn, run_id)
                        initial_attempt = next(
                            attempt for attempt in initial_attempts if attempt.attempt_id == checkpoint.attempt_id
                        )
                        if scenario is Scenario.DROP:
                            fault.first_transaction_verified = initial_attempt.disposition == "dropped" and not first_effects
                        else:
                            fault.first_transaction_verified = (
                                initial_attempt.disposition == "inserted"
                                and len(first_effects) == 1
                                and first_effects[0].attempt_id == checkpoint.attempt_id
                            )
                        db.log_event(
                            conn, run_id, "first_transaction_checked", "postgres", checkpoint.attempt_id,
                            effect_count=len(first_effects), verified=fault.first_transaction_verified,
                        )
                    except Exception as error:
                        db.log_event(conn, run_id, "initial_ledger_read_error", "postgres", error=safe_error(error))
                    observe_replacement(
                        conn, settings,
                        WorkerJob(run_id, message_id, scenario, "replacement", time.monotonic() + limits.recovery_seconds,
                                  limits.observation_seconds, confirmed_exit_at),
                        fault,
                    )
        except ConfigurationError as error:
            fault.issue = "queue_configuration"
            db.log_event(conn, run_id, fault.issue, "supervisor", error=str(error))
        except (KeyboardInterrupt, Exception) as error:
            fault.issue = "interrupted" if isinstance(error, KeyboardInterrupt) else "experiment_error"
            db.log_event(conn, run_id, fault.issue, "supervisor", error=safe_error(error))
        finally:
            if isinstance(queue, LocalQueue) and message_id is not None:
                queue.cleanup()

        try:
            expected = db.read_expectation(settings.reader_dsn, run_id)
            effects = reader(settings.reader_dsn, run_id)
        except Exception as error:
            effects = None
            db.log_event(conn, run_id, "ledger_read_error", "postgres", error=safe_error(error))
        attempts, events = db.load_evidence(conn, run_id)
        recovery_ms = correlate(attempts, events, checkpoint, message_id, fault)
        verdict = evaluate(run_id, expected, effects, fault)
        reproduction = shlex.join([
            "cascadeguard", "run", scenario.value, "--backend", settings.backend.value,
            "--checkpoint-timeout", str(limits.checkpoint_seconds),
            "--recovery-timeout", str(limits.recovery_seconds),
            "--observation-seconds", str(limits.observation_seconds),
        ])
        summary = RunSummary(
            run_id=run_id, scenario=scenario, queue_backend=settings.backend, status=verdict.status,
            started_at=started_at, finished_at=datetime.now(UTC), attempt_count=len(attempts),
            effect_count=verdict.effect_count, recovery_ms=recovery_ms,
        )
        report = Report(
            summary=summary, queue_message_id=message_id, visibility_timeout_seconds=visibility,
            observation_seconds=limits.observation_seconds, fault=fault, verdict=verdict, attempts=attempts,
            effects=effects, events=events, reproduction_command=reproduction,
        )
        db.save_report(conn, report)
    return report

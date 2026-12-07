import os
import time
from dataclasses import dataclass
from multiprocessing.connection import Connection
from typing import Literal
from uuid import UUID, uuid4

from pydantic import ValidationError

from . import db
from .config import Settings
from .models import Message, Operation, Scenario
from .queue import Delivery, open_queue, safe_error


@dataclass(frozen=True)
class WorkerJob:
    run_id: UUID
    message_id: str
    scenario: Scenario
    phase: Literal["first", "replacement"]
    deadline: float
    observation_seconds: int
    confirmed_exit_at: float | None = None


@dataclass(frozen=True)
class Checkpoint:
    attempt_id: UUID
    pid: int


def record_receive(conn, job: WorkerJob, queue_source: str, delivery: Delivery, operation: Operation) -> UUID:
    attempt_id = uuid4()
    with conn.transaction():
        conn.execute(
            """INSERT INTO cascadeguard.attempts
               (attempt_id, run_id, message_id, operation_id, worker_pid, phase, receive_count,
                queue_sent_at, queue_first_received_at, receive_request_id)
               VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s, %s)""",
            (
                attempt_id, job.run_id, delivery.message_id, operation.operation_id, os.getpid(),
                job.phase, delivery.receive_count, delivery.sent_at, delivery.first_received_at,
                delivery.request_id,
            ),
        )
        db.log_event(
            conn, job.run_id, "message_received", queue_source, attempt_id,
            phase=job.phase, message_id=delivery.message_id, receive_count=delivery.receive_count,
        )
    return attempt_id


def apply_refund(conn, run_id: UUID, attempt_id: UUID, mode: str, operation: Operation) -> str:
    """Apply the fixture inside the caller's transaction."""
    if mode == "drop":
        return "dropped"

    values = (
        run_id, mode, attempt_id, operation.operation_id, operation.customer_id,
        operation.currency, operation.amount_minor,
    )
    insert = """INSERT INTO cascadeguard.effects
                (run_id, worker_mode, attempt_id, operation_id, customer_id, currency, amount_minor)
                VALUES (%s, %s, %s, %s, %s, %s, %s)"""
    if mode == "unsafe":
        conn.execute(insert, values)
        return "inserted"
    if mode != "protected":
        raise ValueError("Unknown worker mode")

    inserted = conn.execute(
        insert + """ ON CONFLICT (run_id, operation_id) WHERE worker_mode = 'protected'
                     DO NOTHING RETURNING effect_id""",
        values,
    ).fetchone()
    if inserted:
        return "inserted"

    # This is a separate statement under READ COMMITTED. If the INSERT waited
    # for another transaction to commit, its row is visible in this snapshot.
    existing = conn.execute(
        """SELECT operation_id, customer_id, currency, amount_minor FROM cascadeguard.effects
           WHERE run_id = %s AND operation_id = %s AND worker_mode = 'protected'""",
        (run_id, operation.operation_id),
    ).fetchone()
    if existing is None:
        raise RuntimeError("The winning protected effect disappeared")
    if Operation.model_validate(existing) == operation:
        return "duplicate"
    fields = [
        name for name in ("customer_id", "amount_minor", "currency")
        if existing[name] != getattr(operation, name)
    ]
    db.log_event(conn, run_id, "payload_conflict", "postgres", attempt_id, fields=fields)
    return "conflict"


def commit_attempt(conn, job: WorkerJob, attempt_id: UUID, operation: Operation) -> str:
    with conn.transaction():
        conn.execute("SET TRANSACTION ISOLATION LEVEL READ COMMITTED")
        disposition = apply_refund(conn, job.run_id, attempt_id, job.scenario.worker_mode, operation)
        conn.execute(
            "UPDATE cascadeguard.attempts SET disposition = %s WHERE attempt_id = %s",
            (disposition, attempt_id),
        )
        db.log_event(conn, job.run_id, "transaction_outcome", "postgres", attempt_id, disposition=disposition)
    return disposition


def record_delete(
    conn, job: WorkerJob, queue_source: str, attempt_id: UUID, request_id: str | None,
) -> None:
    recovery_ms = None if job.confirmed_exit_at is None else int((time.monotonic() - job.confirmed_exit_at) * 1000)
    with conn.transaction():
        conn.execute(
            """UPDATE cascadeguard.attempts
               SET acknowledged_at = clock_timestamp(), delete_request_id = %s WHERE attempt_id = %s""",
            (request_id, attempt_id),
        )
        db.log_event(
            conn, job.run_id, "delete_acknowledged", queue_source, attempt_id,
            request_id=request_id, recovery_ms=recovery_ms,
        )


def process_messages(settings: Settings, job: WorkerJob, channel: Connection, conn) -> None:
    queue = open_queue(settings, conn, job.run_id)
    deadline = job.deadline
    observation_end = None
    while time.monotonic() < deadline:
        if channel.poll(0):
            return  # The supervisor closed its end.
        delivery = queue.receive(deadline)
        if not delivery:
            continue
        if delivery.message_id != job.message_id:
            db.log_event(conn, job.run_id, "foreign_delivery_ignored", queue.source, phase=job.phase)
            continue
        try:
            message = Message.model_validate_json(delivery.body)
        except ValidationError:
            db.log_event(conn, job.run_id, "invalid_message", queue.source, phase=job.phase)
            return
        if message.run_id != job.run_id:
            db.log_event(conn, job.run_id, "unexpected_run_id", queue.source, phase=job.phase)
            return
        attempt_id = record_receive(conn, job, queue.source, delivery, message.operation)
        disposition = commit_attempt(conn, job, attempt_id, message.operation)
        if job.phase == "first":
            # The COMMIT response has returned. This branch can never call delete,
            # including when the supervisor exits or the checkpoint deadline passes.
            if job.scenario is not Scenario.NO_CHECKPOINT:
                channel.send(Checkpoint(attempt_id, os.getpid()))
            channel.poll(max(0, job.deadline + 10 - time.monotonic()))
            return
        if disposition == "conflict":
            return
        delete_request_id = queue.delete(delivery)
        record_delete(conn, job, queue.source, attempt_id, delete_request_id)
        if observation_end is None:
            observation_end = time.monotonic() + job.observation_seconds
            deadline = min(deadline, observation_end)

    if observation_end is not None and observation_end <= job.deadline:
        db.log_event(
            conn, job.run_id, "observation_completed", "worker",
            observation_seconds=job.observation_seconds,
        )


def worker_main(settings: Settings, job: WorkerJob, channel: Connection) -> None:
    with channel:
        try:
            with db.connect(settings.writer_dsn) as conn:
                process_messages(settings, job, channel, conn)
        except Exception as error:
            try:
                with db.connect(settings.writer_dsn) as conn:
                    db.log_event(
                        conn, job.run_id, "worker_error", "worker", phase=job.phase, error=safe_error(error),
                    )
            except Exception:
                pass  # The supervisor still observes the exit code if PostgreSQL is unavailable.
            raise SystemExit(1) from None

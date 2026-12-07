from contextlib import contextmanager
from uuid import UUID

import psycopg
from psycopg.rows import dict_row
from psycopg.types.json import Jsonb

from .models import Attempt, Backend, Effect, Event, Operation, Report, RunSummary, Scenario


def connect(dsn: str):
    return psycopg.connect(
        dsn,
        autocommit=True,
        row_factory=dict_row,
        connect_timeout=3,
        options="-c statement_timeout=4000 -c timezone=UTC",
    )


def acquire_queue_lock(conn, queue_identity: str) -> bool:
    row = conn.execute(
        "SELECT pg_try_advisory_lock(hashtextextended(%s, 0)) AS locked",
        (queue_identity,),
    ).fetchone()
    return row["locked"]


def create_run(conn, run_id: UUID, scenario: Scenario, backend: Backend, operation: Operation):
    row = conn.execute(
        """INSERT INTO cascadeguard.runs
           (run_id, scenario, worker_mode, queue_backend, operation_id, customer_id, currency, amount_minor)
           VALUES (%s, %s, %s, %s, %s, %s, %s, %s)
           RETURNING started_at""",
        (
            run_id, scenario.value, scenario.worker_mode, backend.value, operation.operation_id,
            operation.customer_id, operation.currency, operation.amount_minor,
        ),
    ).fetchone()
    return row["started_at"]


def log_event(conn, run_id: UUID, kind: str, source: str, attempt_id=None, **details) -> None:
    conn.execute(
        """INSERT INTO cascadeguard.events (run_id, kind, source, attempt_id, details)
           VALUES (%s, %s, %s, %s, %s)""",
        (run_id, kind, source, attempt_id, Jsonb(details)),
    )


def load_evidence(conn, run_id: UUID) -> tuple[list[Attempt], list[Event]]:
    attempt_rows = conn.execute(
        """SELECT attempt_id, message_id, operation_id, worker_pid, phase, receive_count,
                  received_at, queue_sent_at, queue_first_received_at, receive_request_id,
                  disposition, acknowledged_at, delete_request_id
           FROM cascadeguard.attempts WHERE run_id = %s ORDER BY received_at, attempt_id""",
        (run_id,),
    ).fetchall()
    event_rows = conn.execute(
        """SELECT event_id, run_id, at, kind, source, attempt_id, details
           FROM cascadeguard.events WHERE run_id = %s ORDER BY event_id""",
        (run_id,),
    ).fetchall()
    return (
        [Attempt.model_validate(row) for row in attempt_rows],
        [Event.model_validate(row) for row in event_rows],
    )


@contextmanager
def read_connection(dsn: str):
    with connect(dsn) as conn, conn.transaction():
        conn.execute("SET TRANSACTION READ ONLY")
        privileges = conn.execute(
            """SELECT has_table_privilege('cascadeguard.effects', 'INSERT, UPDATE, DELETE, TRUNCATE')
                OR has_table_privilege('cascadeguard.reports', 'INSERT, UPDATE, DELETE, TRUNCATE')
                AS can_write"""
        ).fetchone()
        if privileges["can_write"]:
            raise PermissionError("The reader role must have SELECT-only access to effects and reports.")
        yield conn


def read_effects(dsn: str, run_id: UUID) -> list[Effect]:
    with read_connection(dsn) as conn:
        rows = conn.execute(
            """SELECT effect_id, attempt_id, operation_id, customer_id, currency, amount_minor
               FROM cascadeguard.effects WHERE run_id = %s ORDER BY effect_id""",
            (run_id,),
        ).fetchall()
    return [Effect.model_validate(row) for row in rows]


def check_reader(dsn: str) -> None:
    with read_connection(dsn) as conn:
        conn.execute("SELECT effect_id FROM cascadeguard.effects LIMIT 0")
        conn.execute("SELECT run_id FROM cascadeguard.reports LIMIT 0")


def save_report(conn, report: Report) -> None:
    summary = report.summary
    conn.execute(
        "INSERT INTO cascadeguard.reports (run_id, finished_at, report) VALUES (%s, %s, %s)",
        (summary.run_id, summary.finished_at, Jsonb(report.model_dump(mode="json"))),
    )


def get_report(dsn: str, run_id: UUID) -> Report | None:
    with read_connection(dsn) as conn:
        row = conn.execute(
            "SELECT report FROM cascadeguard.reports WHERE run_id = %s",
            (run_id,),
        ).fetchone()
    return Report.model_validate(row["report"]) if row else None


def recent_reports(dsn: str, limit: int) -> list[RunSummary]:
    with read_connection(dsn) as conn:
        rows = conn.execute(
            """SELECT report->'summary' AS summary FROM cascadeguard.reports
               ORDER BY finished_at DESC, run_id DESC LIMIT %s""",
            (limit,),
        ).fetchall()
    return [RunSummary.model_validate(row["summary"]) for row in rows]


def read_expectation(dsn: str, run_id: UUID) -> Operation:
    with read_connection(dsn) as conn:
        row = conn.execute(
            """SELECT operation_id, customer_id, currency, amount_minor
               FROM cascadeguard.runs WHERE run_id = %s""",
            (run_id,),
        ).fetchone()
    return Operation.model_validate(row)

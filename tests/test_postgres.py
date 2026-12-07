import os
import time
from concurrent.futures import ThreadPoolExecutor
from queue import Queue
from threading import Event
from uuid import uuid4

import pytest
from fastapi.testclient import TestClient
from psycopg.errors import InsufficientPrivilege

from cascadeguard import db
from cascadeguard.api import app
from cascadeguard.config import ConfigurationError, Settings
from cascadeguard.models import Backend, Message, Operation, ReplayWorker, Scenario, Status
from cascadeguard.queue import Delivery, LocalQueue, QueueError
from cascadeguard.replay import run_preflight
from cascadeguard.supervisor import Limits, run_experiment
from cascadeguard.worker import WorkerJob, apply_refund, commit_attempt, record_receive

pytestmark = pytest.mark.postgres


@pytest.fixture(scope="module")
def settings():
    if not os.environ.get("CASCADEGUARD_DSN") or not os.environ.get("CASCADEGUARD_READER_DSN"):
        pytest.skip("Set the writer and reader DSNs for PostgreSQL integration tests")
    return Settings.from_env()


@pytest.fixture
def expected():
    return Operation(operation_id=uuid4(), customer_id="c", amount_minor=50_000, currency="INR")


@pytest.mark.parametrize(
    ("scenario", "status", "code", "count", "attempts"),
    [
        (Scenario.UNSAFE, Status.FAIL, "duplicate_effect", 2, 2),
        (Scenario.PROTECTED, Status.PASS, "expected_effect", 1, 2),
        (Scenario.DROP, Status.FAIL, "missing_effect", 0, 2),
        (Scenario.NO_CHECKPOINT, Status.INCONCLUSIVE, "checkpoint_timeout", 1, 1),
    ],
)
def test_real_process_crash_against_postgres(settings, scenario, status, code, count, attempts):
    limits = Limits(checkpoint_seconds=3 if scenario is Scenario.NO_CHECKPOINT else 8, recovery_seconds=15, observation_seconds=1)
    report = run_experiment(settings, scenario, limits)
    assert report.summary.status == status
    assert report.verdict.reason_code == code
    assert report.summary.effect_count == count
    assert report.summary.attempt_count == attempts
    assert {attempt.message_id for attempt in report.attempts} == {report.queue_message_id}
    assert report.attempts[0].acknowledged_at is None
    if attempts == 2:
        first, replacement = report.attempts
        assert first.worker_pid != replacement.worker_pid
        assert [first.receive_count, replacement.receive_count] == [1, 2]
        assert replacement.acknowledged_at is not None
        assert report.fault.first_worker_exit_code < 0
        assert report.fault.redelivery_confirmed
        kinds = [event.kind for event in report.events]
        assert kinds.index("transaction_outcome") < kinds.index("checkpoint_received")
        assert kinds.index("checkpoint_received") < kinds.index("first_worker_exit")
        assert kinds.index("first_worker_exit") < kinds.index("delete_acknowledged")
        assert report.summary.recovery_ms >= 0
    else:
        assert not report.fault.checkpoint_received
        assert report.summary.recovery_ms is None
    assert db.get_report(settings.reader_dsn, report.summary.run_id) == report
    with TestClient(app) as client:
        response = client.get(f"/api/runs/{report.summary.run_id}")
    assert response.json() == report.model_dump(mode="json")
    if scenario is Scenario.UNSAFE:
        with pytest.raises(ConfigurationError, match="exactly one"):
            run_preflight(settings, report.summary.run_id, ReplayWorker.PROTECTED)


def test_replay_uses_and_removes_committed_copies(settings):
    source = run_experiment(settings, Scenario.PROTECTED, Limits(8, 15, 1))
    assert source.verdict.status is Status.PASS
    source_id = source.summary.run_id

    for worker, status, count, disposition in (
        (ReplayWorker.PROTECTED, Status.PASS, 1, "duplicate"),
        (ReplayWorker.UNSAFE, Status.FAIL, 2, "inserted"),
    ):
        report = run_preflight(settings, source_id, worker)
        assert report.status is status
        assert report.operation.operation_id == source.verdict.expected.operation_id
        assert report.source_effect_id == source.effects[0].effect_id
        assert report.baseline.effect_id != report.source_effect_id
        assert len(report.final_effects) == count
        assert report.final_effects[0] == report.baseline
        assert len(report.replay_attempts) == 1
        assert report.replay_attempts[0].disposition == disposition
        assert report.replay_attempts[0].acknowledged_at is not None
        assert report.observation_completed and report.disposable_state_removed
        with db.connect(settings.writer_dsn) as conn:
            assert not conn.execute(
                "SELECT 1 FROM cascadeguard.runs WHERE run_id = %s", (report.replay_id,),
            ).fetchone()

    assert db.read_effects(settings.reader_dsn, source_id) == source.effects
    assert db.get_report(settings.reader_dsn, source_id) == source


def test_unavailable_verifier_preserves_crash_evidence(settings):
    def unreadable(_dsn, _run_id):
        raise PermissionError("test-only stand-in for a failed independent query")

    report = run_experiment(settings, Scenario.PROTECTED, Limits(8, 15, 1), reader=unreadable)
    assert report.verdict.status is Status.INCONCLUSIVE
    assert report.verdict.reason_code == "ledger_unreadable"
    assert report.effects is None
    assert report.fault.redelivery_confirmed
    assert "ledger_read_error" in {event.kind for event in report.events}


def test_reader_cannot_write_the_ledger(settings):
    db.check_reader(settings.reader_dsn)
    with pytest.raises(PermissionError, match="SELECT-only"):
        db.check_reader(settings.writer_dsn)
    with db.connect(settings.reader_dsn) as conn, pytest.raises(InsufficientPrivilege):
        conn.execute("DELETE FROM cascadeguard.effects WHERE false")


def test_queue_lock_excludes_a_second_supervisor(settings):
    key = f"queue-test:{uuid4()}"
    with db.connect(settings.writer_dsn) as owner, db.connect(settings.writer_dsn) as other:
        assert db.acquire_queue_lock(owner, key)
        assert not db.acquire_queue_lock(other, key)
    with db.connect(settings.writer_dsn) as next_owner:
        assert db.acquire_queue_lock(next_owner, key)


def test_local_queue_rotates_receipt_on_redelivery(settings, expected):
    run_id = uuid4()
    with db.connect(settings.writer_dsn) as conn:
        db.create_run(conn, run_id, Scenario.PROTECTED, Backend.LOCAL, expected)
        queue = LocalQueue(conn, run_id)
        queue.send(Message(run_id=run_id, operation=expected))
        try:
            first = queue.receive(time.monotonic() + 1)
            assert first.receive_count == 1
            assert queue.receive(time.monotonic() + 0.15) is None
            conn.execute(
                "UPDATE cascadeguard.local_messages SET visible_at = clock_timestamp() WHERE run_id = %s",
                (run_id,),
            )
            replacement = queue.receive(time.monotonic() + 1)
            assert replacement.message_id == first.message_id
            assert replacement.receive_count == 2
            assert replacement.receipt != first.receipt
            with pytest.raises(QueueError):
                queue.delete(first)
            queue.delete(replacement)
        finally:
            queue.cleanup()


def prepared_job(conn, expected):
    run_id = uuid4()
    db.create_run(conn, run_id, Scenario.PROTECTED, Backend.LOCAL, expected)
    return WorkerJob(run_id, str(uuid4()), Scenario.PROTECTED, "replacement", time.monotonic() + 15, 1)


def prepare_attempt(conn, job, operation):
    return record_receive(conn, job, "local_queue", Delivery(job.message_id, "", "", 1), operation)


def test_conflicting_payload_preserves_winning_effect(settings, expected):
    with db.connect(settings.writer_dsn) as conn:
        job = prepared_job(conn, expected)
        first = prepare_attempt(conn, job, expected)
        assert commit_attempt(conn, job, first, expected) == "inserted"
        conflicting = Operation.model_validate(
            expected.model_dump() | {"customer_id": "another", "amount_minor": 12_345, "currency": "USD"}
        )
        other = prepare_attempt(conn, job, conflicting)
        assert commit_attempt(conn, job, other, conflicting) == "conflict"
        _, events = db.load_evidence(conn, job.run_id)
        conflict = next(event for event in events if event.kind == "payload_conflict")
    effects = db.read_effects(settings.reader_dsn, job.run_id)
    assert len(effects) == 1
    assert effects[0].attempt_id == first
    assert conflict.attempt_id == other
    assert set(conflict.details["fields"]) == {"customer_id", "amount_minor", "currency"}


def test_simultaneous_protected_inserts_have_exactly_one_effect(settings, expected):
    first_inserted, release_first = Event(), Event()
    second_pid = Queue()

    with db.connect(settings.writer_dsn) as observer:
        job = prepared_job(observer, expected)
        first_attempt = prepare_attempt(observer, job, expected)
        second_attempt = prepare_attempt(observer, job, expected)

        def winner():
            with db.connect(settings.writer_dsn) as conn, conn.transaction():
                result = apply_refund(conn, job.run_id, first_attempt, "protected", expected)
                first_inserted.set()
                if not release_first.wait(timeout=4):
                    raise TimeoutError("Test did not release the winning transaction")
                return result

        def contender():
            with db.connect(settings.writer_dsn) as conn:
                second_pid.put(conn.info.backend_pid)
                return commit_attempt(conn, job, second_attempt, expected)

        with ThreadPoolExecutor(max_workers=2) as pool:
            first_result = pool.submit(winner)
            try:
                assert first_inserted.wait(timeout=2)
                second_result = pool.submit(contender)
                pid = second_pid.get(timeout=2)
                deadline = time.monotonic() + 2
                while time.monotonic() < deadline:
                    row = observer.execute("SELECT pg_blocking_pids(%s) AS pids", (pid,)).fetchone()
                    if row["pids"]:
                        break
                    time.sleep(0.02)
                else:
                    pytest.fail("The concurrent insert never waited on the winner")
            finally:
                release_first.set()
            assert first_result.result(timeout=3) == "inserted"
            assert second_result.result(timeout=3) == "duplicate"

    effects = db.read_effects(settings.reader_dsn, job.run_id)
    assert [effect.attempt_id for effect in effects] == [first_attempt]

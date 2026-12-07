import argparse
import json
import os
import sys
from pathlib import Path
from tempfile import NamedTemporaryFile
from uuid import UUID, uuid4

from . import db
from .comparison import compare
from .config import ConfigurationError, Settings, reader_dsn_from_env
from .models import Backend, ReplayWorker, Report, Scenario, Status
from .queue import open_queue, safe_error
from .replay import run_preflight
from .supervisor import Limits, run_experiment

EXIT_CODES = {Status.PASS: 0, Status.FAIL: 1, Status.INCONCLUSIVE: 2}


def require_report(dsn: str, run_id: UUID) -> Report:
    report = db.get_report(dsn, run_id)
    if report is None:
        raise ConfigurationError(f"Run {run_id} has no finalized report.")
    return report


def print_report(report: Report) -> None:
    summary = report.summary
    verdict = report.verdict
    expected = verdict.expected
    amounts = verdict.observed_amounts_minor
    if amounts is None:
        observed = "unavailable"
    else:
        observed = ", ".join(f"{minor:,} {currency} minor units" for currency, minor in amounts.items())
        observed = observed or f"0 {expected.currency} minor units"
    print(f"{summary.status}  {summary.scenario}  [{summary.queue_backend}]  {summary.run_id}")
    print(f"Expected {expected.amount_minor:,} {expected.currency} minor units | observed {observed}")
    print(f"Attempts {summary.attempt_count} | committed effects {summary.effect_count}")
    if summary.recovery_ms is not None:
        print(f"Recovery {summary.recovery_ms} ms from confirmed exit to replacement acknowledgment")
    print(verdict.reason)


def write_file(path: Path, contents: str) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    with NamedTemporaryFile(mode="w", encoding="utf-8", dir=path.parent, delete=False) as stream:
        temporary = Path(stream.name)
        try:
            stream.write(contents)
            stream.write("\n")
        except BaseException:
            stream.close()
            temporary.unlink(missing_ok=True)
            raise
    try:
        # Reports contain sanitized evidence. Allow the host user to read a
        # report created by the container's application UID.
        temporary.chmod(0o644)
        os.replace(temporary, path)
    finally:
        temporary.unlink(missing_ok=True)


def positive_int(value: str) -> int:
    result = int(value)
    if result <= 0:
        raise argparse.ArgumentTypeError("must be positive")
    return result


def parser() -> argparse.ArgumentParser:
    cli = argparse.ArgumentParser(prog="cascadeguard", description="Crash-consistency tests for refund workers")
    commands = cli.add_subparsers(dest="command", required=True)
    doctor = commands.add_parser("doctor", help="check PostgreSQL and queue configuration")
    doctor.add_argument("--backend", type=Backend, choices=list(Backend), default=Backend.LOCAL)
    run = commands.add_parser("run", help="execute a synthetic refund scenario")
    run.add_argument("scenario", type=Scenario, choices=list(Scenario))
    run.add_argument("--backend", type=Backend, choices=list(Backend), default=Backend.LOCAL)
    defaults = Limits()
    run.add_argument("--checkpoint-timeout", type=positive_int, default=defaults.checkpoint_seconds)
    run.add_argument("--recovery-timeout", type=positive_int, default=defaults.recovery_seconds)
    run.add_argument("--observation-seconds", type=positive_int, default=defaults.observation_seconds)
    run.add_argument("--report-dir", type=Path, default=Path("reports"))
    inspect = commands.add_parser("inspect", help="read a completed run")
    inspect.add_argument("run_id", type=UUID)
    inspect.add_argument("--json", action="store_true")
    comparison = commands.add_parser("compare", help="compare two completed runs")
    comparison.add_argument("left_run_id", type=UUID)
    comparison.add_argument("right_run_id", type=UUID)
    comparison.add_argument("--json", action="store_true")
    replay = commands.add_parser("replay-preflight", help="replay a recorded operation against a disposable ledger copy")
    replay.add_argument("source_run_id", type=UUID)
    replay.add_argument("--worker", type=ReplayWorker, choices=list(ReplayWorker), default=ReplayWorker.PROTECTED)
    replay.add_argument("--report-dir", type=Path, default=Path("reports"))
    openapi = commands.add_parser("openapi", help="export the read-only API's OpenAPI document")
    openapi.add_argument("--out", type=Path, default=Path("openapi.json"))
    return cli


def main(argv: list[str] | None = None) -> int:
    args = parser().parse_args(argv)
    try:
        if args.command == "run":
            settings = Settings.from_env(args.backend)
            report = run_experiment(
                settings, args.scenario, Limits(args.checkpoint_timeout, args.recovery_timeout, args.observation_seconds),
            )
            print_report(report)
            path = args.report_dir / f"{report.summary.run_id}.json"
            try:
                write_file(path, report.model_dump_json(indent=2))
            except OSError as error:
                print(f"Report remains available via inspect. File export failed ({safe_error(error)}).", file=sys.stderr)
                return 2
            print(f"Report {path}")
            return EXIT_CODES[report.summary.status]

        if args.command == "doctor":
            settings = Settings.from_env(args.backend)
            with db.connect(settings.writer_dsn) as conn:
                conn.execute("SELECT run_id FROM cascadeguard.runs LIMIT 0")
                print("PostgreSQL writer connected and schema is available.")
                db.check_reader(settings.reader_dsn)
                print("PostgreSQL reader has SELECT-only access to ledger effects and reports.")
                queue = open_queue(settings, conn, uuid4())
                info = queue.inspect()
                print(f"{args.backend} queue ready. Visibility timeout {info.visibility_timeout}s.")
            return 0

        if args.command == "replay-preflight":
            report = run_preflight(Settings.from_env(), args.source_run_id, args.worker)
            path = args.report_dir / f"replay-{report.replay_id}.json"
            write_file(path, report.model_dump_json(indent=2))
            print(f"{report.status}  replay-preflight  [{report.worker}]  {report.replay_id}")
            print(report.reason)
            print(f"Report {path}")
            return EXIT_CODES[report.status]

        if args.command == "openapi":
            from .api import app

            write_file(args.out, json.dumps(app.openapi(), indent=2, ensure_ascii=False))
            print(f"OpenAPI {args.out}")
            return 0

        dsn = reader_dsn_from_env()
        if args.command == "inspect":
            report = require_report(dsn, args.run_id)
            if args.json:
                print(report.model_dump_json(indent=2))
            else:
                print_report(report)
            return 0

        left = require_report(dsn, args.left_run_id)
        right = require_report(dsn, args.right_run_id)
        comparison = compare(left, right)
        if args.json:
            print(comparison.model_dump_json(indent=2))
        else:
            print_report(left)
            print()
            print_report(right)
            if comparison.observed_delta_minor is not None:
                print(f"Right minus left in minor units {comparison.observed_delta_minor}")
        return 0
    except (ConfigurationError, PermissionError) as error:
        print(f"Error {error}", file=sys.stderr)
        return 2
    except Exception as error:
        print(f"Error {safe_error(error)}", file=sys.stderr)
        return 2

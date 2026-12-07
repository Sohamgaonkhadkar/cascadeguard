from typing import Annotated
from uuid import UUID

import psycopg
from fastapi import Depends, FastAPI, HTTPException, Query, Request
from fastapi.responses import JSONResponse

from . import db
from .comparison import compare
from .config import ConfigurationError, reader_dsn_from_env
from .models import Comparison, ErrorResponse, EventList, Health, Report, RunList, Verdict

UNAVAILABLE = {503: {"model": ErrorResponse, "description": "Read-only PostgreSQL storage is unavailable."}}
RUN_ERRORS = {**UNAVAILABLE, 404: {"model": ErrorResponse, "description": "A finalized run was not found."}}

app = FastAPI(
    title="CascadeGuard Read API",
    version="1.0.0",
    description=(
        "Read finalized crash-consistency experiments. A queue_backend of local means the "
        "queue delivery was simulated locally. A queue_backend of aws selects the real SQS adapter. "
        "Inspect the run's evidence to determine which operations completed."
    ),
)


def api_reader() -> str:
    return reader_dsn_from_env()


Reader = Annotated[str, Depends(api_reader)]


@app.exception_handler(ConfigurationError)
@app.exception_handler(psycopg.Error)
@app.exception_handler(PermissionError)
async def storage_unavailable(_request: Request, _error: Exception) -> JSONResponse:
    return JSONResponse(status_code=503, content={"detail": "Read-only report storage is unavailable."})


def report_or_404(reader: str, run_id: UUID) -> Report:
    report = db.get_report(reader, run_id)
    if report is None:
        raise HTTPException(status_code=404, detail="Finalized run not found.")
    return report


@app.get("/health", response_model=Health, responses=UNAVAILABLE, operation_id="getHealth")
def health(reader: Reader) -> Health:
    db.check_reader(reader)
    return Health()


@app.get("/api/runs", response_model=RunList, responses=UNAVAILABLE, operation_id="listRuns")
def list_runs(reader: Reader, limit: Annotated[int, Query(ge=1, le=100)] = 25) -> RunList:
    return RunList(runs=db.recent_reports(reader, limit))


@app.get("/api/runs/{run_id}", response_model=Report, responses=RUN_ERRORS, operation_id="getRun")
def run_detail(run_id: UUID, reader: Reader) -> Report:
    return report_or_404(reader, run_id)


@app.get("/api/runs/{run_id}/events", response_model=EventList, responses=RUN_ERRORS, operation_id="getRunEvents")
def run_events(run_id: UUID, reader: Reader) -> EventList:
    report = report_or_404(reader, run_id)
    return EventList(run_id=run_id, events=report.events)


@app.get("/api/runs/{run_id}/verdict", response_model=Verdict, responses=RUN_ERRORS, operation_id="getRunVerdict")
def run_verdict(run_id: UUID, reader: Reader) -> Verdict:
    return report_or_404(reader, run_id).verdict


@app.get("/api/comparisons", response_model=Comparison, responses=RUN_ERRORS, operation_id="compareRuns")
def comparison(left_run_id: UUID, right_run_id: UUID, reader: Reader) -> Comparison:
    return compare(report_or_404(reader, left_run_id), report_or_404(reader, right_run_id))

# CascadeGuard

CascadeGuard tests what a queue worker does when it commits to PostgreSQL and dies before acknowledging the message. Its fixture is a fictional INR refund ledger. The supervisor sends one ₹500 operation, parks the worker immediately after commit, terminates it, then starts a replacement. A read-only verifier checks what actually landed in the ledger.

The default transport models queue visibility and redelivery in PostgreSQL. It runs without an AWS account. The boto3 adapter targets a dedicated Amazon SQS Standard queue. The bundled runs use the local transport, and the AWS adapter's API calls are covered by SDK stubs.

## Run it

Use Docker Desktop with the WSL 2 backend on Windows and run these in a WSL shell from the project directory. The app and database run in Linux containers. Default database credentials are for this local fixture.

```sh
mkdir -p reports
docker compose up -d --build --wait db
docker compose build app
docker compose run --rm app cascadeguard doctor

docker compose run --rm app cascadeguard run unsafe
docker compose run --rm app cascadeguard run protected
docker compose run --rm app cascadeguard run no-checkpoint --checkpoint-timeout 3
docker compose run --rm app cascadeguard run drop
```

| Scenario | Expected result | What the verifier found |
| --- | --- | --- |
| `unsafe` | `FAIL` · exit 1 | Two ₹500 rows for one operation |
| `protected` | `PASS` · exit 0 | One ₹500 row after the second delivery |
| `no-checkpoint` | `INCONCLUSIVE` · exit 2 | One row can exist even when the supervisor has no checkpoint proof |
| `drop` | `FAIL` · exit 1 | A successful acknowledgment with zero ledger rows |

Each run prints its UUID and writes `reports/<run_id>.json`. Use the UUIDs printed on your machine to inspect and compare results.

```sh
docker compose run --rm app cascadeguard inspect "$RUN_ID" --json
docker compose run --rm app cascadeguard compare "$UNSAFE_RUN_ID" "$PROTECTED_RUN_ID"
```

To shut down the local containers while retaining the database volume, run `docker compose --profile api down`.

## Preflight a dead-letter replay

Run these against the UUID from a completed protected run in this PostgreSQL database.

```sh
docker compose run --rm app cascadeguard replay-preflight "$PROTECTED_RUN_ID" --worker protected
docker compose run --rm app cascadeguard replay-preflight "$PROTECTED_RUN_ID" --worker unsafe
```

CascadeGuard copies the source run's one verified ledger row into a new run scope, commits the copy, then sends the historical operation through the local queue to a real worker. The read-only verifier compares the surviving effect ID and payload after acknowledgment. The protected worker leaves one row and exits 0. The unsafe worker adds another row and exits 1. A missing source snapshot or incomplete evidence exits 2. Each completed preflight writes its own `reports/replay-<id>.json` and records whether cleanup removed the disposable state. The original ledger stays intact. This preflight tests replay safety for a single historical operation and requires zero cloud resources.

## Read-only API

```sh
docker compose --profile api up -d --build --wait api
curl -fsS http://127.0.0.1:8000/health
curl -fsS 'http://127.0.0.1:8000/api/runs?limit=10'
docker compose run --rm app cascadeguard openapi --out reports/openapi.json
```

Swagger UI is at `http://127.0.0.1:8000/docs`. The six GET routes have typed responses. Unknown or unfinished run IDs return 404, invalid UUIDs or limits return 422, and unavailable reader storage returns 503. Lists return the newest finalized runs first. A comparison reports the right run's observed amount minus the left run's amount per currency. UTC timestamps, UUIDs, and integer minor units are stable transport fields. In verdicts, `null` means the ledger was unreadable and `{}` means it was readable with zero effects.

The Arena AI handoff is in [evidence/](evidence/). It includes the OpenAPI document, complete run reports, and API responses from those runs. `summary.queue_backend` identifies the transport. Event sources `postgres`, `worker`, and `supervisor` establish local facts, while `local_queue` and `aws_sqs` identify the queue evidence.

## Tests

```sh
# Requires the built app image. Runs without a database or AWS credentials.
docker compose run --rm --no-deps app pytest -q -m 'not postgres'

# Uses the Compose PostgreSQL instance and both database roles.
docker compose run --rm app pytest -q -m postgres
```

The PostgreSQL suite spawns and terminates real processes. It also checks read-only privileges, queue exclusivity, receipt rotation, conflicting payloads, replay against a committed copy, and an insert race. The race test waits until PostgreSQL reports that one transaction is blocked by the other, then lets the first commit and checks both outcomes.

## Real SQS when an AWS account is ready

1. In the AWS Console, choose a region such as Asia Pacific (Mumbai), open **Amazon SQS → Create queue**, select **Standard**, and name it `cascadeguard-demo`. Set visibility to **30 seconds** and keep server-side encryption with the SQS-managed key. Copy the queue URL. Keep this queue for CascadeGuard alone. SQS can redeliver an undeleted message after its visibility timeout.
2. Use an authorized named profile on the same machine that runs the CLI. For IAM Identity Center, use `aws configure sso --profile cascadeguard-dev`, then `aws sso login --profile cascadeguard-dev`. For a supported IAM local-development sign-in, use `aws login --profile cascadeguard-dev` and install the `aws-login` extra below. Both flows use local temporary credentials. Scope the runtime role to the queue ARN and the four actions listed below. [AWS CLI SSO setup](https://docs.aws.amazon.com/cli/latest/userguide/cli-configure-sso.html) · [AWS CLI local sign-in](https://docs.aws.amazon.com/cli/latest/userguide/cli-configure-sign-in.html)
3. Start PostgreSQL through Compose and run the AWS-mode CLI in WSL or on Linux, where the AWS SDK can use the local profile directly. Copy `.env.example` to `.env` and set the actual region, profile and URL on your machine. The database DSNs shown are for the local Compose fixture.

```sh
docker compose up -d --build --wait db
cp .env.example .env
# Edit .env locally, then load its values in this WSL/Linux shell.
set -a
. ./.env
set +a
python3.12 -m venv .venv
. .venv/bin/activate
python -m pip install -e .              # or: python -m pip install -e '.[aws-login]'
cascadeguard doctor --backend aws
cascadeguard run unsafe --backend aws
cascadeguard run protected --backend aws
cascadeguard run no-checkpoint --backend aws --checkpoint-timeout 3
```

A successful doctor run includes `aws queue ready. Visibility timeout 30s.` It makes `GetQueueAttributes`. The experiment then uses `SendMessage`, `ReceiveMessage`, and `DeleteMessage`. Scope those four actions to `arn:aws:sqs:REGION:ACCOUNT_ID:QUEUE_NAME`. Console provisioning and cleanup use a separate account identity with the corresponding permissions. If doctor fails, share the stage and sanitized error code, such as `NoCredentialsError` or `AWS AccessDenied`. The JSON files retain request IDs and queue evidence and omit profile values, queue URLs, and receipt handles. [SQS permissions reference](https://docs.aws.amazon.com/AWSSimpleQueueService/latest/SQSDeveloperGuide/sqs-api-permissions-reference.html)

After retaining the evidence, check that the CLI has stopped and delete the disposable queue from the SQS Console. A deliberately abandoned AWS message, such as a missing-checkpoint fixture, can stay on the queue until expiration or queue deletion. CascadeGuard skips foreign deliveries and leaves them for the queue's owner.

## Read the implementation

| Question | Source |
| --- | --- |
| Where are run scope and the protected uniqueness constraint enforced? | [cascadeguard/schema.sql](cascadeguard/schema.sql#L3) · [protected_effect_key](cascadeguard/schema.sql#L50) |
| Where does SQS receive or delete a message? | [SQSQueue.receive](cascadeguard/queue.py#L156) · [SQSQueue.delete](cascadeguard/queue.py#L181) |
| Where are the insert, conflict check and commit? | [apply_refund](cascadeguard/worker.py#L54) · [commit_attempt](cascadeguard/worker.py#L99) |
| Where does the checkpoint block acknowledgment? | [First-worker branch](cascadeguard/worker.py#L150) |
| Where does the supervisor terminate and confirm exit? | [first_worker](cascadeguard/supervisor.py#L51) · [force_exit](cascadeguard/supervisor.py#L41) |
| Where is the verdict independently computed? | [read_expectation](cascadeguard/db.py#L127) · [read_effects](cascadeguard/db.py#L84) · [evaluate](cascadeguard/verify.py#L17) |
| How is replay checked against committed state? | [run_preflight](cascadeguard/replay.py#L42) |

The queue lease coordinates supervisors connected to the same PostgreSQL database. Keep other workers off the dedicated SQS queue. Reports retain each tracked delivery the replacement sees during its observation window. An SQS acknowledgment can succeed even when Standard SQS later returns another copy, so the verdict applies to the recorded window. Recovery is measured on a monotonic clock from confirmed worker exit to the first matched replacement acknowledgment. The local queue models visibility and receipt rotation. Live SQS still needs account-backed verification.

## Two-minute interview walkthrough

“I built CascadeGuard to check a specific reliability problem in queue workers. There’s a gap between committing a refund in PostgreSQL and acknowledging the message to SQS. If the process dies there, the queue can deliver the same request again.

The supervisor first writes down the expected business operation, including its ID, customer, currency and 50,000-paise amount. It sends the request and starts a worker in a separate process. The worker commits, signals on a pipe, and blocks before it can acknowledge. The supervisor confirms the forced exit before starting a replacement. It connects the second attempt to the same message and operation with the receive count and its own event ordering.

The unsafe worker inserts on both attempts. The protected worker relies on a PostgreSQL unique index scoped to the run and operation ID. If two inserts race, PostgreSQL makes one wait on the other. After the winner commits, the losing transaction reads the winning row in a separate statement under Read Committed. A matching payload is a duplicate and a different payload is a recorded conflict.

The verifier uses a SELECT-only role. It counts ledger rows and checks the original fields. In my local run, the unsafe worker produced two ₹500 rows and the protected worker produced one. I also tested a worker that acknowledged a missing refund, and a run that committed but failed to signal the checkpoint. That last run is inconclusive because I can verify the ledger row but cannot verify the requested fault.”

## Résumé bullet

Built CascadeGuard, a Python fault-injection harness for SQS-style workers that kills subprocesses after PostgreSQL commit, detects duplicate and missing refunds with a read-only verifier, and validates an idempotent transaction under concurrent inserts.

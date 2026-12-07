# Recorded evidence

These results came from a fresh project copy in the Codex Cloud Linux workspace. Docker Compose ran PostgreSQL 17.12 and Python 3.12.16 on Linux x86-64, with boto3 1.44.19 and FastAPI 0.165.2. The experiments used the local PostgreSQL-backed queue, real worker processes, and read-only PostgreSQL verification. The queue did not contact AWS. The UTC timestamps, event order, attempt IDs and recovery times are from the runs.

Each run expected 50,000 INR paise.

| Scenario | Run ID | Verdict | Attempts | Committed rows | Observed INR paise | Recovery ms |
| --- | --- | --- | ---: | ---: | ---: | ---: |
| `unsafe` | `14dc9a0c-399e-4bbc-ab82-5cffbcade1a5` | FAIL | 2 | 2 | 100,000 | 4043 |
| `protected` | `4c1c6f52-e132-4a85-a38c-f8c8ac8a3f33` | PASS | 2 | 1 | 50,000 | 4020 |
| `no-checkpoint` | `5cf4d393-8d1e-467d-9cc7-019027f7af4a` | INCONCLUSIVE | 1 | 1 | 50,000 | unavailable |
| `drop` | `0d88e873-00e9-433b-9ce0-b8f774a2f850` | FAIL | 2 | 0 | 0 | 4042 |

Each `run-*.json` is a response from `GET /api/runs/{run_id}`, checked for equality against the corresponding CLI report. The other files record responses for health, the run list, the protected run's events and verdict, and the unsafe-to-protected comparison. The live OpenAPI document matched the exported `openapi.json`.

## Commands and outcomes

The clean Cloud build used the project Compose file with a temporary build override supplying the Cloud CA to pip through a BuildKit secret. The certificate was kept out of the image. The clean stack used separate loopback ports for PostgreSQL and the API.

| Command or check | Observed outcome |
| --- | --- |
| `docker compose up -d --build --wait db` and `docker compose build app` | Database healthy and app image built |
| `docker compose run --rm app cascadeguard doctor` | Writer and SELECT-only reader connected, local visibility 4 seconds |
| `docker compose run --rm --no-deps app pytest -q -m 'not postgres'` | 15 passed, including the stubbed boto3 adapter |
| `docker compose run --rm app pytest -q -m postgres` | 10 passed, including the concurrent insert observed waiting in PostgreSQL |
| `docker compose run --rm app cascadeguard run unsafe` | Exit 1 |
| `docker compose run --rm app cascadeguard run protected` | Exit 0 |
| `docker compose run --rm app cascadeguard run no-checkpoint --checkpoint-timeout 3` | Exit 2 |
| `docker compose run --rm app cascadeguard run drop` | Exit 1 |
| Six read-only API routes and OpenAPI export | Responses checked against the saved CLI evidence, schema export matched |

The managed Docker workspace initially denied the PostgreSQL server access to init files mounted from the host. Copying those files into the database image with explicit read permissions fixed startup. The clean Compose test also caught an empty AWS profile reaching boto3. Compose now leaves an unset profile unset, and the offline adapter test isolates its AWS configuration. Live SQS verification is pending access to a dedicated queue.

Container exports now use mode 0644 for sanitized JSON. I verified that the host could read the OpenAPI export from a container and that it matched the bundled schema byte for byte.

## Replay preflight verification

The final Docker Compose app build passed **26 tests**. The added test copied a committed row into a disposable scope, exercised each worker, and checked the original ledger and cleanup independently.

Both CLI runs used source run `4c1c6f52-e132-4a85-a38c-f8c8ac8a3f33`, the protected run above. They reused its original operation ID and started with one committed 50,000-paise effect.

| Recorded report | Worker | Exit | Committed rows after replay |
| --- | --- | ---: | ---: |
| [replay-protected.json](replay-protected.json) | Protected | 0 | 1 |
| [replay-unsafe.json](replay-unsafe.json) | Unsafe | 1 | 2 |

The recorded worker acknowledged each replay. A subsequent PostgreSQL read matched the source ledger against the original verified snapshot and confirmed that both temporary run scopes and their dependent rows were gone. The AWS doctor check exited 2 because no region or dedicated queue URL was configured. The SDK credential chain was empty in Codex Cloud.

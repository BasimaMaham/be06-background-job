# Background Job API (BE-06)

A Python/FastAPI service paired with Inngest that accepts slow report requests instantly (`202 Accepted`), runs the slow work in a durable background job with automatic retries, exposes a polling status endpoint, and runs a scheduled cron job every minute.

## Run Locally (2 Terminals)

**Terminal 1 — FastAPI server**
~~~~powershell
python -m venv venv
venv\Scripts\activate
pip install fastapi uvicorn inngest
uvicorn main:app --reload
~~~~

**Terminal 2 — Inngest Dev Server**
~~~~powershell
npx inngest-cli@latest dev -u http://localhost:8000/api/inngest
~~~~

Dashboard: `http://localhost:8288`

## Endpoints & Functions

| Type | Name / Route | Trigger / Method | Behavior |
| :--- | :--- | :--- | :--- |
| Endpoint | `/health` | `GET` | Returns `200 OK` with `{"status": "ok"}` |
| Endpoint | `/reports` | `POST` | Validates `topic` (`400` if missing), saves `pending`, sends `report/requested`, returns `202 Accepted` immediately |
| Endpoint | `/reports/{id}` | `GET` | Returns report status (`pending`, `done` + result, or `failed`), or `404` if unknown |
| Function | `say-hello` | Event `test/hello` | Sleeps 5s and returns `"Hello from the background!"` |
| Function | `make-report` | Event `report/requested` | Sleeps 8s (`do-the-slow-work`), then builds the report (`build-report`). `retries=2` (3 attempts total). Raises on `topic == "fail"` |
| Function | `heartbeat` | Cron `* * * * *` | Runs every minute with no request and logs counts of `pending`, `done`, and `failed` reports |

## Proof: 202 → Poll (`pending` → `done`)
~~~~powershell
# 1. Request report (responds instantly)
curl.exe -i -X POST http://localhost:8000/reports -H "Content-Type: application/json" -d '{\"topic\":\"cats\"}'
# -> HTTP/1.1 202 Accepted
# -> {"id":"<id>","status":"pending"}

# 2. Poll immediately
curl.exe -i http://localhost:8000/reports/<id>
# -> {"id":"<id>","topic":"cats","status":"pending"}

# 3. Poll ~10 seconds later
curl.exe -i http://localhost:8000/reports/<id>
# -> {"id":"<id>","topic":"cats","status":"done","result":{...}}
~~~~

## Design Notes

### Stage 3 — Validation vs. Retries
A missing `topic` is a bad client input that will never succeed no matter how many times it is attempted, so it must be rejected immediately at the door with `400 Bad Request` and no background job created. Retries are only for temporary runtime failures—like a network hiccup or a flaky downstream service—where trying again after a backoff wait might succeed.

### Stage 4 — Cron Expressions (UTC)
- **Every day at 08:00:** `0 8 * * *` runs the job at minute 0 of hour 8 every day of the month, month, and day of the week.
- **Every Sunday at 22:00:** `0 22 * * 0` runs the job at minute 0 of hour 22 on day-of-week `0` (Sunday).

## Dashboard Screenshot
![Inngest dashboard showing completed, failed, and cron runs](./dashboard-runs.png)

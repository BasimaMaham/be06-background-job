import logging
import uuid
from datetime import datetime, timedelta, timezone

import inngest
import inngest.fast_api
from fastapi import FastAPI, HTTPException, Request
from fastapi.responses import JSONResponse

logger = logging.getLogger("uvicorn")

inngest_client = inngest.Inngest(
    app_id="report-api",
    logger=logger,
    is_production=False,
)

# In-memory store (resets when the server restarts)
reports: dict[str, dict] = {}


@inngest_client.create_function(
    fn_id="say-hello",
    trigger=inngest.TriggerEvent(event="test/hello"),
)
async def say_hello(ctx: inngest.Context) -> str:
    await ctx.step.sleep("wait-5s", timedelta(seconds=5))
    return "Hello from the background!"


@inngest_client.create_function(
    fn_id="make-report",
    trigger=inngest.TriggerEvent(event="report/requested"),
    retries=2,
)
async def make_report(ctx: inngest.Context) -> dict:
    report_id = ctx.event.data["id"]
    topic = ctx.event.data["topic"]

    # Step 1: stand-in for slow work (AI call, big export, etc.)
    await ctx.step.sleep("do-the-slow-work", timedelta(seconds=8))

    # Step 2: build the result and save it
    def build_report() -> dict:
        if topic.lower() == "fail":
            reports[report_id] = {
                "id": report_id,
                "topic": topic,
                "status": "failed",
                "error": "The report oven is broken!",
            }
            raise RuntimeError("The report oven is broken!")

        result = {
            "topic": topic,
            "summary": f"Completed background report for '{topic}'.",
            "completed_at": datetime.now(timezone.utc).isoformat(),
        }
        reports[report_id] = {
            "id": report_id,
            "topic": topic,
            "status": "done",
            "result": result,
        }
        return result

    return await ctx.step.run("build-report", build_report)


@inngest_client.create_function(
    fn_id="heartbeat",
    trigger=inngest.TriggerCron(cron="* * * * *"),
)
async def heartbeat(ctx: inngest.Context) -> dict:
    pending = sum(1 for r in reports.values() if r["status"] == "pending")
    done = sum(1 for r in reports.values() if r["status"] == "done")
    failed = sum(1 for r in reports.values() if r["status"] == "failed")
    summary = f"Heartbeat: pending={pending}, done={done}, failed={failed}"
    logger.info(summary)
    return {"summary": summary, "pending": pending, "done": done, "failed": failed}


app = FastAPI(title="Background Job API (BE-06)")


@app.get("/health")
def health():
    return {"status": "ok"}


@app.post("/reports", status_code=202)
async def create_report(request: Request):
    try:
        body = await request.json()
    except Exception:
        body = {}

    topic = body.get("topic") if isinstance(body, dict) else None
    if not topic or not isinstance(topic, str) or not topic.strip():
        return JSONResponse(
            status_code=400,
            content={"detail": "Field 'topic' is required"},
        )

    topic = topic.strip()
    report_id = uuid.uuid4().hex[:12]
    reports[report_id] = {
        "id": report_id,
        "topic": topic,
        "status": "pending",
    }

    await inngest_client.send(
        inngest.Event(
            name="report/requested",
            data={"id": report_id, "topic": topic},
        )
    )

    return {"id": report_id, "status": "pending"}


@app.get("/reports/{report_id}")
def get_report(report_id: str):
    report = reports.get(report_id)
    if not report:
        raise HTTPException(status_code=404, detail="Report not found")
    return report


inngest.fast_api.serve(app, inngest_client, [say_hello, make_report, heartbeat])

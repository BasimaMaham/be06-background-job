import logging
from datetime import timedelta

import inngest
import inngest.fast_api
from fastapi import FastAPI

inngest_client = inngest.Inngest(
    app_id="report-api",
    logger=logging.getLogger("uvicorn"),
    is_production=False,
)


@inngest_client.create_function(
    fn_id="say-hello",
    trigger=inngest.TriggerEvent(event="test/hello"),
)
async def say_hello(ctx: inngest.Context) -> str:
    await ctx.step.sleep("wait-5s", timedelta(seconds=5))
    return "Hello from the background!"


app = FastAPI(title="Background Job API (BE-06)")


@app.get("/health")
def health():
    return {"status": "ok"}


inngest.fast_api.serve(app, inngest_client, [say_hello])

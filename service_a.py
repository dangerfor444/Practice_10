import json
from contextlib import asynccontextmanager
from typing import Annotated
from uuid import UUID, uuid4

from aio_pika.exceptions import AMQPError
from fastapi import FastAPI, HTTPException
from pydantic import BaseModel, StringConstraints

from broker import connect, publish


class JobRequest(BaseModel):
    text: Annotated[str, StringConstraints(strip_whitespace=True, min_length=1, max_length=10000)]


@asynccontextmanager
async def lifespan(app):
    jobs = {}
    app.state.jobs = jobs
    async with await connect() as connection:
        channel = await connection.channel(publisher_confirms=True, on_return_raises=True)
        app.state.channel = channel
        await channel.declare_queue("tasks", durable=True)
        results = await channel.declare_queue("results", durable=True)

        async def on_result(message):
            async with message.process(requeue=True):
                event = json.loads(message.body)
                job_id = event["id"]
                # The first completion wins, even if another copy arrives after a restart of B.
                if jobs.get(job_id, {}).get("status") != "DONE":
                    jobs[job_id] = {
                        "id": job_id, "status": "DONE",
                        "result": event["result"], "completedAt": event["completedAt"],
                    }

        await results.consume(on_result)
        yield


app = FastAPI(title="Подсчёт слов", lifespan=lifespan)


@app.post("/jobs", status_code=202)
async def create_job(request: JobRequest):
    job_id = str(uuid4())
    accepted = {"id": job_id, "status": "ACCEPTED"}
    try:
        await publish(app.state.channel, "tasks", {"id": job_id, "text": request.text}, "CountWords")
    except (AMQPError, OSError, TimeoutError) as exc:
        raise HTTPException(503, "Брокер не подтвердил приём задачи") from exc
    app.state.jobs.setdefault(job_id, accepted)
    return accepted


@app.get("/jobs/{job_id}")
async def get_job(job_id: UUID):
    job = app.state.jobs.get(str(job_id))
    if job is None:
        raise HTTPException(404, "Задача не найдена")
    return job

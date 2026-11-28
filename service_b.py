import asyncio
import json
import logging
from datetime import datetime, timezone

from broker import connect, publish


async def main():
    completed = {}
    async with await connect() as connection:
        channel = await connection.channel(publisher_confirms=True, on_return_raises=True)
        await channel.set_qos(prefetch_count=1)
        tasks = await channel.declare_queue("tasks", durable=True)
        await channel.declare_queue("results", durable=True)

        async def on_task(message):
            async with message.process(requeue=True):
                task = json.loads(message.body)
                job_id = task["id"]
                if job_id not in completed:
                    logging.info("Начата задача %s", job_id)
                    await asyncio.sleep(2.5)
                    completed[job_id] = {
                        "id": job_id,
                        "result": {"wordCount": len(task["text"].split())},
                        "completedAt": datetime.now(timezone.utc).isoformat(),
                    }
                await publish(channel, "results", completed[job_id], "JobCompleted")
                logging.info("Опубликован JobCompleted для %s", job_id)
                # Exiting process() acknowledges the task after publisher confirmation.

        await tasks.consume(on_task)
        await asyncio.Future()


if __name__ == "__main__":
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(message)s")
    asyncio.run(main())

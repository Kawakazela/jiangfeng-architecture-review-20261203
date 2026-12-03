"""Coordinate the normal Q7 schedule and one startup catch-up."""

import asyncio
import json
from datetime import date, datetime, time, timedelta

from apscheduler.events import EVENT_JOB_MISSED
from astrbot.api import logger

from .q7_learning import JOB_NAME, JOB_OWNER, ZONE


RUN_TIME = time(3, 40)


def latest_due_day(now):
    local = now.astimezone(ZONE)
    return local.date() if local.time() >= RUN_TIME else local.date() - timedelta(days=1)


class Q7Schedule:
    def __init__(self, cron, learning):
        self.cron = cron
        self.learning = learning
        self.receipt = learning.data_dir / "q7-last-run.json"
        self.job_id = None
        self.recovery = None
        self.lock = asyncio.Lock()

    async def start(self, enabled):
        for job in await self.cron.list_jobs("basic"):
            if job.name == JOB_NAME and (job.payload or {}).get("owner") == JOB_OWNER:
                await self.cron.delete_job(job.job_id)
        if enabled:
            schedule = await self.cron.add_basic_job(
                name=JOB_NAME, cron_expression=f"{RUN_TIME.minute} {RUN_TIME.hour} * * *",
                timezone=ZONE.key, handler=self.run_due, payload={"owner": JOB_OWNER},
                persistent=False, description="后台公开资料学习，正文与视频核验后写入茳风正式知识库。",
            )
            self.job_id = schedule.job_id
            self.cron.scheduler.add_listener(self.missed, EVENT_JOB_MISSED)
            logger.info("[Q7] registered job=%s timezone=%s schedule=%s daily",
                        self.job_id, ZONE.key, RUN_TIME.strftime("%H:%M"))

    def completed_day(self):
        try:
            content = json.loads(self.receipt.read_text(encoding="utf-8"))
        except FileNotFoundError:
            return None
        if content.get("scheduled_for"):
            return date.fromisoformat(content["scheduled_for"])
        return datetime.fromisoformat(content["completed_at"]).astimezone(ZONE).date()

    def is_due(self, day):
        completed = self.completed_day()
        return completed is None or completed < day

    async def run_due(self, owner):
        if owner != JOB_OWNER:
            raise ValueError("Unexpected Q7 scheduler payload")
        day = latest_due_day(datetime.now(ZONE))
        async with self.lock:
            if self.is_due(day):
                await self.learning.run(owner, scheduled_for=day.isoformat())
            else:
                logger.info("[Q7] already completed scheduled_day=%s", day)

    def queue_catchup(self):
        if self.job_id is not None and (self.recovery is None or self.recovery.done()):
            self.recovery = asyncio.create_task(self.catch_up(self.job_id), name="jiangfeng-q7-catchup")

    def missed(self, event):
        if event.job_id == self.job_id:
            self.queue_catchup()

    async def catch_up(self, job_id):
        if self.job_id != job_id:
            return
        try:
            day = latest_due_day(datetime.now(ZONE))
            if self.is_due(day):
                logger.info("[Q7] catch-up queued scheduled_day=%s job=%s", day, job_id)
                await self.cron.run_job_now(job_id)
        except (ValueError, KeyError, OSError):
            logger.exception("[Q7] cannot check catch-up receipt job=%s", job_id)

    async def stop(self):
        job_id, self.job_id = self.job_id, None
        try:
            if job_id is not None:
                self.cron.scheduler.remove_listener(self.missed)
                await self.cron.delete_job(job_id)
        finally:
            if self.recovery is not None:
                if not self.recovery.done():
                    self.recovery.cancel()
                await asyncio.gather(self.recovery, return_exceptions=True)
                self.recovery = None

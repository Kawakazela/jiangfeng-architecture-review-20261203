"""Isolated Q7 schedule regression. No network or live-job mutations."""

import asyncio
import json
from datetime import date, datetime, timezone
from pathlib import Path
from tempfile import TemporaryDirectory
from types import SimpleNamespace
from unittest.mock import AsyncMock, patch

from astrbot_plugin_powercontext_kb import q7_schedule
from astrbot_plugin_powercontext_kb.q7_learning import JOB_OWNER, LearningJob


class Clock(datetime):
    current = datetime(2026, 11, 30, 12, 0, tzinfo=timezone.utc)

    @classmethod
    def now(cls, tz=None):
        return cls.current.astimezone(tz)


class Cron:
    def __init__(self):
        self.jobs = {}
        self.run_count = 0
        self.serial = 0
        self.scheduler = self
        self.listeners = set()

    def add_listener(self, listener, mask):
        assert mask == q7_schedule.EVENT_JOB_MISSED
        self.listeners.add(listener)

    def remove_listener(self, listener):
        self.listeners.remove(listener)

    async def list_jobs(self, job_type):
        assert job_type == "basic"
        return list(self.jobs.values())

    async def add_basic_job(self, **job):
        assert job["cron_expression"] == "40 3 * * *"
        assert job["timezone"] == "Asia/Shanghai"
        self.serial += 1
        row = SimpleNamespace(job_id=str(self.serial), **job)
        self.jobs[row.job_id] = row
        return row

    async def delete_job(self, job_id):
        self.jobs.pop(job_id)

    async def run_job_now(self, job_id):
        self.run_count += 1
        row = self.jobs[job_id]
        await row.handler(**row.payload)


async def verify_latest_and_reload(folder):
    cron = Cron()
    receipt = folder / "q7-last-run.json"
    receipt.write_text(json.dumps({"completed_at": "2026-11-29T03:41:25+08:00"}), encoding="utf-8")
    completed = []
    started, release = asyncio.Event(), asyncio.Event()

    async def learn(owner, *, scheduled_for):
        assert owner == JOB_OWNER
        started.set()
        await release.wait()
        completed.append(scheduled_for)
        receipt.write_text(json.dumps({"scheduled_for": scheduled_for,
                                      "completed_at": Clock.now(timezone.utc).isoformat()}), encoding="utf-8")

    schedule = q7_schedule.Q7Schedule(cron, SimpleNamespace(data_dir=folder, run=learn))
    await schedule.start(True)
    schedule.queue_catchup()
    await started.wait()
    scheduled = asyncio.create_task(schedule.run_due(JOB_OWNER))
    assert not schedule.recovery.done() and not scheduled.done()
    release.set()
    await asyncio.gather(schedule.recovery, scheduled)
    assert completed == ["2026-11-30"] and cron.run_count == 1
    await schedule.stop()

    reload = q7_schedule.Q7Schedule(cron, SimpleNamespace(data_dir=folder, run=learn))
    await reload.start(True)
    reload.queue_catchup()
    await reload.recovery
    assert completed == ["2026-11-30"] and cron.run_count == 1
    await reload.stop()

    # Preserve the existing same-day receipt format when upgrading.
    receipt.write_text(json.dumps({"completed_at": "2026-11-30T10:00:00+08:00"}), encoding="utf-8")
    legacy = q7_schedule.Q7Schedule(cron, SimpleNamespace(data_dir=folder, run=learn))
    await legacy.start(True)
    legacy.queue_catchup()
    await legacy.recovery
    assert cron.run_count == 1
    await legacy.stop()

    recovery_only = q7_schedule.Q7Schedule(cron, SimpleNamespace(data_dir=folder, run=learn))
    await recovery_only.start(True)
    recovery_only.queue_catchup()
    await recovery_only.stop()
    assert cron.run_count == 1 and not cron.jobs and not cron.listeners

    # A missed independent scheduled event after suspend also queues the latest due day.
    resumed = q7_schedule.Q7Schedule(cron, SimpleNamespace(data_dir=folder, run=learn))
    await resumed.start(True)
    with patch.object(Clock, "current", datetime(2026, 12, 1, 4, 0, tzinfo=timezone.utc)):
        for listener in cron.listeners:
            listener(SimpleNamespace(job_id="unrelated"))
            assert resumed.recovery is None
            listener(SimpleNamespace(job_id=resumed.job_id))
        await resumed.recovery
    assert completed == ["2026-11-30", "2026-12-01"] and cron.run_count == 2
    await resumed.stop()


async def verify_publication_drains(folder):
    context = SimpleNamespace(
        get_provider_by_id=lambda _: object(),
        get_config=lambda: {"provider_settings": {"websearch_deepseek_key": "fixture"}},
        persona_manager=SimpleNamespace(get_persona=AsyncMock(return_value=SimpleNamespace(system_prompt=""))),
    )
    job = LearningJob(context, SimpleNamespace(documents=AsyncMock(return_value=[])), folder)
    job.commons = AsyncMock(return_value=[])
    job.model = AsyncMock(return_value={"topic": "fixtures", "question": "fixture?", "video_query": "fixture"})
    job.sources = AsyncMock(return_value=([], []))
    job.read_article = AsyncMock(return_value=None)
    job.read_video = AsyncMock(return_value=None)
    publishing, allow_publication = asyncio.Event(), asyncio.Event()

    async def publish(*args):
        publishing.set()
        await allow_publication.wait()
        return {"document_id": "fixture", "published_revision": 1}

    job.publish = publish
    execution = asyncio.create_task(job.run(JOB_OWNER, scheduled_for="2026-11-29"))
    await publishing.wait()
    execution.cancel()
    await asyncio.sleep(0)
    assert not execution.done(), "cancellation must wait for the pending write and receipt"
    allow_publication.set()
    assert isinstance((await asyncio.gather(execution, return_exceptions=True))[0], asyncio.CancelledError)
    receipt = json.loads((folder / "q7-last-run.json").read_text(encoding="utf-8"))
    assert receipt["scheduled_for"] == "2026-11-29" and receipt["document_id"] == "fixture"


async def main():
    before = datetime(2026, 11, 29, 19, 39, tzinfo=timezone.utc)
    at = datetime(2026, 11, 29, 19, 40, tzinfo=timezone.utc)
    assert q7_schedule.latest_due_day(before) == date(2026, 11, 29)
    assert q7_schedule.latest_due_day(at) == date(2026, 11, 30)
    with TemporaryDirectory() as tmp, patch.object(q7_schedule, "datetime", Clock):
        await verify_latest_and_reload(Path(tmp))
        await verify_publication_drains(Path(tmp))
    print("PASS Q7 timezone, one missed run, competing trigger, reload, legacy receipt, wake and publication drain")


if __name__ == "__main__":
    asyncio.run(main())

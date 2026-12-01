"""APScheduler Micro-Batch Orchestration Scheduler."""

from __future__ import annotations

import logging
from datetime import datetime

from apscheduler.schedulers.asyncio import AsyncIOScheduler
from apscheduler.triggers.interval import IntervalTrigger

from app.orchestrator.pipeline_runner import PipelineOrchestrator

logger = logging.getLogger(__name__)


class EtlSchedulerManager:
    """Controls periodic micro-batch execution via APScheduler."""

    JOB_ID = "umkm_micro_batch_job"

    def __init__(
        self,
        orchestrator: PipelineOrchestrator,
        enabled: bool = True,
        interval_seconds: int = 15,
        batch_size: int = 6,
    ) -> None:
        self.orchestrator = orchestrator
        self.enabled = enabled
        self.interval_seconds = interval_seconds
        self.batch_size = batch_size
        self._scheduler = AsyncIOScheduler()

    def start(self) -> None:
        if not self._scheduler.running:
            self._scheduler.start()
        if self.enabled:
            self._ensure_job()

    def shutdown(self) -> None:
        if self._scheduler.running:
            self._scheduler.shutdown(wait=False)

    def _ensure_job(self) -> None:
        if self._scheduler.get_job(self.JOB_ID):
            self._scheduler.reschedule_job(
                self.JOB_ID, trigger=IntervalTrigger(seconds=self.interval_seconds)
            )
        else:
            self._scheduler.add_job(
                self._run_scheduled_batch,
                trigger=IntervalTrigger(seconds=self.interval_seconds),
                id=self.JOB_ID,
                replace_existing=True,
                max_instances=1,
            )

    async def _run_scheduled_batch(self) -> None:
        if not self.enabled:
            return
        try:
            await self.orchestrator.execute_micro_batch(batch_size=self.batch_size)
        except Exception as exc:
            logger.exception("Scheduled micro-batch failed: %s", exc)

    def toggle(self, enabled: bool, interval_seconds: int | None = None) -> None:
        self.enabled = enabled
        if interval_seconds is not None:
            self.interval_seconds = interval_seconds
        if self.enabled:
            self._ensure_job()
        else:
            job = self._scheduler.get_job(self.JOB_ID)
            if job:
                job.remove()

    @property
    def next_run_at(self) -> datetime | None:
        job = self._scheduler.get_job(self.JOB_ID)
        return job.next_run_time if job else None

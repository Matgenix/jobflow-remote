from __future__ import annotations

from typing import TYPE_CHECKING

from qtoolkit.core.exceptions import UnsupportedResourcesError
from qtoolkit.io import BaseSchedulerIO

from jobflow_remote.remote.queue import BaseQueueManager, QueueManager

if TYPE_CHECKING:
    from pathlib import Path

    from qtoolkit.api.base import BaseAPISchedulerIO
    from qtoolkit.core.data_objects import (
        BaseQResources,
        CancelResult,
        QJob,
        SubmissionResult,
    )

    from jobflow_remote.remote.transfer import BaseTransfer


class APIQueueManager(BaseQueueManager):
    """Queue manager for the schedulers with an API, built on a qtoolkit BaseAPISchedulerIO."""

    def __init__(self, scheduler_io: BaseAPISchedulerIO) -> None:
        self.scheduler_io = scheduler_io

    def build_command_lines(
        self,
        commands: str | list[str],
        pre_run: str | list[str] | None = None,
        post_run: str | list[str] | None = None,
        export: dict | None = None,
        modules: list[str] | None = None,
    ) -> list[str]:
        """Return the shell lines that run the job."""
        lines: list[str] = []
        if pre_str := self.get_pre_run(pre_run):
            lines.append(pre_str)
        if export_str := self.get_export(export):
            lines.append(export_str)
        if modules_str := self.get_modules(modules):
            lines.append(modules_str)
        lines.append(self.get_run_commands(commands))
        if post_str := self.get_post_run(post_run):
            # Exit with the status of the job, not of post_run.
            lines.append("_jf_rc=$?")
            lines.append(post_str)
            lines.append("exit $_jf_rc")
        return lines

    def set_job_options(
        self,
        resources: dict | BaseQResources,
        name: str,
        out_fpath: str | Path,
        err_fpath: str | Path,
    ) -> BaseQResources:
        """Return ``resources`` as a resources object with the name of the job.

        A dict holds the options of the scheduler, as in QueueManager. It goes into
        ``scheduler_kwargs``, so that the job name can be set without knowing its
        option in each scheduler. ``out_fpath`` and ``err_fpath`` are not used.
        """
        resources_cls = self.scheduler_io.supported_resources_cls
        if isinstance(resources, dict):
            resources = resources_cls[0](scheduler_kwargs=resources)
        elif not isinstance(resources, resources_cls):
            names = " or ".join(cls.__name__ for cls in resources_cls)
            raise UnsupportedResourcesError(
                f"{type(self.scheduler_io).__name__} does not support "
                f"{type(resources).__name__} resources. Use {names} or a dict of "
                "scheduler options."
            )
        if not resources.job_name:
            resources.job_name = name
        return resources

    def submit(
        self,
        commands: str | list[str],
        options: dict | BaseQResources | None = None,
        work_dir: str | Path | None = None,
        pre_run: str | list[str] | None = None,
        post_run: str | list[str] | None = None,
        export: dict | None = None,
        modules: list[str] | None = None,
    ) -> SubmissionResult:
        """Submit a job. ``work_dir`` is not used, since the scheduler does not take it."""
        cmd_lines = self.build_command_lines(
            commands=commands,
            pre_run=pre_run,
            post_run=post_run,
            export=export,
            modules=modules,
        )
        return self.scheduler_io.submit(commands=cmd_lines, options=options)

    def cancel(
        self,
        job: QJob | int | str,
        reason: str | None = None,
    ) -> CancelResult:
        """Cancel a job."""
        return self.scheduler_io.cancel(job=job, reason=reason)

    def get_jobs_list(
        self,
        jobs: list[QJob | int | str] | None = None,
        user: str | None = None,
    ) -> list[QJob]:
        """Return the jobs from the scheduler."""
        return self.scheduler_io.get_jobs_list(jobs=jobs, user=user)


def build_queue_manager(
    scheduler_io: BaseSchedulerIO | BaseAPISchedulerIO, host: BaseTransfer
) -> QueueManager | APIQueueManager:
    """Return the queue manager for ``scheduler_io``. ``host`` is not used if it has an API."""
    if isinstance(scheduler_io, BaseSchedulerIO):
        return QueueManager(scheduler_io, host)
    return APIQueueManager(scheduler_io)

from __future__ import annotations

from typing import TYPE_CHECKING

from qtoolkit.io import BaseSchedulerIO

from jobflow_remote.remote.api_queue import APIQueueManager
from jobflow_remote.remote.queue import QueueManager

if TYPE_CHECKING:
    from qtoolkit.api.base import BaseAPISchedulerIO

    from jobflow_remote.remote.host import BaseHost


def build_queue_manager(
    scheduler_io: BaseSchedulerIO | BaseAPISchedulerIO, host: BaseHost | None
) -> QueueManager | APIQueueManager:
    """Return the queue manager for ``scheduler_io``. ``host`` is not used if it has an API."""
    if isinstance(scheduler_io, BaseSchedulerIO):
        return QueueManager(scheduler_io, host)
    return APIQueueManager(scheduler_io)

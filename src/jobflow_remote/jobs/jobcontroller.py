from __future__ import annotations

import contextlib
import importlib.metadata
import logging
import shutil
import traceback
import warnings
from collections import defaultdict
from collections.abc import MutableMapping
from contextlib import ExitStack
from contextvars import ContextVar
from datetime import datetime, timedelta, timezone
from functools import cached_property
from itertools import pairwise
from pathlib import Path
from typing import TYPE_CHECKING, Any, cast

import jobflow
import pymongo
from dateutil.tz import gettz
from jobflow import JobStore, OnMissing
from monty.dev import deprecated
from monty.json import MontyDecoder
from monty.serialization import loadfn
from packaging.version import Version
from packaging.version import parse as parse_version
from qtoolkit.core.data_objects import CancelStatus
from qtoolkit.core.exceptions import UnsupportedResourcesError

import jobflow_remote
from jobflow_remote.config.base import ConfigError, ExecutionConfig, HostWorker, Project
from jobflow_remote.config.manager import ConfigManager
from jobflow_remote.jobs.batch import RemoteBatchManager
from jobflow_remote.jobs.data import (
    OUT_FILENAME,
    BatchDoc,
    DbCollection,
    DynamicResponseType,
    FlowDoc,
    FlowInfo,
    JobDoc,
    JobInfo,
    RemoteError,
    ResourcesType,
    get_initial_batch_doc_dict,
    get_initial_flow_doc_dict,
    get_initial_job_doc_dict,
    get_reset_job_base_dict,
    projection_flow_info_jobs,
    projection_job_info,
)
from jobflow_remote.jobs.state import (
    BATCH_STATES,
    CANCELLABLE_STATES,
    DELETABLE_STATES,
    PAUSABLE_STATES,
    RERUNNABLE_STATES,
    RERUNNABLE_STATES_FORCE,
    RESETTABLE_STATES,
    RESUMABLE_FLOW_STATES,
    RESUMABLE_STATES,
    RETRYABLE_STATES,
    STOPPABLE_STATES,
    BatchState,
    FlowState,
    JobState,
)
from jobflow_remote.remote import build_queue_manager
from jobflow_remote.remote.data import (
    get_local_data_path,
    get_remote_store,
    get_remote_store_filenames,
    update_store,
)
from jobflow_remote.utils.data import (
    check_valid_uuid,
    deep_merge_dict,
    get_trend_bounds,
)
from jobflow_remote.utils.db import (
    FlowLockedError,
    FlowNotFoundError,
    JobLockedError,
    JobNotFoundError,
    LockedDocumentError,
    MissingDocumentError,
    MongoLock,
    fnmatch_to_mongo_query,
    mongodump_from_store,
    mongorestore_to_store,
    pymongo_dump,
    pymongo_restore,
)
from jobflow_remote.utils.remote import (
    SharedHosts,
    UnsafeDeletionError,
    safe_remove_job_files,
)

if TYPE_CHECKING:
    from collections.abc import Callable, Generator, Sequence
    from enum import Enum

    from maggma.stores import MongoStore
    from monty.json import MSONable
    from pymongo.collection import Collection

    obj_type = str | Enum | type[MSONable] | list[Enum | str | type[MSONable]]
    load_type = bool | dict[str, bool | obj_type]


logger = logging.getLogger(__name__)


_MAX_ARCHIVED_RUNNER_PINGS = 50


# Operators whose field references cannot be determined statically.
_OPAQUE_OPERATORS = frozenset(
    {"$where", "$function", "$getField", "$setField", "$unsetField"}
)
# Aggregation variables referring to the whole document.
_ROOT_VARIABLES = ("$$ROOT", "$$CURRENT")


def _references_field(obj: Any, field: str) -> bool:
    """
    Check if a MongoDB filter or pipeline stage may refer to a field.

    Looks for keys equal to the field or starting with "field.", and for string
    values referring to it as "$field" or "$field." (e.g. in $expr), also
    through the "$$ROOT" and "$$CURRENT" variables.

    The check is conservative: if the object contains references that cannot
    be resolved statically (operators like $where or $getField, or the whole
    document as "$$ROOT"), the field is considered referenced.

    Parameters
    ----------
    obj
        The filter, stage or list of stages to inspect.
    field
        The name of the top level field.

    Returns
    -------
    bool
        True if the field may be referenced anywhere in the object.
    """

    def matches(s: str) -> bool:
        return s == field or s.startswith(f"{field}.")

    if isinstance(obj, dict):
        return any(
            (isinstance(k, str) and (k in _OPAQUE_OPERATORS or matches(k)))
            or _references_field(v, field)
            for k, v in obj.items()
        )
    if isinstance(obj, list | tuple):
        return any(_references_field(v, field) for v in obj)
    if isinstance(obj, str):
        for var in _ROOT_VARIABLES:
            if obj == var:
                # the whole document is used
                return True
            if obj.startswith(f"{var}."):
                return matches(obj[len(var) + 1 :])
        return obj.startswith("$") and matches(obj[1:])
    return False


def _merge_custom_query(query: dict, custom_query: dict | None) -> dict:
    """
    Add a custom query to the query built from the standard filters.

    Parameters
    ----------
    query
        The query built from the standard filters.
    custom_query
        A generic query. Its keys must not overlap with those of query.

    Returns
    -------
    dict
        The merged query.

    Raises
    ------
    ValueError
        If the keys of the two queries overlap.
    """
    custom_query = custom_query or {}
    if not set(query).isdisjoint(custom_query):
        raise ValueError(
            "Custom_query must not overlap with other query options. "
            f"Duplicates: {set(query) & set(custom_query)}"
        )

    return query | custom_query


def _get_interval_index_expression(
    bounds: Sequence[datetime], start: int, end: int
) -> dict | int:
    """
    Get an aggregation expression giving the interval that contains updated_on.

    The document must be known to be between bounds[start] (included) and
    bounds[end] (excluded). The expression bisects the bounds with nested $cond,
    so that each document is compared with about log2(end - start) of them.

    Parameters
    ----------
    bounds
        Strictly increasing times: interval i goes from bounds[i] (included)
        to bounds[i + 1] (excluded).
    start
        The index of the first interval to consider.
    end
        The index of the last interval to consider, plus one.

    Returns
    -------
    dict | int
        The expression, evaluating to the index of the interval. Just the
        index if a single interval is considered.
    """
    if end - start == 1:
        return start
    middle = (start + end) // 2
    return {
        "$cond": [
            {"$lt": ["$updated_on", bounds[middle]]},
            _get_interval_index_expression(bounds, start, middle),
            _get_interval_index_expression(bounds, middle, end),
        ]
    }


# The list collecting the failed cancellations of the processes in the queue,
# when a collect_cancel_errors block is active in the current thread or task.
_cancel_errors: ContextVar[list[tuple[str, Exception]] | None] = ContextVar(
    "_cancel_errors", default=None
)


@contextlib.contextmanager
def collect_cancel_errors() -> Generator[list[tuple[str, Exception]], None, None]:
    """
    Collect the failed cancellations of the processes in the queue.

    The actions that stop, rerun or delete SUBMITTED and RUNNING Jobs try to
    cancel their process in the queue of the worker. A failure to cancel only
    logs a warning, and the action is performed anyway. Inside this context
    manager each failure is also appended to the returned list, as a tuple
    with the db_id of the Job and the exception raised, so that the caller
    can report which processes may still be running.

    The list is specific to the current thread (and asyncio task), so that
    concurrent callers each get only their own failures. In nested blocks
    the failures are collected only by the innermost one.

    Returns
    -------
    list
        The list of (db_id, exception) of the failed cancellations, filled
        while the block runs.

    Examples
    --------
    >>> with collect_cancel_errors() as cancel_errors:
    ...     job_controller.stop_jobs(flow_ids=flow_uuid)
    >>> for db_id, exc in cancel_errors:
    ...     print(f"The process of Job {db_id} could not be cancelled: {exc}")
    """
    errors: list[tuple[str, Exception]] = []
    token = _cancel_errors.set(errors)
    try:
        yield errors
    finally:
        _cancel_errors.reset(token)


# The list collecting the Jobs whose files could not be deleted, when a
# collect_delete_files_errors block is active in the current thread or task.
_delete_files_errors: ContextVar[
    list[tuple[str | None, str, str, Exception]] | None
] = ContextVar("_delete_files_errors", default=None)


@contextlib.contextmanager
def collect_delete_files_errors() -> (
    Generator[list[tuple[str | None, str, str, Exception]], None, None]
):
    """
    Collect the Jobs whose files on the worker could not be deleted.

    The deletion of the files of the Jobs (e.g. ``delete_flow`` or
    ``delete_job`` with ``delete_files=True``, or ``safe_delete_files``) is
    performed on a best-effort basis: a failure only logs a warning, and the
    other Jobs, as well as the deletion of the documents, go on. Inside this
    context manager each failure is also appended to the returned list, as a
    tuple with the db_id of the Job, the name of the worker, the folder that
    was not deleted and the exception raised, so that the caller can report
    which files stayed. These are still available after the documents of the
    Jobs have been deleted.

    A failure is any case where the files stay: the worker cannot be reached
    (the Jobs of that worker skipped after the first failure get the same
    exception), a command fails or times out, the folder does not look like
    the one of a Job (UnsafeDeletionError), or its deletion fails. A folder
    that does not exist is not a failure.

    The list is specific to the current thread (and asyncio task), so that
    concurrent callers each get only their own failures. In nested blocks
    the failures are collected only by the innermost one.

    Returns
    -------
    list
        The list of (db_id, worker, run_dir, exception) of the Jobs whose
        files could not be deleted, filled while the block runs.

    Examples
    --------
    >>> with (
    ...     collect_cancel_errors() as cancel_errors,
    ...     collect_delete_files_errors() as files_errors,
    ... ):
    ...     job_controller.delete_flow(flow_uuid, delete_files=True)
    >>> for db_id, worker, run_dir, exc in files_errors:
    ...     print(f"The files of Job {db_id} in {run_dir} on {worker} stayed: {exc}")
    """
    errors: list[tuple[str | None, str, str, Exception]] = []
    token = _delete_files_errors.set(errors)
    try:
        yield errors
    finally:
        _delete_files_errors.reset(token)


class JobController:
    """
    Main entry point for all the interactions with the Stores.

    Maintains a connection to both the queue Store and the results JobStore.
    It is required that the queue Store is a MongoStore, as it will access
    the database, and work with different collections.

    The main functionalities are those for updating the state of the database
    and querying the Jobs and Flows status information.
    """

    def __init__(
        self,
        queue_store: MongoStore,
        jobstore: JobStore,
        flows_collection: str = "flows",
        auxiliary_collection: str = "jf_auxiliary",
        batches_collection: str = "batches",
        project: Project | None = None,
        optional_jobstores: dict[str, JobStore] | None = None,
    ) -> None:
        """
        Parameters
        ----------
        queue_store
            The Store used to save information about the status of the Jobs.
            Should be a MongoStore and other collections are used from the same
            database.
        jobstore
            The JobStore containing the output of the jobflow Flows.
        flows_collection
            The name of the collection used to store the Flows data.
            Uses the DB defined in the queue_store.
        auxiliary_collection
            The name of the collection used to store other auxiliary data.
            Uses the DB defined in the queue_store.
        batches_collection
            The name of the collection used to store the batch processes.
        project
            The project where the Stores were defined.
        optional_jobstores
            A dictionary of optional JobStores as defined in the project.
        """
        self.queue_store = queue_store
        self.jobstore = jobstore
        self.jobs_collection = self.queue_store.collection_name
        self.flows_collection = flows_collection
        self.auxiliary_collection = auxiliary_collection
        self.batches_collection = batches_collection
        self.optional_jobstores = optional_jobstores or {}
        # TODO should it connect here? Or the passed stores should be connected?
        self.queue_store.connect()
        self.jobstore.connect()
        for opt_js in self.optional_jobstores.values():
            opt_js.connect()
        self.db = self.queue_store._collection.database
        self.jobs = self.queue_store._collection
        self.flows = self.db[self.flows_collection]
        self.auxiliary = self.db[self.auxiliary_collection]
        self.batches = self.db[self.batches_collection]
        self.project = project

    @classmethod
    def from_project_name(cls, project_name: str | None = None) -> JobController:
        """
        Generate an instance of JobController from the project name.

        Parameters
        ----------
        project_name
            The name of the project. If None the default project will be used.

        Returns
        -------
        JobController
            An instance of JobController associated with the project.
        """
        config_manager: ConfigManager = ConfigManager()
        project: Project = config_manager.get_project(project_name)
        return cls.from_project(project=project)

    @classmethod
    def from_project(cls, project: Project) -> JobController:
        """
        Generate an instance of JobController from a Project object.

        Parameters
        ----------
        project
            The project used to generate the JobController. If None the default
            project will be used.

        Returns
        -------
        JobController
            An instance of JobController associated with the project.
        """
        queue_store = project.get_queue_store()
        flows_collection = project.queue.flows_collection
        auxiliary_collection = project.queue.auxiliary_collection
        batches_collection = project.queue.batches_collection
        jobstore = project.get_jobstore()
        optional_jobstores = {}
        if project.optional_jobstores:
            for js_name in project.optional_jobstores:
                optional_jobstores[js_name] = project.get_jobstore(name=js_name)
        return cls(
            queue_store=queue_store,
            jobstore=jobstore,
            flows_collection=flows_collection,
            auxiliary_collection=auxiliary_collection,
            batches_collection=batches_collection,
            project=project,
            optional_jobstores=optional_jobstores,
        )

    def close(self) -> None:
        """Close the connections to all the Stores in JobController."""
        try:
            self.queue_store.close()
        except Exception:
            logger.exception("Error while closing the connection to the queue store")

        try:
            self.jobstore.close()
        except Exception:
            logger.exception("Error while closing the connection to the job store")

        for js_name, js in self.optional_jobstores.items():
            try:
                js.close()
            except Exception:
                logger.exception(
                    f"Error while closing the connection to the optional job store {js_name}"
                )

    def _build_query_job(
        self,
        job_ids: tuple[str, int] | list[tuple[str, int]] | None,
        db_ids: str | list[str] | None,
        flow_ids: str | list[str] | None,
        states: JobState | list[JobState] | None,
        locked: bool,
        start_date: datetime | None,
        end_date: datetime | None,
        name: str | None,
        metadata: dict | None,
        workers: str | list[str] | None,
        custom_query: dict | None,
    ) -> dict:
        """
        Build a query to search for Jobs, based on standard parameters.
        The Jobs will need to satisfy all the defined conditions.

        Parameters
        ----------
        job_ids
            One or more tuples, each containing the (uuid, index) pair of the
            Jobs to retrieve.
        db_ids
            One or more db_ids of the Jobs to retrieve.
        flow_ids
            One or more Flow uuids or DB_IDs to which the Jobs to retrieve belong.
        states
            One or more states of the Jobs.
        locked
            If True only locked Jobs will be selected.
        start_date
            Filter Jobs that were updated_on after this date.
            Should be in the machine local time zone. It will be converted to UTC.
        end_date
            Filter Jobs that were updated_on before this date.
            Should be in the machine local time zone. It will be converted to UTC.
        name
            Pattern matching the name of Job. Default is an exact match, but all
            conventions from python fnmatch can be used (e.g. *test*)
        metadata
            A dictionary of the values of the metadata to match. Should be an
            exact match for all the values provided.
        workers
            One or more worker names.
        custom_query
            A generic query. Keys must not overlap with other specified query options.

        Returns
        -------
        dict
            A dictionary with the query to be applied to a collection
            containing JobDocs.
        """
        if job_ids and not any(isinstance(ji, list | tuple) for ji in job_ids):
            # without these cast mypy is confused about the type
            job_ids = cast(list[tuple[str, int]], [job_ids])
        db_ids = [db_ids] if isinstance(db_ids, str) else db_ids or []

        flow_ids = [flow_ids] if isinstance(flow_ids, str) else flow_ids or []
        flow_uuids: list[str] = []
        for fid in flow_ids:
            if check_valid_uuid(fid):
                flow_uuids.append(fid)
                continue
            # fid is the db_id of a Job: resolve it to the Flow containing that Job.
            # If no Flow is found keep the original value, so the query
            # matches nothing instead of silently dropping the filter.
            doc = self.flows.find_one(
                {"ids": {"$elemMatch": {"0": fid}}}, projection=["uuid"]
            )
            flow_uuids.append(doc["uuid"] if doc else fid)

        if isinstance(states, JobState):
            states = [states]
        if isinstance(workers, str):
            workers = [workers]

        query: dict = defaultdict(dict)

        if db_ids:
            query["db_id"] = {"$in": db_ids}
        if job_ids:
            job_ids = cast(list[tuple[str, int]], job_ids)
            or_list = []
            for job_id, job_index in job_ids:
                or_list.append({"uuid": job_id, "index": job_index})
            query["$or"] = or_list

        if flow_uuids:
            query["job.hosts"] = {"$in": flow_uuids}

        if states:
            query["state"] = {"$in": [s.value for s in states]}

        if start_date:
            start_date_str = start_date.astimezone(timezone.utc)
            query["updated_on"] = {"$gte": start_date_str}
        if end_date:
            end_date_str = end_date.astimezone(timezone.utc)
            query["updated_on"]["$lte"] = end_date_str

        if locked:
            query["lock_id"] = {"$ne": None}

        if name:
            query["job.name"] = fnmatch_to_mongo_query(name)

        if metadata:
            metadata_dict = {f"job.metadata.{k}": v for k, v in metadata.items()}
            query.update(metadata_dict)

        if workers:
            query["worker"] = {"$in": workers}

        return _merge_custom_query(query, custom_query)

    def _build_query_flow(
        self,
        job_ids: str | list[str] | None,
        db_ids: str | list[str] | None,
        flow_ids: str | list[str] | None,
        states: FlowState | list[FlowState] | None,
        start_date: datetime | None,
        end_date: datetime | None,
        name: str | None,
        metadata: dict | None,
        locked: bool,
        custom_query: dict | None = None,
    ) -> dict:
        """
        Build a query to search for Flows, based on standard parameters.
        The Flows will need to satisfy all the defined conditions.

        Parameters
        ----------
        job_ids
            One or more strings with uuids of Jobs belonging to the Flow.
        db_ids
            One or more db_ids of Jobs belonging to the Flow.
        flow_ids
            One or more Flow uuids.
        states
            One or more states of the Flows.
        start_date
            Filter Flows that were updated_on after this date.
            Should be in the machine local time zone. It will be converted to UTC.
        end_date
            Filter Flows that were updated_on before this date.
            Should be in the machine local time zone. It will be converted to UTC.
        name
            Pattern matching the name of Flow. Default is an exact match, but all
            conventions from python fnmatch can be used (e.g. *test*)
        metadata
            A dictionary of the values of the metadata to match. Should be an
            exact match for all the values provided.
        locked
            If True only locked Flows will be selected.
        custom_query
            A generic query on the fields of the Flow document. Keys must not
            overlap with other specified query options.

        Returns
        -------
        dict
            A dictionary with the query to be applied to a collection
            containing FlowDocs.
        """
        if job_ids is not None and not isinstance(job_ids, list | tuple):
            job_ids = [job_ids]
        if db_ids is not None and not isinstance(db_ids, list | tuple):
            db_ids = [db_ids]
        if flow_ids is not None and not isinstance(flow_ids, list | tuple):
            flow_ids = [flow_ids]
        if isinstance(states, FlowState):
            states = [states]

        query: dict = {}

        if db_ids:
            # the "0" refers to the index in the ids list.
            # needs to be a string, but is correctly recognized by MongoDB
            query["ids"] = {"$elemMatch": {"0": {"$in": db_ids}}}
        if job_ids:
            query["jobs"] = {"$in": job_ids}

        if flow_ids:
            query["uuid"] = {"$in": flow_ids}

        if states:
            query["state"] = {"$in": [s.value for s in states]}

        if start_date:
            start_date_utc = start_date.astimezone(timezone.utc)
            query.setdefault("updated_on", {})["$gte"] = start_date_utc
        if end_date:
            end_date_utc = end_date.astimezone(timezone.utc)
            query.setdefault("updated_on", {})["$lte"] = end_date_utc

        if name:
            query["name"] = fnmatch_to_mongo_query(name)

        if metadata:
            metadata_dict = {f"metadata.{k}": v for k, v in metadata.items()}
            query.update(metadata_dict)

        if locked:
            query["lock_id"] = {"$ne": None}

        return _merge_custom_query(query, custom_query)

    def get_jobs_info_query(self, query: dict = None, **kwargs) -> list[JobInfo]:
        """
        Get a list of JobInfo based on a generic query.

        Parameters
        ----------
        query
            The query to be performed.
        kwargs
            arguments passed to MongoDB find().

        Returns
        -------
        list
            A list of JobInfo matching the criteria.
        """
        data = self.jobs.find(query, projection=projection_job_info, **kwargs)
        return [JobInfo.from_query_output(d) for d in data]

    def get_jobs_info(
        self,
        custom_query: dict | None = None,
        job_ids: tuple[str, int] | list[tuple[str, int]] | None = None,
        db_ids: str | list[str] | None = None,
        flow_ids: str | list[str] | None = None,
        states: JobState | list[JobState] | None = None,
        start_date: datetime | None = None,
        end_date: datetime | None = None,
        name: str | None = None,
        metadata: dict | None = None,
        workers: str | list[str] | None = None,
        locked: bool = False,
        sort: list[tuple[str, int]] | None = None,
        limit: int = 0,
        skip: int = 0,
    ) -> list[JobInfo]:
        """
        Query for Jobs based on standard parameters and return a list of JobInfo.

        Parameters
        ----------
        custom_query
            A generic query. Keys must not overlap with other specified query options.
        job_ids
            One or more tuples, each containing the (uuid, index) pair of the
            Jobs to retrieve.
        db_ids
            One or more db_ids of the Jobs to retrieve.
        flow_ids
            One or more Flow uuids to which the Jobs to retrieve belong. Can contain db_ids and uuids.
        states
            One or more states of the Jobs.
        locked
            If True only locked Jobs will be selected.
        start_date
            Filter Jobs that were updated_on after this date.
            Should be in the machine local time zone. It will be converted to UTC.
        end_date
            Filter Jobs that were updated_on before this date.
            Should be in the machine local time zone. It will be converted to UTC.
        name
            Pattern matching the name of Job. Default is an exact match, but all
            conventions from python fnmatch can be used (e.g. *test*)
        metadata
            A dictionary of the values of the metadata to match. Should be an
            exact match for all the values provided.
        workers
            One or more worker names.
        sort
            A list of (key, direction) pairs specifying the sort order for this
            query. Follows pymongo conventions.
        limit
            Maximum number of entries to retrieve. 0 means no limit.
        skip
            The number of documents to omit (from the start of the result set).

        Returns
        -------
        list
            A list of JobInfo objects for the Jobs matching the criteria.
        """
        query = self._build_query_job(
            job_ids=job_ids,
            db_ids=db_ids,
            flow_ids=flow_ids,
            states=states,
            locked=locked,
            start_date=start_date,
            end_date=end_date,
            name=name,
            metadata=metadata,
            workers=workers,
            custom_query=custom_query,
        )
        return self.get_jobs_info_query(query=query, sort=sort, limit=limit, skip=skip)

    def get_jobs_doc_query(self, query: dict = None, **kwargs) -> list[JobDoc]:
        """
        Query for Jobs based on a generic filter and return a list of JobDoc.

        Parameters
        ----------
        query
            A dictionary representing the filter.
        kwargs
            All arguments passed to pymongo's Collection.find() method.

        Returns
        -------
        list
            A list of JobDoc objects for the Jobs matching the criteria.
        """
        data = self.jobs.find(query, **kwargs)

        return [JobDoc.model_validate(d) for d in data]

    def get_jobs_doc(
        self,
        custom_query: dict | None = None,
        job_ids: tuple[str, int] | list[tuple[str, int]] | None = None,
        db_ids: str | list[str] | None = None,
        flow_ids: str | list[str] | None = None,
        states: JobState | list[JobState] | None = None,
        start_date: datetime | None = None,
        end_date: datetime | None = None,
        name: str | None = None,
        metadata: dict | None = None,
        workers: str | list[str] | None = None,
        locked: bool = False,
        sort: list[tuple] | None = None,
        limit: int = 0,
    ) -> list[JobDoc]:
        """
        Query for Jobs based on standard parameters and return a list of JobDoc.

        Parameters
        ----------
        custom_query
            A dictionary representing the filter.
        job_ids
            One or more tuples, each containing the (uuid, index) pair of the
            Jobs to retrieve.
        db_ids
            One or more db_ids of the Jobs to retrieve.
        flow_ids
            One or more Flow uuids to which the Jobs to retrieve belong. Can contain db_ids and uuids.
        states
            One or more states of the Jobs.
        locked
            If True only locked Jobs will be selected.
        start_date
            Filter Jobs that were updated_on after this date.
            Should be in the machine local time zone. It will be converted to UTC.
        end_date
            Filter Jobs that were updated_on before this date.
            Should be in the machine local time zone. It will be converted to UTC.
        name
            Pattern matching the name of Job. Default is an exact match, but all
            conventions from python fnmatch can be used (e.g. *test*)
        metadata
            A dictionary of the values of the metadata to match. Should be an
            exact match for all the values provided.
        workers
            One or more worker names.
        sort
            A list of (key, direction) pairs specifying the sort order for this
            query. Follows pymongo conventions.
        limit
            Maximum number of entries to retrieve. 0 means no limit.

        Returns
        -------
        list
            A list of JobDoc objects for the Jobs matching the criteria.
        """
        query = self._build_query_job(
            job_ids=job_ids,
            db_ids=db_ids,
            flow_ids=flow_ids,
            states=states,
            locked=locked,
            start_date=start_date,
            end_date=end_date,
            name=name,
            metadata=metadata,
            workers=workers,
            custom_query=custom_query,
        )
        return self.get_jobs_doc_query(query=query, sort=sort, limit=limit)

    def get_jobs_db_ids(
        self,
        custom_query: dict | None = None,
        job_ids: tuple[str, int] | list[tuple[str, int]] | None = None,
        db_ids: str | list[str] | None = None,
        flow_ids: str | list[str] | None = None,
        states: JobState | list[JobState] | None = None,
        start_date: datetime | None = None,
        end_date: datetime | None = None,
        name: str | None = None,
        metadata: dict | None = None,
        workers: str | list[str] | None = None,
        locked: bool = False,
        sort: list[tuple[str, int]] | None = None,
        limit: int = 0,
        skip: int = 0,
    ) -> list[str]:
        """
        Query for Jobs based on standard parameters and return a list of Job db_id.

        Parameters
        ----------
        custom_query
            A dictionary representing the filter.
        job_ids
            One or more tuples, each containing the (uuid, index) pair of the
            Jobs to retrieve.
        db_ids
            One or more db_ids of the Jobs to retrieve.
        flow_ids
            One or more Flow uuids to which the Jobs to retrieve belong. Can contain db_ids and uuids.
        states
            One or more states of the Jobs.
        locked
            If True only locked Jobs will be selected.
        start_date
            Filter Jobs that were updated_on after this date.
            Should be in the machine local time zone. It will be converted to UTC.
        end_date
            Filter Jobs that were updated_on before this date.
            Should be in the machine local time zone. It will be converted to UTC.
        name
            Pattern matching the name of Job. Default is an exact match, but all
            conventions from python fnmatch can be used (e.g. *test*)
        metadata
            A dictionary of the values of the metadata to match. Should be an
            exact match for all the values provided.
        workers
            One or more worker names.
        sort
            A list of (key, direction) pairs specifying the sort order for this
            query. Follows pymongo conventions.
        limit
            Maximum number of entries to retrieve. 0 means no limit.
        skip
            The number of documents to omit (from the start of the result set).

        Returns
        -------
        list
            A list of Job db_id matching the criteria.
        """
        query = self._build_query_job(
            job_ids=job_ids,
            db_ids=db_ids,
            flow_ids=flow_ids,
            states=states,
            locked=locked,
            start_date=start_date,
            end_date=end_date,
            name=name,
            metadata=metadata,
            workers=workers,
            custom_query=custom_query,
        )
        docs = self.jobs.find(
            query,
            projection={"db_id": 1, "_id": 0},
            sort=sort,
            limit=limit,
            skip=skip,
        )
        return [doc["db_id"] for doc in docs]

    @staticmethod
    def generate_job_id_query(
        db_id: str | None = None,
        job_id: str | None = None,
        job_index: int | None = None,
    ) -> tuple[dict, list | None]:
        """
        Generate a query for a single Job based on db_id or uuid+index.
        Only one among db_id and job_id should be defined.

        Parameters
        ----------
        db_id
            The db_id of the Job.
        job_id
            The uuid of the Job.
        job_index
            The index of the Job. If None the Job the sorting will be
            added to get the highest index.

        Returns
        -------
        dict, list
            A dict and an optional list to be used as filter and sort,
            respectively, in a query for a single Job.
        """
        query: dict = {}
        sort: list | None = None

        if (job_id is None) == (db_id is None):
            raise ValueError(
                "One and only one among job_id and db_id should be defined"
            )

        if db_id:
            query["db_id"] = db_id
        if job_id:
            query["uuid"] = job_id
            if job_index is None:
                # note: this format is suitable for collection.find(sort=.),
                # but not for $sort in an aggregation.
                sort = [["index", pymongo.DESCENDING]]
            else:
                query["index"] = job_index
        if not query:
            raise ValueError("At least one among db_id and job_id should be specified")
        return query, sort

    @staticmethod
    def generate_flow_id_query(
        db_id: str | None = None,
        job_id: str | None = None,
        flow_id: str | None = None,
    ) -> dict:
        """
        Generate a query for a single Flow based on the ids.
        Only one among the input options should be defined.

        Parameters
        ----------
        db_id
            The db_id of one Job belonging to the Flow.
        job_id
            The uuid of one Job belonging to the Flow.
        flow_id
            The uuid of the Flow.

        Returns
        -------
        dict
            A dict to be used as filter in a query for a single Job.
        """

        if sum((job_id is None, db_id is None, flow_id is None)) != 2:
            raise ValueError(
                "One and only one among job_id, db_id and flow_id should be defined"
            )

        if db_id:
            # the "0" refers to the index in the ids list.
            # needs to be a string, but is correctly recognized by MongoDB
            return {"ids": {"$elemMatch": {"0": db_id}}}
        if job_id:
            return {"jobs": job_id}

        return {"uuid": flow_id}

    def get_job_info(
        self,
        job_id: str | None = None,
        db_id: str | None = None,
        job_index: int | None = None,
    ) -> JobInfo | None:
        """
        Get the JobInfo for a single Job based on db_id or uuid+index.
        Only one among db_id and job_id should be defined.

        Parameters
        ----------
        db_id
            The db_id of the Job.
        job_id
            The uuid of the Job.
        job_index
            The index of the Job. If None the Job with the largest index
            will be selected.

        Returns
        -------
        JobInfo
            A JobInfo, or None if no Job matches the criteria.
        """
        query, sort = self.generate_job_id_query(db_id, job_id, job_index)

        data = list(
            self.jobs.find(query, projection=projection_job_info, sort=sort, limit=1)
        )
        if not data:
            return None

        return JobInfo.from_query_output(data[0])

    def _many_jobs_action(
        self,
        method: Callable,
        action_description: str,
        job_ids: tuple[str, int] | list[tuple[str, int]] | None = None,
        db_ids: str | list[str] | None = None,
        flow_ids: str | list[str] | None = None,
        states: JobState | list[JobState] | None = None,
        start_date: datetime | None = None,
        end_date: datetime | None = None,
        name: str | None = None,
        metadata: dict | None = None,
        workers: str | list[str] | None = None,
        custom_query: dict | None = None,
        raise_on_error: bool = True,
        max_limit: int = 0,
        **method_kwargs,
    ) -> list[str]:
        """
        Helper method to query Jobs based on criteria and sequentially apply an
        action on all those retrieved.

        Used to provide a common interface between all the methods that
        should be applied on a list of jobs sequentially.

        The connections to the hosts of the workers are shared among all the
        Jobs, so that a worker is connected at most once, even if the action
        needs to reach it for several Jobs (e.g. to cancel their processes in
        the queue).

        Parameters
        ----------
        method
            The function that should be applied on a single Job.
        action_description
            A description of the action being performed. For logging purposes.
        job_ids
            One or more tuples, each containing the (uuid, index) pair of the
            Jobs to retrieve.
        db_ids
            One or more db_ids of the Jobs to retrieve.
        flow_ids
            One or more Flow uuids to which the Jobs to retrieve belong. Can contain db_ids and uuids.
        states
            The state of the Jobs.
        start_date
            Filter Jobs that were updated_on after this date.
            Should be in the machine local time zone. It will be converted to UTC.
        end_date
            Filter Jobs that were updated_on before this date.
            Should be in the machine local time zone. It will be converted to UTC.
        name
            Pattern matching the name of Job. Default is an exact match, but all
            conventions from python fnmatch can be used (e.g. *test*)
        metadata
            A dictionary of the values of the metadata to match. Should be an
            exact match for all the values provided.
        workers
            One or more worker names.
        custom_query
            A generic query. Keys must not overlap with other specified query options.
        raise_on_error
            If True raise in case of error on one job error and stop the loop.
            Otherwise, just log the error and proceed.
        max_limit
            The action will be applied to the Jobs only if the total number is lower
            than the specified limit. 0 means no limit.
        method_kwargs
            Kwargs passed to the method called on each Job

        Returns
        -------
        list
            List of db_ids of the updated Jobs.
        """
        queried_dbs_ids = self.get_jobs_db_ids(
            custom_query=custom_query,
            job_ids=job_ids,
            db_ids=db_ids,
            flow_ids=flow_ids,
            states=states,
            start_date=start_date,
            end_date=end_date,
            name=name,
            metadata=metadata,
            workers=workers,
        )

        if max_limit != 0 and len(queried_dbs_ids) > max_limit:
            raise ValueError(
                f"Cannot perform {action_description} on {len(queried_dbs_ids)} Jobs "
                f"as they exceed the specified maximum limit ({max_limit})."
                f"Increase the limit to complete the action on this many Jobs."
            )

        updated_ids = set()
        # Share the hosts among all the Jobs. No connection is opened unless
        # the method needs one.
        with SharedHosts(self.project):
            for db_id in queried_dbs_ids:
                try:
                    job_updated_ids = method(db_id=db_id, **method_kwargs)
                    if not isinstance(job_updated_ids, list | tuple):
                        job_updated_ids = (
                            [] if job_updated_ids is None else [job_updated_ids]
                        )
                    if job_updated_ids:
                        updated_ids.update(job_updated_ids)
                except Exception:
                    if raise_on_error:
                        raise
                    logger.exception(
                        f"Error while {action_description} for job {db_id}"
                    )

        return list(updated_ids)

    def rerun_jobs(
        self,
        job_ids: tuple[str, int] | list[tuple[str, int]] | None = None,
        db_ids: str | list[str] | None = None,
        flow_ids: str | list[str] | None = None,
        states: JobState | list[JobState] | None = None,
        start_date: datetime | None = None,
        end_date: datetime | None = None,
        name: str | None = None,
        metadata: dict | None = None,
        workers: str | list[str] | None = None,
        custom_query: dict | None = None,
        raise_on_error: bool = True,
        force: bool = False,
        wait: int | None = None,
        break_lock: bool = False,
        delete_files: bool = True,
    ) -> list[str]:
        """
        Rerun a list of selected Jobs, i.e. bring their state back to READY.
        See the docs of `rerun_job` for more details.

        Parameters
        ----------
        job_ids
            One or more tuples, each containing the (uuid, index) pair of the
            Jobs to retrieve.
        db_ids
            One or more db_ids of the Jobs to retrieve.
        flow_ids
            One or more Flow uuids to which the Jobs to retrieve belong. Can contain db_ids and uuids.
        states
            One or more states of the Jobs.
        start_date
            Filter Jobs that were updated_on after this date.
            Should be in the machine local time zone. It will be converted to UTC.
        end_date
            Filter Jobs that were updated_on before this date.
            Should be in the machine local time zone. It will be converted to UTC.
        name
            Pattern matching the name of Job. Default is an exact match, but all
            conventions from python fnmatch can be used (e.g. *test*)
        metadata
            A dictionary of the values of the metadata to match. Should be an
            exact match for all the values provided.
        workers
            One or more worker names.
        custom_query
            A generic query. Keys must not overlap with other specified query options.
        raise_on_error
            If True raise in case of error on one job error and stop the loop.
            Otherwise, just log the error and proceed.
        force
            Bypass the limitation that only failed Jobs can be rerun.
        wait
            In case the Flow or Jobs that need to be updated are locked,
            wait this time (in seconds) for the lock to be released.
            Raise an error if lock is not released.
        break_lock
            Forcibly break the lock on locked documents. Use with care and
            verify that the lock has been set by a process that is not running
            anymore. Doing otherwise will likely lead to inconsistencies in the DB.
        delete_files
            Delete all the files in the worker folder of the Jobs that are rerun.

        Returns
        -------
        list
            List of db_ids of the updated Jobs.
        """
        return self._many_jobs_action(
            method=self.rerun_job,
            action_description="rerunning",
            job_ids=job_ids,
            db_ids=db_ids,
            flow_ids=flow_ids,
            states=states,
            start_date=start_date,
            end_date=end_date,
            name=name,
            metadata=metadata,
            workers=workers,
            custom_query=custom_query,
            raise_on_error=raise_on_error,
            force=force,
            wait=wait,
            break_lock=break_lock,
            delete_files=delete_files,
        )

    def rerun_job(
        self,
        job_id: str | None = None,
        db_id: str | None = None,
        job_index: int | None = None,
        force: bool = False,
        wait: int | None = None,
        break_lock: bool = False,
        delete_files: bool = True,
    ) -> list[str]:
        """
        Rerun a single Job, i.e. bring its state back to READY.
        Selected by db_id or uuid+index. Only one among db_id
        and job_id should be defined.

        By default, only Jobs in one of the running states (CHECKED_OUT,
        UPLOADED, ...), in the REMOTE_ERROR state or FAILED with
        children in the READY or WAITING state can be rerun.
        This should guarantee that no unexpected inconsistencies due to
        dynamic Jobs generation should appear. This limitation can be bypassed
        with the `force` option.
        In any case, no Job with children with index > 1 can be rerun, as there
        is no sensible way of handling it.

        Rerunning a Job in a REMOTE_ERROR or on an intermediate STATE also
        results in a reset of the remote attempts and errors.
        When rerunning a Job in a SUBMITTED or RUNNING state the system also
        tries to cancel the process in the worker.
        Rerunning a FAILED Job also lead to change of state in its children.
        With `force`, the descendants are set back to WAITING whatever their
        state: for those in a SUBMITTED or RUNNING state the system also tries
        to cancel the process in the worker.
        The full list of modified Jobs is returned.

        Parameters
        ----------
        db_id
            The db_id of the Job.
        job_id
            The uuid of the Job.
        job_index
            The index of the Job. If None: the Job with the highest index.
        force
            Bypass the limitation that only Jobs in a certain state can be rerun.
        wait
            In case the Flow or Jobs that need to be updated are locked,
            wait this time (in seconds) for the lock to be released.
            Raise an error if lock is not released.
        break_lock
            Forcibly break the lock on locked documents. Use with care and
            verify that the lock has been set by a process that is not running
            anymore. Doing otherwise will likely lead to inconsistencies in the DB.
        delete_files
            Delete all the files in the worker folder of the rerun Job.
            Note that the deletion will not be performed directly but only when the job effectively restarts.

        Returns
        -------
        list
            List of db_ids of the updated Jobs.
        """
        lock_filter, sort = self.generate_job_id_query(db_id, job_id, job_index)
        sleep = None
        if wait:
            sleep = 10

        modified_jobs: list[str] = []
        # the job to rerun is the last to be released since this prevents
        # a checkout of the job while the flow is still locked
        with self.lock_job(
            filter=lock_filter,
            break_lock=break_lock,
            sort=sort,
            projection=[
                "uuid",
                "index",
                "db_id",
                "state",
                "worker",
                "run_dir",
                # required to cancel the process in the queue
                "remote.process_id",
            ],
            sleep=sleep,
            max_wait=wait,
            get_locked_doc=True,
        ) as job_lock:
            job_doc_dict = job_lock.locked_document
            if not job_doc_dict:
                if job_lock.unavailable_document:
                    raise JobLockedError.from_job_doc(job_lock.unavailable_document)
                raise JobNotFoundError(
                    f"No Job document matching criteria {lock_filter}"
                )
            job_state = JobState(job_doc_dict["state"])

            rerunnable_states = RERUNNABLE_STATES_FORCE if force else RERUNNABLE_STATES
            if job_state not in rerunnable_states:
                if job_state == JobState.READY:
                    raise ValueError("The Job is in the READY state. No need to rerun.")
                if job_state == JobState.WAITING:
                    raise ValueError(
                        "The Job is in the WAITING state. Cannot be rerun."
                    )
                if job_state in BATCH_STATES:
                    raise ValueError(
                        "Rerunning a BATCH_SUBMITTED or BATCH_RUNNING can lead to multiple execution of the "
                        "same job if the job has already started. If this is not the case or the job is not "
                        "running anymore, use the 'force' option to bypass the check."
                    )
                raise ValueError(
                    f"Job in state {job_doc_dict['state']} cannot be rerun. "
                    "Use the 'force' option to override this check."
                )
            if job_state in RESETTABLE_STATES:
                # if in one of the resettable states no need to lock the flow or
                # update children.
                doc_update = self._reset_remote(job_doc_dict, delete_files=delete_files)
                modified_jobs = []
            else:
                # full restart required
                doc_update, modified_jobs = self._full_rerun(
                    job_doc_dict,
                    sleep=sleep,
                    wait=wait,
                    break_lock=break_lock,
                    force=force,
                    delete_files=delete_files,
                )

            modified_jobs.append(job_doc_dict["db_id"])

            set_doc = {"$set": doc_update}
            job_lock.update_on_release = set_doc

        return modified_jobs

    def _full_rerun(
        self,
        doc: dict,
        sleep: int | None = None,
        wait: int | None = None,
        break_lock: bool = False,
        force: bool = False,
        delete_files: bool = True,
    ) -> tuple[dict, list[str]]:
        """
        Perform the full rerun of Job, in case a Job is FAILED or in one of the
        usually not admissible states. This requires actions on the original
        Job's children and will need to acquire the lock on all of them as well
        as on the Flow.

        Parameters
        ----------
        doc
            The dict of the JobDoc associated to the Job to rerun.
            Just the "uuid", "index", "db_id", "state", "worker" values are required.
        sleep
            Amounts of seconds to wait between checks that the lock has been released.
        wait
            In case the Flow or Jobs that need to be updated are locked,
            wait this time (in seconds) for the lock to be released.
            Raise an error if lock is not released.
        break_lock
            Forcibly break the lock on locked documents.
        force
            Bypass the limitation that only Jobs in a certain state can be rerun.
        delete_files
            Delete all the files in the worker folder of the children Jobs that are modified.

        Returns
        -------
        dict, list
            Updates to be set on the rerun Job upon lock release and the list
            of db_ids of the modified Jobs.
        """
        job_id = doc["uuid"]
        job_index = doc["index"]
        modified_jobs: list[str] = []

        flow_filter = {"jobs": job_id}
        with self.lock_flow(
            filter=flow_filter,
            sleep=sleep,
            max_wait=wait,
            get_locked_doc=True,
            break_lock=break_lock,
        ) as flow_lock:
            if not flow_lock.locked_document:
                if flow_lock.unavailable_document:
                    raise FlowLockedError.from_flow_doc(flow_lock.unavailable_document)
                raise FlowNotFoundError(
                    f"No Flow document matching criteria {flow_filter}"
                )

            flow_doc = FlowDoc.model_validate(flow_lock.locked_document)

            # only the job with the largest index currently present in the db
            # can be rerun to avoid inconsistencies. (rerunning a smaller index
            # would still leave the job with larger indexes in the DB with no
            # clear way of how to deal with them)
            if max(flow_doc.ids_mapping[job_id]) > job_index:
                raise ValueError(
                    f"Job {job_id} is not the highest index ({job_index}). "
                    "Rerunning it will lead to inconsistencies and is not allowed."
                )

            # check that the all the children only those with the largest index
            # in the flow are present.
            # If that is the case the rerun would lead to inconsistencies.
            # If only the last one is among the children it is acceptable
            # to rerun, but in case of a child with lower index a dynamical
            # action that cannot be reverted has been already applied.
            # Do not allow this even if force==True.
            # if not force, only the first level children need to be checked
            if not force:
                descendants = flow_doc.children.get(job_id, [])
            else:
                descendants = flow_doc.descendants(job_id)
            for dep_id, dep_index in descendants:
                if max(flow_doc.ids_mapping[dep_id]) > dep_index:
                    raise ValueError(
                        f"Job {job_id} has a child job ({dep_id}) which is not the last index ({dep_index}). "
                        "Rerunning the Job will lead to inconsistencies and is not allowed."
                    )

            # TODO should STOPPED be acceptable?
            acceptable_child_states = [
                JobState.READY.value,
                JobState.WAITING.value,
                JobState.PAUSED.value,
            ]
            # Update the state of the descendants
            updated_states: dict[str, dict[int, JobState]] = defaultdict(dict)
            with ExitStack() as stack:
                # first acquire the lock on all the descendants and
                # check their state if needed. Break immediately if
                # the lock cannot be acquired on one of the children
                # or if the states do not satisfy the requirements
                children_locks = []
                for dep_id, dep_index in descendants:
                    # TODO consider using the db_id for the query. may be faster?
                    child_lock = stack.enter_context(
                        self.lock_job(
                            filter={"uuid": dep_id, "index": dep_index},
                            break_lock=break_lock,
                            projection=[
                                "uuid",
                                "index",
                                "db_id",
                                "state",
                                "worker",
                                "run_dir",
                                # required to cancel the process in the queue
                                "remote.process_id",
                            ],
                            sleep=sleep,
                            max_wait=wait,
                            get_locked_doc=True,
                        )
                    )
                    child_doc_dict = child_lock.locked_document
                    if not child_doc_dict:
                        if child_lock.unavailable_document:
                            raise JobLockedError.from_job_doc(
                                child_lock.unavailable_document,
                                f"The parent Job with uuid {job_id} cannot be rerun",
                            )
                        raise ValueError(
                            f"The child of Job {job_id} to rerun with uuid {dep_id} and index {dep_index} could not be found in the database"
                        )

                    # check that the children have not been started yet.
                    # the only case being if some children allow failed parents.
                    # Put a lock on each of the children, so that if they are READY
                    # they will not be checked out
                    if (
                        not force
                        and child_doc_dict["state"] not in acceptable_child_states
                    ):
                        msg = (
                            f"The child of Job {job_id} to rerun with uuid {dep_id} and "
                            f"index {dep_index} has state {child_doc_dict['state']} which "
                            "is not acceptable. Use the 'force' option to override this check."
                        )
                        raise ValueError(msg)
                    children_locks.append(child_lock)

                # Here all the descendants are locked and could be set to WAITING.
                # Set the new state for all of them.
                # Share the hosts, in case several processes have to be cancelled
                # on the same worker.
                stack.enter_context(SharedHosts(self.project))
                for child_lock in children_locks:
                    child_doc = child_lock.locked_document
                    # with force, a descendant can be in any state. Try
                    # cancelling its process in the queue, if any.
                    self._try_cancel_queue_process(
                        child_doc, context=f" while rerunning Job {job_id}"
                    )
                    child_doc_update = get_reset_job_base_dict()
                    child_doc_update["state"] = JobState.WAITING.value
                    if child_doc["state"] != JobState.WAITING.value:
                        modified_jobs.append(child_doc["db_id"])
                        if delete_files:
                            child_doc_update["remote.prerun_cleanup"] = True
                    child_lock.update_on_release = {"$set": child_doc_update}
                    updated_states[child_doc["uuid"]][child_doc["index"]] = (
                        JobState.WAITING
                    )
                    self._delete_tmp_folder(child_doc)

            # if everything is fine here, update the state of the flow
            # before releasing its lock and set the update for the original job
            # pass explicitly the new state of the job, since it is not updated
            # in the DB. The Job is the last lock to be released.
            updated_states[job_id][job_index] = JobState.READY
            self.update_flow_state(
                flow_uuid=flow_doc.uuid, updated_states=updated_states
            )

            # delete local temporary folder to avoid parsing
            # previously downloaded files.
            self._delete_tmp_folder(doc)
            job_doc_update = get_reset_job_base_dict()
            job_doc_update["state"] = JobState.READY.value
            if delete_files:
                job_doc_update["remote.prerun_cleanup"] = True

        return job_doc_update, modified_jobs

    def _reset_remote(self, doc: dict, delete_files: bool = True) -> dict:
        """
        Simple reset of a Job in a running state or REMOTE_ERROR.
        Does not require additional locking on the Flow or other Jobs.

        Parameters
        ----------
        doc
            The dict of the JobDoc associated to the Job to rerun.
            Just the "uuid", "index", "state", "worker" and "remote.process_id"
            values are required.
        delete_files
            Delete all the files in the worker folder of the rerun Job.

        Returns
        -------
        dict
            Updates to be set on the Job upon lock release.
        """
        # try cancelling the job submitted to the remote queue, if any
        self._try_cancel_queue_process(doc)

        job_doc_update = get_reset_job_base_dict()
        job_doc_update["state"] = JobState.READY.value
        if delete_files:
            job_doc_update["remote.prerun_cleanup"] = True

        return job_doc_update

    @deprecated(
        message="_set_job_properties will be removed. Use the set_job_doc_properties method instead"
    )
    def _set_job_properties(
        self,
        values: dict,
        db_id: str | None = None,
        job_id: str | None = None,
        job_index: int | None = None,
        wait: int | None = None,
        break_lock: bool = False,
        acceptable_states: list[JobState] | None = None,
        use_pipeline: bool = False,
    ) -> str | None:
        """
        Helper to set multiple values in a JobDoc while locking the Job.
        Selected by db_id or uuid+index. Only one among db_id
        and job_id should be defined.

        Parameters
        ----------
        values
            Dictionary with the values to be set. Will be passed to a pymongo
            `update_one` method.
        db_id
            The db_id of the Job.
        job_id
            The uuid of the Job.
        job_index
            The index of the Job. If None the Job with the largest index
            will be selected.
        wait
            In case the Flow or Jobs that need to be updated are locked,
            wait this time (in seconds) for the lock to be released.
            Raise an error if lock is not released.
        break_lock
            Forcibly break the lock on locked documents.
        acceptable_states
            List of JobState for which the Job values can be changed.
            If None all states are acceptable.
        use_pipeline
            if True a pipeline will be used in the update of the document

        Returns
        -------
        str
            The db_id of the updated Job. None if the Job was not updated.
        """
        return self.set_job_doc_properties(
            values=values,
            db_id=db_id,
            job_id=job_id,
            job_index=job_index,
            wait=wait,
            break_lock=break_lock,
            acceptable_states=acceptable_states,
            use_pipeline=use_pipeline,
        )

    def set_job_doc_properties(
        self,
        values: dict,
        db_id: str | None = None,
        job_id: str | None = None,
        job_index: int | None = None,
        wait: int | None = None,
        break_lock: bool = False,
        acceptable_states: list[JobState] | None = None,
        use_pipeline: bool = False,
    ) -> str:
        """
        Helper to set multiple values in a JobDoc while locking the Job.
        Selected by db_id or uuid+index. Only one among db_id
        and job_id should be defined.

        Parameters
        ----------
        values
            Dictionary with the values to be set. Will be passed to a pymongo
            `update_one` method.
        db_id
            The db_id of the Job.
        job_id
            The uuid of the Job.
        job_index
            The index of the Job. If None the Job with the largest index
            will be selected.
        wait
            In case the Flow or Jobs that need to be updated are locked,
            wait this time (in seconds) for the lock to be released.
            Raise an error if lock is not released.
        break_lock
            Forcibly break the lock on locked documents.
        acceptable_states
            List of JobState for which the Job values can be changed.
            If None all states are acceptable.
        use_pipeline
            if True a pipeline will be used in the update of the document

        Returns
        -------
        str
            The db_id of the updated Job.
        """
        sleep = None
        if wait:
            sleep = 10
        lock_filter, sort = self.generate_job_id_query(db_id, job_id, job_index)
        projection = ["db_id", "uuid", "index", "state"]
        with self.lock_job(
            filter=lock_filter,
            break_lock=break_lock,
            sort=sort,
            sleep=sleep,
            max_wait=wait,
            projection=projection,
            get_locked_doc=True,
        ) as lock:
            doc = lock.locked_document
            if not doc:
                if lock.unavailable_document:
                    raise JobLockedError(
                        f"The Job matching criteria {lock_filter} is locked."
                    )
                raise JobNotFoundError(f"No Job matching criteria {lock_filter}")
            if acceptable_states and JobState(doc["state"]) not in acceptable_states:
                raise ValueError(
                    f"Job in state {doc['state']}. The action cannot be performed"
                )
            values = dict(values)
            # updated_on is not set here: it marks the changes of state, and
            # this method also sets other properties (e.g. the worker). The
            # callers changing the state add it to the values.
            lock.update_on_release = (
                [{"$set": values}] if use_pipeline else {"$set": values}
            )
            return doc["db_id"]

    def set_jobs_state(
        self,
        state: JobState,
        job_ids: tuple[str, int] | list[tuple[str, int]] | None = None,
        db_ids: str | list[str] | None = None,
        flow_ids: str | list[str] | None = None,
        states: JobState | list[JobState] | None = None,
        start_date: datetime | None = None,
        end_date: datetime | None = None,
        name: str | None = None,
        metadata: dict | None = None,
        workers: str | list[str] | None = None,
        custom_query: dict | None = None,
        raise_on_error: bool = True,
        wait: int | None = None,
        break_lock: bool = False,
    ) -> list[str]:
        """
        Set the state of multiple Jobs to an arbitrary JobState.

        No check is performed! Any job can be set to any state.
        Only for advanced users or for debugging purposes.

        Parameters
        ----------
        state
            The new state of the Jobs.
        job_ids
            One or more tuples, each containing the (uuid, index) pair of the
            Jobs to retrieve.
        db_ids
            One or more db_ids of the Jobs to retrieve.
        flow_ids
            One or more Flow uuids to which the Jobs to retrieve belong. Can contain db_ids and uuids.
        states
            One or more states of the Jobs.
        start_date
            Filter Jobs that were updated_on after this date.
            Should be in the machine local time zone. It will be converted to UTC.
        end_date
            Filter Jobs that were updated_on before this date.
            Should be in the machine local time zone. It will be converted to UTC.
        name
            Pattern matching the name of Job. Default is an exact match, but all
            conventions from python fnmatch can be used (e.g. *test*)
        metadata
            A dictionary of the values of the metadata to match. Should be an
            exact match for all the values provided.
        workers
            One or more worker names.
        custom_query
            A generic query. Keys must not overlap with other specified query options.
        raise_on_error
            If True raise in case of error on one job error and stop the loop.
            Otherwise, just log the error and proceed.
        force
            Bypass the limitation that only failed Jobs can be rerun.
        wait
            In case the Flow or Jobs that need to be updated are locked,
            wait this time (in seconds) for the lock to be released.
            Raise an error if lock is not released.
        break_lock
            Forcibly break the lock on locked documents. Use with care and
            verify that the lock has been set by a process that is not running
            anymore. Doing otherwise will likely lead to inconsistencies in the DB.

        Returns
        -------
        list
            List of db_ids of the updated Jobs.
        """
        return self._many_jobs_action(
            method=self.set_job_state,
            action_description="setting state",
            state=state,
            job_ids=job_ids,
            db_ids=db_ids,
            flow_ids=flow_ids,
            states=states,
            start_date=start_date,
            end_date=end_date,
            name=name,
            metadata=metadata,
            workers=workers,
            custom_query=custom_query,
            raise_on_error=raise_on_error,
            wait=wait,
            break_lock=break_lock,
        )

    def set_job_state(
        self,
        state: JobState,
        job_id: str | None = None,
        db_id: str | None = None,
        job_index: int | None = None,
        wait: int | None = None,
        break_lock: bool = False,
    ) -> str:
        """
        Set the state of a Job to an arbitrary JobState.
        Selected by db_id or uuid+index. Only one among db_id
        and job_id should be defined.

        No check is performed! Any job can be set to any state.
        Only for advanced users or for debugging purposes.

        Parameters
        ----------
        state
            The new state of the Job.
        db_id
            The db_id of the Job.
        job_id
            The uuid of the Job.
        job_index
            The index of the Job. If None the Job with the largest index
            will be selected.
        wait
            In case the Flow or Jobs that need to be updated are locked,
            wait this time (in seconds) for the lock to be released.
            Raise an error if lock is not released.
        break_lock
            Forcibly break the lock on locked documents.

        Returns
        -------
        str
            The db_id of the updated Job.
        """
        values = {
            "state": state.value,
            "remote.step_attempts": 0,
            "remote.retry_time_limit": None,
            "previous_state": None,
            "remote.queue_state": None,
            "remote.queue_state_reason": None,
            "remote.error": None,
            "error": None,
            "updated_on": datetime.now(timezone.utc),
        }
        return self.set_job_doc_properties(
            values=values,
            job_id=job_id,
            db_id=db_id,
            job_index=job_index,
            wait=wait,
            break_lock=break_lock,
        )

    def retry_jobs(
        self,
        job_ids: tuple[str, int] | list[tuple[str, int]] | None = None,
        db_ids: str | list[str] | None = None,
        flow_ids: str | list[str] | None = None,
        states: JobState | list[JobState] | None = None,
        start_date: datetime | None = None,
        end_date: datetime | None = None,
        name: str | None = None,
        metadata: dict | None = None,
        workers: str | list[str] | None = None,
        custom_query: dict | None = None,
        raise_on_error: bool = True,
        wait: int | None = None,
        break_lock: bool = False,
    ) -> list[str]:
        """
        Retry selected Jobs, i.e. bring them back to its previous state if REMOTE_ERROR,
        or reset the remote attempts and time of retry if in another running state.

        Parameters
        ----------
        job_ids
            One or more tuples, each containing the (uuid, index) pair of the
            Jobs to retrieve.
        db_ids
            One or more db_ids of the Jobs to retrieve.
        flow_ids
            One or more Flow uuids to which the Jobs to retrieve belong. Can contain db_ids and uuids.
        states
            One or more states of the Jobs.
        start_date
            Filter Jobs that were updated_on after this date.
            Should be in the machine local time zone. It will be converted to UTC.
        end_date
            Filter Jobs that were updated_on before this date.
            Should be in the machine local time zone. It will be converted to UTC.
        name
            Pattern matching the name of Job. Default is an exact match, but all
            conventions from python fnmatch can be used (e.g. *test*)
        metadata
            A dictionary of the values of the metadata to match. Should be an
            exact match for all the values provided.
        workers
            One or more worker names.
        custom_query
            A generic query. Keys must not overlap with other specified query options.
        raise_on_error
            If True raise in case of error on one job error and stop the loop.
            Otherwise, just log the error and proceed.
        wait
            In case the Flow or Jobs that need to be updated are locked,
            wait this time (in seconds) for the lock to be released.
            Raise an error if lock is not released.
        break_lock
            Forcibly break the lock on locked documents. Use with care and
            verify that the lock has been set by a process that is not running
            anymore. Doing otherwise will likely lead to inconsistencies in the DB.

        Returns
        -------
        list
            List of db_ids of the updated Jobs.
        """
        return self._many_jobs_action(
            method=self.retry_job,
            action_description="retrying",
            job_ids=job_ids,
            db_ids=db_ids,
            flow_ids=flow_ids,
            states=states,
            start_date=start_date,
            end_date=end_date,
            name=name,
            metadata=metadata,
            workers=workers,
            custom_query=custom_query,
            raise_on_error=raise_on_error,
            wait=wait,
            break_lock=break_lock,
        )

    def retry_job(
        self,
        job_id: str | None = None,
        db_id: str | None = None,
        job_index: int | None = None,
        wait: int | None = None,
        break_lock: bool = False,
    ) -> str:
        """
        Retry a single Job, i.e. bring it back to its previous state if REMOTE_ERROR,
        or reset the remote attempts and time of retry if in another running state.
        Jobs in other states cannot be retried.
        The Job is selected by db_id or uuid+index. Only one among db_id
        and job_id should be defined.

        Only locking of the retried Job is required.

        Parameters
        ----------
        db_id
            The db_id of the Job.
        job_id
            The uuid of the Job.
        job_index
            The index of the Job. If None: the Job with the highest index.
        wait
            In case the Flow or Jobs that need to be updated are locked,
            wait this time (in seconds) for the lock to be released.
            Raise an error if lock is not released.
        break_lock
            Forcibly break the lock on locked documents. Use with care and
            verify that the lock has been set by a process that is not running
            anymore. Doing otherwise will likely lead to inconsistencies in the DB.

        Returns
        -------
        str
            The db_id of the updated Job.
        """
        lock_filter, sort = self.generate_job_id_query(db_id, job_id, job_index)
        sleep = None
        if wait:
            sleep = 10

        with self.lock_job(
            filter=lock_filter,
            sort=sort,
            get_locked_doc=True,
            sleep=sleep,
            max_wait=wait,
            break_lock=break_lock,
        ) as lock:
            doc = lock.locked_document
            if not doc:
                if lock.unavailable_document:
                    raise JobLockedError(
                        f"The Job matching criteria {lock_filter} is locked."
                    )
                raise JobNotFoundError(f"No Job matching criteria {lock_filter}")
            state = JobState(doc["state"])
            if state not in RETRYABLE_STATES:
                raise ValueError(f"Job in state {state.value} cannot be retried.")
            if state == JobState.REMOTE_ERROR:
                previous_state = doc["previous_state"]
                try:
                    JobState(previous_state)
                except ValueError as exc:
                    raise ValueError(
                        f"The registered previous state: {previous_state} is not a valid state"
                    ) from exc
                set_dict = get_reset_job_base_dict()
                set_dict["state"] = previous_state

                lock.update_on_release = {"$set": set_dict}
            else:
                # one of the running states
                set_dict = {
                    "remote.step_attempts": 0,
                    "remote.retry_time_limit": None,
                    "remote.error": None,
                    "remote.queue_out": None,
                    "remote.queue_err": None,
                }
                lock.update_on_release = {"$set": set_dict}
            return doc["db_id"]

    def pause_jobs(
        self,
        job_ids: tuple[str, int] | list[tuple[str, int]] | None = None,
        db_ids: str | list[str] | None = None,
        flow_ids: str | list[str] | None = None,
        states: JobState | list[JobState] | None = None,
        start_date: datetime | None = None,
        end_date: datetime | None = None,
        name: str | None = None,
        metadata: dict | None = None,
        workers: str | list[str] | None = None,
        custom_query: dict | None = None,
        raise_on_error: bool = True,
        wait: int | None = None,
    ) -> list[str]:
        """
        Pause selected Jobs. Only READY and WAITING Jobs can be paused.
        The action is reversible.

        Parameters
        ----------
        job_ids
            One or more tuples, each containing the (uuid, index) pair of the
            Jobs to retrieve.
        db_ids
            One or more db_ids of the Jobs to retrieve.
        flow_ids
            One or more Flow uuids to which the Jobs to retrieve belong. Can contain db_ids and uuids.
        states
            One or more states of the Jobs.
        start_date
            Filter Jobs that were updated_on after this date.
            Should be in the machine local time zone. It will be converted to UTC.
        end_date
            Filter Jobs that were updated_on before this date.
            Should be in the machine local time zone. It will be converted to UTC.
        name
            Pattern matching the name of Job. Default is an exact match, but all
            conventions from python fnmatch can be used (e.g. *test*)
        metadata
            A dictionary of the values of the metadata to match. Should be an
            exact match for all the values provided.
        workers
            One or more worker names.
        custom_query
            A generic query. Keys must not overlap with other specified query options.
        raise_on_error
            If True raise in case of error on one job error and stop the loop.
            Otherwise, just log the error and proceed.
        wait
            In case the Flow or Jobs that need to be updated are locked,
            wait this time (in seconds) for the lock to be released.
            Raise an error if lock is not released.

        Returns
        -------
        list
            List of db_ids of the updated Jobs.
        """
        return self._many_jobs_action(
            method=self.pause_job,
            action_description="pausing",
            job_ids=job_ids,
            db_ids=db_ids,
            flow_ids=flow_ids,
            states=states,
            start_date=start_date,
            end_date=end_date,
            name=name,
            metadata=metadata,
            workers=workers,
            custom_query=custom_query,
            raise_on_error=raise_on_error,
            wait=wait,
        )

    def stop_jobs(
        self,
        job_ids: tuple[str, int] | list[tuple[str, int]] | None = None,
        db_ids: str | list[str] | None = None,
        flow_ids: str | list[str] | None = None,
        states: JobState | list[JobState] | None = None,
        start_date: datetime | None = None,
        end_date: datetime | None = None,
        name: str | None = None,
        metadata: dict | None = None,
        workers: str | list[str] | None = None,
        custom_query: dict | None = None,
        raise_on_error: bool = True,
        wait: int | None = None,
        break_lock: bool = False,
    ) -> list[str]:
        """
        Stop selected Jobs. Only Jobs in the READY and all the running states
        can be stopped.

        Parameters
        ----------
        job_ids
            One or more tuples, each containing the (uuid, index) pair of the
            Jobs to retrieve.
        db_ids
            One or more db_ids of the Jobs to retrieve.
        flow_ids
            One or more Flow uuids to which the Jobs to retrieve belong. Can contain db_ids and uuids.
        states
            One or more states of the Jobs.
        start_date
            Filter Jobs that were updated_on after this date.
            Should be in the machine local time zone. It will be converted to UTC.
        end_date
            Filter Jobs that were updated_on before this date.
            Should be in the machine local time zone. It will be converted to UTC.
        name
            Pattern matching the name of Job. Default is an exact match, but all
            conventions from python fnmatch can be used (e.g. *test*)
        metadata
            A dictionary of the values of the metadata to match. Should be an
            exact match for all the values provided.
        workers
            One or more worker names.
        custom_query
            A generic query. Keys must not overlap with other specified query options.
        raise_on_error
            If True raise in case of error on one job error and stop the loop.
            Otherwise, just log the error and proceed.
        wait
            In case the Flow or Jobs that need to be updated are locked,
            wait this time (in seconds) for the lock to be released.
            Raise an error if lock is not released.
        break_lock
            Forcibly break the lock on locked documents. Use with care and
            verify that the lock has been set by a process that is not running
            anymore. Doing otherwise will likely lead to inconsistencies in the DB.

        Returns
        -------
        list
            List of db_ids of the updated Jobs.
        """
        return self._many_jobs_action(
            method=self.stop_job,
            action_description="stopping",
            job_ids=job_ids,
            db_ids=db_ids,
            flow_ids=flow_ids,
            states=states,
            start_date=start_date,
            end_date=end_date,
            name=name,
            metadata=metadata,
            workers=workers,
            custom_query=custom_query,
            raise_on_error=raise_on_error,
            wait=wait,
            break_lock=break_lock,
        )

    def stop_job(
        self,
        job_id: str | None = None,
        db_id: str | None = None,
        job_index: int | None = None,
        wait: int | None = None,
        break_lock: bool = False,
    ) -> str:
        """
        Stop a single Job. Only Jobs in the READY and all the running states
        can be stopped.
        Selected by db_id or uuid+index. Only one among db_id
        and job_id should be defined.

        Parameters
        ----------
        db_id
            The db_id of the Job.
        job_id
            The uuid of the Job.
        job_index
            The index of the Job. If None: the Job with the highest index.
        wait
            In case the Flow or Jobs that need to be updated are locked,
            wait this time (in seconds) for the lock to be released.
            Raise an error if lock is not released.
        break_lock
            Forcibly break the lock on locked documents. Use with care and
            verify that the lock has been set by a process that is not running
            anymore. Doing otherwise will likely lead to inconsistencies in the DB.

        Returns
        -------
        str
            The db_id of the updated Job.
        """
        job_lock_kwargs = dict(
            projection=["uuid", "index", "db_id", "state", "remote", "worker"]
        )
        flow_lock_kwargs = dict(projection=["uuid"])
        with self.lock_job_flow(
            acceptable_states=STOPPABLE_STATES,
            job_id=job_id,
            db_id=db_id,
            job_index=job_index,
            wait=wait,
            break_lock=break_lock,
            job_lock_kwargs=job_lock_kwargs,
            flow_lock_kwargs=flow_lock_kwargs,
        ) as (job_lock, flow_lock):
            # lock_job_flow already checks that the locked document is not none, both for job and flow.
            job_doc = job_lock.locked_document

            # try cancelling the job submitted to the remote queue, if any
            self._try_cancel_queue_process(job_doc)
            job_id = job_doc["uuid"]
            job_index = job_doc["index"]
            updated_states = {job_id: {job_index: JobState.USER_STOPPED}}
            self.update_flow_state(
                flow_uuid=flow_lock.locked_document["uuid"],
                updated_states=updated_states,
            )
            job_lock.update_on_release = {
                "$set": {
                    "state": JobState.USER_STOPPED.value,
                    "updated_on": datetime.now(timezone.utc),
                }
            }
            return_doc = job_lock.locked_document

            return return_doc["db_id"]

    def pause_job(
        self,
        job_id: str | None = None,
        db_id: str | None = None,
        job_index: int | None = None,
        wait: int | None = None,
    ) -> str:
        """
        Pause a single Job. Only READY and WAITING Jobs can be paused.
        Selected by db_id or uuid+index. Only one among db_id
        and job_id should be defined.
        The action is reversible.

        Parameters
        ----------
        db_id
            The db_id of the Job.
        job_id
            The uuid of the Job.
        job_index
            The index of the Job. If None: the Job with the highest index.
        wait
            In case the Flow or Jobs that need to be updated are locked,
            wait this time (in seconds) for the lock to be released.
            Raise an error if lock is not released.

        Returns
        -------
        str
            The db_id of the updated Job.
        """
        job_lock_kwargs = dict(projection=["uuid", "index", "db_id", "state"])
        flow_lock_kwargs = dict(projection=["uuid"])
        with self.lock_job_flow(
            acceptable_states=PAUSABLE_STATES,
            job_id=job_id,
            db_id=db_id,
            job_index=job_index,
            wait=wait,
            break_lock=False,
            job_lock_kwargs=job_lock_kwargs,
            flow_lock_kwargs=flow_lock_kwargs,
        ) as (job_lock, flow_lock):
            # lock_job_flow already checks that the locked document is not none, both for job and flow
            job_doc = job_lock.locked_document
            job_id = job_doc["uuid"]
            job_index = job_doc["index"]
            updated_states = {job_id: {job_index: JobState.PAUSED}}
            flow_doc = flow_lock.locked_document
            self.update_flow_state(
                flow_uuid=flow_doc["uuid"],
                updated_states=updated_states,
            )
            job_lock.update_on_release = {
                "$set": {
                    "state": JobState.PAUSED.value,
                    "updated_on": datetime.now(timezone.utc),
                }
            }
            return_doc = job_lock.locked_document

            return return_doc["db_id"]

    def resume_jobs(
        self,
        job_ids: tuple[str, int] | list[tuple[str, int]] | None = None,
        db_ids: str | list[str] | None = None,
        flow_ids: str | list[str] | None = None,
        states: JobState | list[JobState] | None = None,
        start_date: datetime | None = None,
        end_date: datetime | None = None,
        name: str | None = None,
        metadata: dict | None = None,
        workers: str | list[str] | None = None,
        custom_query: dict | None = None,
        raise_on_error: bool = True,
        wait: int | None = None,
        break_lock: bool = False,
    ) -> list[str]:
        """
        Restart selected Jobs that were previously paused or stopped.

        Parameters
        ----------
        job_ids
            One or more tuples, each containing the (uuid, index) pair of the
            Jobs to retrieve.
        db_ids
            One or more db_ids of the Jobs to retrieve.
        flow_ids
            One or more Flow uuids to which the Jobs to retrieve belong. Can contain db_ids and uuids.
        states
            One or more states of the Jobs.
        start_date
            Filter Jobs that were updated_on after this date.
            Should be in the machine local time zone. It will be converted to UTC.
        end_date
            Filter Jobs that were updated_on before this date.
            Should be in the machine local time zone. It will be converted to UTC.
        name
            Pattern matching the name of Job. Default is an exact match, but all
            conventions from python fnmatch can be used (e.g. *test*)
        metadata
            A dictionary of the values of the metadata to match. Should be an
            exact match for all the values provided.
        workers
            One or more worker names.
        custom_query
            A generic query. Keys must not overlap with other specified query options.
        raise_on_error
            If True raise in case of error on one job error and stop the loop.
            Otherwise, just log the error and proceed.
        wait
            In case the Flow or Jobs that need to be updated are locked,
            wait this time (in seconds) for the lock to be released.
            Raise an error if lock is not released.
        break_lock
            Forcibly break the lock on locked documents. Use with care and
            verify that the lock has been set by a process that is not running
            anymore. Doing otherwise will likely lead to inconsistencies in the DB.

        Returns
        -------
        list
            List of db_ids of the updated Jobs.
        """
        return self._many_jobs_action(
            method=self.resume_job,
            action_description="resuming",
            job_ids=job_ids,
            db_ids=db_ids,
            flow_ids=flow_ids,
            states=states,
            start_date=start_date,
            end_date=end_date,
            name=name,
            metadata=metadata,
            workers=workers,
            custom_query=custom_query,
            raise_on_error=raise_on_error,
            wait=wait,
            break_lock=break_lock,
        )

    def resume_job(
        self,
        job_id: str | None = None,
        db_id: str | None = None,
        job_index: int | None = None,
        wait: int | None = None,
        break_lock: bool = False,
    ) -> str:
        """
        Restart a single Jobs that was previously paused or stopped.
        Selected by db_id or uuid+index. Only one among db_id
        and job_id should be defined.

        Parameters
        ----------
        db_id
            The db_id of the Job.
        job_id
            The uuid of the Job.
        job_index
            The index of the Job. If None: the Job with the highest index.
        wait
            In case the Flow or Jobs that need to be updated are locked,
            wait this time (in seconds) for the lock to be released.
            Raise an error if lock is not released.
        break_lock
            Forcibly break the lock on locked documents. Use with care and
            verify that the lock has been set by a process that is not running
            anymore. Doing otherwise will likely lead to inconsistencies in the DB.

        Returns
        -------
        str
            The db_id of the updated Job.
        """
        job_lock_kwargs = dict(
            projection=["uuid", "index", "db_id", "state", "job.config", "parents"]
        )
        flow_lock_kwargs = dict(projection=["uuid"])
        with self.lock_job_flow(
            acceptable_states=RESUMABLE_STATES,
            job_id=job_id,
            db_id=db_id,
            job_index=job_index,
            wait=wait,
            break_lock=break_lock,
            job_lock_kwargs=job_lock_kwargs,
            flow_lock_kwargs=flow_lock_kwargs,
        ) as (job_lock, flow_lock):
            # lock_job_flow already checks that the locked document is not none, both for job and flow
            job_doc = job_lock.locked_document
            job_id = job_doc["uuid"]
            job_index = job_doc["index"]
            final_state = self._resume_job_locked(job_doc)

            updated_states = {job_id: {job_index: final_state}}
            self.update_flow_state(
                flow_uuid=flow_lock.locked_document["uuid"],
                updated_states=updated_states,
            )
            job_lock.update_on_release = {
                "$set": {
                    "state": final_state.value,
                    "updated_on": datetime.now(timezone.utc),
                }
            }
            return job_lock.locked_document["db_id"]

    def _resume_job_locked(self, job_doc) -> JobState:
        """
        Helper method for the logic of resuming a Job.
        Assumes the input is the dictionary representation of a JobDoc and that
        the Flow and Job has been locked.

        Parameters
        ----------
        job_doc
            Dictionary representing the JobDoc with the required elements presents.

        Returns
        -------
        JobState
            The final state that should be set to a Job.
        """
        on_missing = job_doc["job"]["config"]["on_missing_references"]
        allow_failed = on_missing != OnMissing.ERROR.value
        # in principle the lock on each of the parent jobs is not needed
        # since a parent Job cannot change to COMPLETED or FAILED while
        # the flow is locked
        for parent in self.jobs.find(
            {"uuid": {"$in": job_doc["parents"]}}, projection=["state"]
        ):
            parent_state = JobState(parent["state"])
            if parent_state != JobState.COMPLETED:
                if parent_state == JobState.FAILED and allow_failed:
                    continue
                final_state = JobState.WAITING
                break
        else:
            final_state = JobState.READY
        return final_state

    def resume_flow(
        self,
        job_id: str | None = None,
        db_id: str | None = None,
        flow_id: str | None = None,
        wait: int | None = None,
        break_lock: bool = False,
    ) -> int:
        """
        Resume a Flow by resuming all the STOPPED, USER_STOPPED and PAUSED Jobs
        in the Flow.

        Parameters
        ----------
        job_id
            The uuid of one of the Jobs of the Flow.
        db_id
            The db_id of one of the Jobs of the Flow.
        flow_id
            The uuid of the Flow.
        wait
            In case the Flow or Jobs that need to be updated are locked,
            wait this time (in seconds) for the lock to be released.
            Raise an error if lock is not released.
        break_lock
            Forcibly break the lock on locked documents. Use with care and
            verify that the lock has been set by a process that is not running
            anymore. Doing otherwise will likely lead to inconsistencies in the DB.

        Returns
        -------
        int
            The number of Jobs modified.
        """
        sleep = None
        if wait:
            sleep = 10
        flow_filter = self.generate_flow_id_query(
            job_id=job_id, db_id=db_id, flow_id=flow_id
        )
        with self.lock_flow(
            filter=flow_filter,
            sleep=sleep,
            max_wait=wait,
            get_locked_doc=True,
            break_lock=break_lock,
        ) as flow_lock:
            if not flow_lock.locked_document:
                if flow_lock.unavailable_document:
                    raise FlowLockedError.from_flow_doc(flow_lock.unavailable_document)
                raise FlowNotFoundError(
                    f"No Flow document matching criteria {flow_filter}"
                )
            flow_doc = FlowDoc.model_validate(flow_lock.locked_document)
            if flow_doc.state not in RESUMABLE_FLOW_STATES:
                raise ValueError(
                    f"Cannot resume a Flow in state {flow_doc.state.value}"
                )
            # loop over the STOPPED, USER_STOPPED and PAUSED jobs.
            # In principle there should be no ambiguity since in all the cases the Flow should be
            # locked. Still do not assume that at the end all the Jobs will not be stopped.
            jobs_filter = self._build_query_job(
                flow_ids=[flow_doc.uuid],
                states=RESUMABLE_STATES,
                job_ids=None,
                db_ids=None,
                locked=False,
                start_date=None,
                end_date=None,
                name=None,
                metadata=None,
                workers=None,
                custom_query=None,
            )
            job_db_ids_to_resume = [
                d["db_id"] for d in self.jobs.find(jobs_filter, projection=["db_id"])
            ]

            job_lock_projection = [
                "uuid",
                "index",
                "db_id",
                "state",
                "job.config",
                "parents",
            ]
            n_updated_jobs = 0
            for job_db_id in job_db_ids_to_resume:
                job_lock_filter = {"db_id": job_db_id}
                with self.lock_job(
                    filter=job_lock_filter,
                    break_lock=break_lock,
                    projection=job_lock_projection,
                    sleep=sleep,
                    max_wait=wait,
                    get_locked_doc=True,
                ) as job_lock:
                    job_doc_dict = job_lock.locked_document
                    if not job_doc_dict:
                        if job_lock.unavailable_document:
                            raise JobLockedError.from_job_doc(
                                job_lock.unavailable_document
                            )
                        raise ValueError(
                            f"No Job document matching criteria {job_lock_filter}"
                        )
                    # this should not happen, but handle the case to avoid inconsistencies
                    # no error is raised as the job should already be in the correct state
                    if JobState(job_doc_dict["state"]) not in RESUMABLE_STATES:
                        continue
                    final_state = self._resume_job_locked(job_doc_dict)
                    job_lock.update_on_release = {
                        "$set": {
                            "state": final_state.value,
                            "updated_on": datetime.now(timezone.utc),
                        }
                    }
                    n_updated_jobs += 1

            # no need for updated states, since all the Jobs have been already updated separately
            final_flow_state = self.update_flow_state(flow_uuid=flow_doc.uuid)
            if final_flow_state in [FlowState.PAUSED, FlowState.STOPPED]:
                logger.warning(
                    "The Flow was not fully resumed. Consider running resume again"
                )

            return n_updated_jobs

    def set_job_run_properties(
        self,
        worker: str | None = None,
        exec_config: str | ExecutionConfig | dict | None = None,
        resources: ResourcesType = None,
        priority: int | None = None,
        update: bool = True,
        job_ids: tuple[str, int] | list[tuple[str, int]] | None = None,
        db_ids: str | list[str] | None = None,
        flow_ids: str | list[str] | None = None,
        states: JobState | list[JobState] | None = None,
        start_date: datetime | None = None,
        end_date: datetime | None = None,
        name: str | None = None,
        metadata: dict | None = None,
        workers: str | list[str] | None = None,
        custom_query: dict | None = None,
        raise_on_error: bool = True,
    ) -> list[str]:
        """
        Set execution properties for selected Jobs:
        worker, exec_config and resources.

        Parameters
        ----------
        worker
            The name of the worker to set.
        exec_config
            The name of the exec_config to set or an explicit value of
            ExecutionConfig or dict.
        resources
            The resources to be set, as a dict, QResources, or QCloudResources instance.
        priority
            The priority of the Job.
        update
            If True, when setting exec_config and resources a passed dictionary
            will be used to update already existing values.
            If False it will replace the original values.
        job_ids
            One or more tuples, each containing the (uuid, index) pair of the
            Jobs to retrieve.
        db_ids
            One or more db_ids of the Jobs to retrieve.
        flow_ids
            One or more Flow uuids to which the Jobs to retrieve belong. Can contain db_ids and uuids.
        states
            One or more states of the Jobs.
        start_date
            Filter Jobs that were updated_on after this date.
            Should be in the machine local time zone. It will be converted to UTC.
        end_date
            Filter Jobs that were updated_on before this date.
            Should be in the machine local time zone. It will be converted to UTC.
        name
            Pattern matching the name of Job. Default is an exact match, but all
            conventions from python fnmatch can be used (e.g. *test*)
        metadata
            A dictionary of the values of the metadata to match. Should be an
            exact match for all the values provided.
        workers
            One or more worker names.
        custom_query
            A generic query. Keys must not overlap with other specified query options.
        raise_on_error
            If True raise in case of error on one job error and stop the loop.
            Otherwise, just log the error and proceed.

        Returns
        -------
        list
            List of db_ids of the updated Jobs.
        """
        # if only priority is changed, any state is acceptable
        if priority and not worker and not exec_config:
            acceptable_states = None
        else:
            acceptable_states = [
                JobState.READY,
                JobState.WAITING,
                JobState.COMPLETED,
                JobState.FAILED,
                JobState.PAUSED,
                JobState.REMOTE_ERROR,
                JobState.STOPPED,
                JobState.USER_STOPPED,
            ]

        set_dict: dict[str, Any] = {}
        if worker:
            if worker not in self.project.workers:
                raise ValueError(f"worker {worker} is not present in the project")
            set_dict["worker"] = worker

        if exec_config:
            if (
                isinstance(exec_config, str)
                and exec_config not in self.project.exec_config
            ):
                raise ValueError(
                    f"exec_config {exec_config} is not present in the project"
                )
            if isinstance(exec_config, ExecutionConfig):
                exec_config = exec_config.model_dump()

            if update and isinstance(exec_config, dict):
                # if the content is a string replace even if it is an update,
                # merging is meaningless
                cond = {
                    "$cond": {
                        "if": {"$eq": [{"$type": "$exec_config"}, "string"]},
                        "then": exec_config,
                        "else": {"$mergeObjects": ["$exec_config", exec_config]},
                    }
                }
                set_dict["exec_config"] = cond

            else:
                set_dict["exec_config"] = exec_config

        if resources:
            if not isinstance(resources, dict):
                resources = resources.as_dict()
                # if passing a QResources it is pointless to update
                # all the keywords will be overwritten and if the previous
                # value was a generic dictionary the merged dictionary will fail
                # almost surely lead to failures
                update = False
            if update:
                set_dict["resources"] = {"$mergeObjects": ["$resources", resources]}
            else:
                set_dict["resources"] = resources

        if priority is not None:
            set_dict["priority"] = priority

        return self._many_jobs_action(
            method=self.set_job_doc_properties,
            action_description="setting",
            job_ids=job_ids,
            db_ids=db_ids,
            flow_ids=flow_ids,
            states=states,
            start_date=start_date,
            end_date=end_date,
            name=name,
            metadata=metadata,
            workers=workers,
            custom_query=custom_query,
            raise_on_error=raise_on_error,
            values=set_dict,
            acceptable_states=acceptable_states,
            use_pipeline=update,
        )

    def get_flow_job_aggreg(
        self,
        query: dict | None = None,
        projection_flow: dict | None = None,
        projection_job: dict | None = None,
        sort: list[tuple] | None = None,
        jobs_sort: list[tuple] | None = None,
        limit: int = 0,
        skip: int = 0,
    ) -> list[dict]:
        """
        Retrieve data about Flows and all their Jobs through an aggregation.

        In the aggregation the list of Jobs are identified as `jobs_list`.

        If the query and the sort only involve fields of the Flow document,
        the filter, sort, skip and limit are applied before the $lookup, so
        that only the Jobs of the selected Flows are fetched. If they refer to
        `jobs_list`, they are applied after the $lookup, which can be much
        slower on large databases.

        All the Jobs of a Flow are added to a single document, so the aggregation
        fails if their size exceeds the maximum size of a MongoDB document (16 MB).

        Parameters
        ----------
        query
            A dictionary representing the filter.
        projection_flow
            Projection of the fields for the Flow document passed to the aggregation.
        projection_job
            Projection of the fields for the Job document used in the $lookup.
        sort
            A list of (key, direction) pairs specifying the sort order for this
            query. Follows pymongo conventions.
        jobs_sort
            A list of (key, direction) pairs specifying the sort order of the
            Jobs in `jobs_list`. Only used if projection_job is defined.
        limit
            Maximum number of entries to retrieve. 0 means no limit.
        skip
            The number of documents to omit (from the start of the result set).

        Returns
        -------
        list
            The list of dictionaries resulting from the query.
        """
        lookup: dict = {
            "from": self.jobs_collection,
            "localField": "jobs",
            "foreignField": "uuid",
            "as": "jobs_list",
        }
        project = dict(projection_flow) if projection_flow else None

        if projection_job:
            # insert the pipeline for the projection of the Job fields
            # to reduce the impact of the size of the documents.
            # This can help reducing the size of the fetched documents and
            # avoid exceeding the maximum size allowed. Adding the projection
            # in the general pipeline does not have the same effect.
            if jobs_sort:
                job_pipeline = [
                    {"$sort": dict(jobs_sort)},
                    {"$project": projection_job},
                ]
            else:
                job_pipeline = [{"$project": projection_job}]
            lookup["pipeline"] = job_pipeline
            # if the additional projection is set, the keys need to be specified
            # in that part of the pipeline as well.
            if project:
                for k in projection_job:
                    project[f"jobs_list.{k}"] = 1

        selection: list[dict] = []
        if query:
            selection.append({"$match": query})
        if sort:
            selection.append({"$sort": dict(sort)})
        if skip:
            selection.append({"$skip": skip})
        if limit:
            selection.append({"$limit": limit})

        project_stage = [{"$project": project}] if project else []
        if _references_field(selection, "jobs_list"):
            # the selection needs the Jobs: apply it after the $lookup.
            # The $match goes before the $project, as it may need fields
            # excluded by the projection.
            pipeline = [{"$lookup": lookup}]
            if query:
                pipeline.append(selection.pop(0))
            pipeline += project_stage + selection
        else:
            # MongoDB cannot move $sort, $skip and $limit before the $lookup
            # by itself if the $project refers to jobs_list. Put them first,
            # so that only the Jobs of the selected Flows are looked up.
            pipeline = [*selection, {"$lookup": lookup}, *project_stage]

        return list(self.flows.aggregate(pipeline))

    def get_flows_info(
        self,
        job_ids: str | list[str] | None = None,
        db_ids: str | list[str] | None = None,
        flow_ids: str | list[str] | None = None,
        states: FlowState | list[FlowState] | None = None,
        start_date: datetime | None = None,
        end_date: datetime | None = None,
        name: str | None = None,
        metadata: dict | None = None,
        locked: bool = False,
        sort: list[tuple] | None = None,
        jobs_sort: list[tuple] | None = None,
        limit: int = 0,
        skip: int = 0,
        with_jobs_info: bool | list = False,
        custom_query: dict | None = None,
    ) -> list[FlowInfo]:
        """
        Query for Flows based on standard parameters and return a list of FlowInfo.

        Parameters
        ----------
        job_ids
            One or more strings with uuids of Jobs belonging to the Flow.
        db_ids
            One or more db_ids of Jobs belonging to the Flow.
        flow_ids
            One or more Flow uuids.
        states
            One or more states of the Flow.
        start_date
            Filter Flows that were updated_on after this date.
            Should be in the machine local time zone. It will be converted to UTC.
        end_date
            Filter Flows that were updated_on before this date.
            Should be in the machine local time zone. It will be converted to UTC.
        name
            Pattern matching the name of Flow. Default is an exact match, but all
            conventions from python fnmatch can be used (e.g. *test*)
        metadata
            A dictionary of the values of the metadata to match. Should be an
            exact match for all the values provided.
        locked
            If True only locked Flows will be selected.
        sort
            A list of (key, direction) pairs specifying the sort order for this
            query. Follows pymongo conventions.
        jobs_sort
            A list of (key, direction) pairs specifying the sort order for the
            jobs of each Flow. Follows pymongo conventions.
        limit
            Maximum number of entries to retrieve. 0 means no limit.
        skip
            The number of documents to omit (from the start of the result set).
        with_jobs_info
            If True or a list, data is fetched from both the Flow collection and
            Job collection and JobInfo for each job will be created.
            If a list, it should contain additional properties to add to the job info.
            If False, only the Job information in the Flow document will be used.
            The Jobs are fetched with a separate query, so that there is no limit
            on the number of Jobs in a Flow. Only if the sort refers to the
            fields of the Jobs (as `jobs_list.<field>`) an aggregation is used,
            which fails if the Jobs of a Flow exceed the maximum size of a
            MongoDB document (about 30,000 Jobs).
        custom_query
            A generic query on the fields of the Flow document. Keys must not
            overlap with other specified query options.

        Returns
        -------
        list
            A list of FlowInfo.
        """
        query = self._build_query_flow(
            job_ids=job_ids,
            db_ids=db_ids,
            flow_ids=flow_ids,
            states=states,
            start_date=start_date,
            end_date=end_date,
            name=name,
            metadata=metadata,
            locked=locked,
            custom_query=custom_query,
        )

        # Only fetch the Jobs if more job details are needed.
        # The single flow document is enough for basic information
        if with_jobs_info is not False:
            if isinstance(with_jobs_info, bool):
                projection_job = {f: 1 for f in projection_flow_info_jobs}
            else:
                projection_job = {
                    f: 1 for f in projection_flow_info_jobs + with_jobs_info
                }

            if sort and _references_field(dict(sort), "jobs_list"):
                # sorting on the fields of the Jobs requires joining them to
                # the Flows. Subject to the size limit of the MongoDB documents.
                data = self.get_flow_job_aggreg(
                    query=query,
                    sort=sort,
                    jobs_sort=jobs_sort,
                    limit=limit,
                    skip=skip,
                    projection_flow={k: 1 for k in FlowDoc.model_fields},
                    projection_job=projection_job,
                )
            else:
                data = self._find_flows_with_jobs(
                    query=query,
                    projection_job=projection_job,
                    sort=sort,
                    jobs_sort=jobs_sort,
                    limit=limit,
                    skip=skip,
                )
        else:
            data = list(self.flows.find(query, sort=sort, limit=limit, skip=skip))

        return [FlowInfo.from_query_dict(d) for d in data]

    def _find_flows_with_jobs(
        self,
        query: dict,
        projection_job: dict,
        sort: list[tuple] | None = None,
        jobs_sort: list[tuple] | None = None,
        limit: int = 0,
        skip: int = 0,
    ) -> list[dict]:
        """
        Fetch the Flow documents and add the list of their Jobs.

        Equivalent to the output of `get_flow_job_aggreg`, but the Jobs are
        fetched with a separate query, instead of a $lookup. This avoids the
        limit on the size of a single document in an aggregation, that would
        be exceeded for Flows with a large number of Jobs.

        Parameters
        ----------
        query
            The filter for the Flow documents. Should only involve fields of
            the Flow document.
        projection_job
            Projection of the fields for the Job documents.
        sort
            A list of (key, direction) pairs specifying the sort order for the
            Flows. Follows pymongo conventions.
        jobs_sort
            A list of (key, direction) pairs specifying the sort order of the
            Jobs of each Flow.
        limit
            Maximum number of Flows to retrieve. 0 means no limit.
        skip
            The number of Flows to omit (from the start of the result set).

        Returns
        -------
        list
            The Flow documents, each with the list of its Jobs as `jobs_list`.
        """
        flows = list(self.flows.find(query, sort=sort, limit=limit, skip=skip))
        if not flows:
            return []

        jobs_by_flow: dict[str, list[dict]] = {f["uuid"]: [] for f in flows}
        # the hosts are needed to assign the Jobs to their Flow
        projection = dict(projection_job)
        projection["job.hosts"] = 1
        jobs = self.jobs.find(
            {"job.hosts": {"$in": list(jobs_by_flow)}},
            projection=projection,
            sort=jobs_sort,
        )
        for job in jobs:
            # the root Flow is the last of the hosts
            jobs_by_flow[job["job"]["hosts"][-1]].append(job)

        for flow in flows:
            flow["jobs_list"] = jobs_by_flow[flow["uuid"]]
        return flows

    def get_flows_uuids(
        self,
        job_ids: str | list[str] | None = None,
        db_ids: str | list[str] | None = None,
        flow_ids: str | list[str] | None = None,
        states: FlowState | list[FlowState] | None = None,
        start_date: datetime | None = None,
        end_date: datetime | None = None,
        name: str | None = None,
        metadata: dict | None = None,
        locked: bool = False,
        sort: list[tuple] | None = None,
        limit: int = 0,
        skip: int = 0,
        custom_query: dict | None = None,
    ) -> list[str]:
        """
        Query for Flows based on standard parameters and return a list of Flow uuids.

        Parameters
        ----------
        job_ids
            One or more strings with uuids of Jobs belonging to the Flow.
        db_ids
            One or more db_ids of Jobs belonging to the Flow.
        flow_ids
            One or more Flow uuids.
        states
            One or more states of the Flow.
        start_date
            Filter Flows that were updated_on after this date.
            Should be in the machine local time zone. It will be converted to UTC.
        end_date
            Filter Flows that were updated_on before this date.
            Should be in the machine local time zone. It will be converted to UTC.
        name
            Pattern matching the name of Flow. Default is an exact match, but all
            conventions from python fnmatch can be used (e.g. *test*)
        metadata
            A dictionary of the values of the metadata to match. Should be an
            exact match for all the values provided.
        locked
            If True only locked Flows will be selected.
        sort
            A list of (key, direction) pairs specifying the sort order for this
            query. Follows pymongo conventions.
        limit
            Maximum number of entries to retrieve. 0 means no limit.
        skip
            The number of documents to omit (from the start of the result set).
        custom_query
            A generic query on the fields of the Flow document. Keys must not
            overlap with other specified query options.

        Returns
        -------
        list
            A list of Flow uuids matching the criteria.
        """
        query = self._build_query_flow(
            job_ids=job_ids,
            db_ids=db_ids,
            flow_ids=flow_ids,
            states=states,
            start_date=start_date,
            end_date=end_date,
            name=name,
            metadata=metadata,
            locked=locked,
            custom_query=custom_query,
        )
        docs = self.flows.find(
            query,
            projection={"uuid": 1, "_id": 0},
            sort=sort,
            limit=limit,
            skip=skip,
        )
        return [doc["uuid"] for doc in docs]

    def get_flow_store(self, flow_id: str) -> str | None:
        """
        Fetch the name of the optional JobStore to store the outputs
        of a Flow, if defined.

        Parameters
        ----------
        flow_id
            The uuid of the Flow
        Returns
        -------
        str
            The name of one of the optional JobStores to be used.
            None if the default should be used.
        """
        out = self.flows.find_one({"uuid": flow_id}, projection=["jobstore"])
        if not out:
            raise FlowNotFoundError(f"No Flow matching id {flow_id}")
        return out.get("jobstore") or None

    def set_flow_store(
        self,
        store: str | None,
        db_id: str | None = None,
        job_id: str | None = None,
        flow_id: str | None = None,
    ) -> None:
        """
        Set the name of the optional JobStore to store the outputs
        of a Flow. If None the default JobStore will be used.
        Can be changed only for READY Flows.

        Parameters
        ----------
        store
            The name of one of the optional JobStores. If None sets to the
            default JobStore.
        db_id
            The db_id of one Job belonging to the Flow.
        job_id
            The uuid of one Job belonging to the Flow.
        flow_id
            The uuid of the Flow.

        """
        if store and store not in self.optional_jobstores:
            raise ValueError(f"Store {store} is not defined as an optional jobstore")

        filter_query = self.generate_flow_id_query(
            db_id=db_id, job_id=job_id, flow_id=flow_id
        )
        with self.lock_flow(
            filter=filter_query, get_locked_doc=True, projection=["state"]
        ) as flow_lock:
            if not flow_lock.locked_document:
                if flow_lock.unavailable_document:
                    raise FlowLockedError.from_flow_doc(flow_lock.unavailable_document)
                raise FlowNotFoundError(
                    f"No Flow document matching criteria {filter_query}"
                )
            if FlowState(flow_lock.locked_document["state"]) != FlowState.READY:
                raise RuntimeError("The JobStore can be set only for a READY Flow")
            flow_lock.update_on_release = {
                "$set": {
                    "jobstore": store,
                }
            }

    def delete_flows(
        self,
        flow_ids: str | list[str] | None = None,
        max_limit: int = 10,
        delete_output: bool = False,
        delete_files: bool = False,
        cancel_processes: bool = True,
        raise_on_error: bool = False,
        wait: int | None = None,
        break_lock: bool = False,
    ) -> list[str]:
        """
        Delete a list of Flows based on the flow uuids.

        Parameters
        ----------
        flow_ids
            One or more Flow uuids.
        max_limit
            The Flows will be deleted only if the total number is lower than the
            specified limit. 0 means no limit.
        delete_output
            If True also delete the associated output in the JobStore.
        delete_files
            If True also delete the files on the worker. The files are deleted
            after the Flows and their Jobs. A failure to delete them, e.g.
            because the worker cannot be reached, is logged and does not stop
            the deletion of the Flows.
        cancel_processes
            If True will attempt to delete the processes for SUBMITTED and RUNNING jobs.
            Failure to cancel will not stop the deletion of the Flow.
        raise_on_error
            If True raise in case of error on one job error and stop the loop.
            Otherwise, just log the error and proceed.
        wait
            In case the Flow that needs to be deleted is locked,
            wait this time (in seconds) for the lock to be released.
            Raise an error if lock is not released.
        break_lock
            Forcibly break the lock on locked documents. Use with care and
            verify that the lock has been set by a process that is not running
            anymore. Doing otherwise will likely lead to inconsistencies in the DB.
        Returns
        -------
        list
            List of uuids of the deleted Flows.
        """
        if isinstance(flow_ids, str):
            flow_ids = [flow_ids]

        if flow_ids is None:
            flow_ids = [f["uuid"] for f in self.flows.find({}, projection=["uuid"])]

        if max_limit != 0 and len(flow_ids) > max_limit:
            raise ValueError(
                f"Cannot delete {len(flow_ids)} Flows as they exceed the specified maximum "
                f"limit ({max_limit}). Increase the limit to delete the Flows."
            )
        deleted = []
        # Open the SharedHosts so that hosts will be shared for all the Flows
        with SharedHosts(self.project):
            for fid in flow_ids:
                try:
                    if self.delete_flow(
                        fid,
                        delete_output=delete_output,
                        delete_files=delete_files,
                        cancel_processes=cancel_processes,
                        wait=wait,
                        break_lock=break_lock,
                    ):
                        deleted.append(fid)
                except Exception:
                    if raise_on_error:
                        raise
                    logger.exception(f"Error while deleting Flow with id {fid}")

        return deleted

    def delete_flow(
        self,
        flow_id: str,
        delete_output: bool = False,
        delete_files: bool = False,
        cancel_processes: bool = True,
        wait: int | None = None,
        break_lock: bool = False,
    ) -> bool:
        """
        Delete a single Flow based on the uuid.

        Parameters
        ----------
        flow_id
            One Flow ids. Can be db_id or uuid.
        delete_output
            If True also delete the associated output in the JobStore.
        delete_files
            If True also delete the files on the worker. The files are deleted
            after the Flow and its Jobs. A failure to delete them, e.g. because
            the worker cannot be reached, is logged and does not stop the
            deletion of the Flow.
        cancel_processes
            If True will attempt to delete the processes for SUBMITTED and RUNNING jobs.
            Failure to cancel will not stop the deletion of the Flow.
        wait
            In case the Flow that needs to be deleted is locked,
            wait this time (in seconds) for the lock to be released.
            Raise an error if lock is not released.
        break_lock
            Forcibly break the lock on locked documents. Use with care and
            verify that the lock has been set by a process that is not running
            anymore. Doing otherwise will likely lead to inconsistencies in the DB.

        Returns
        -------
        bool
            True if the flow has been deleted.
        """
        sleep = None
        if wait:
            sleep = 10
        jobs_info: list[JobInfo] = []
        # Share the hosts between the cancellation of the processes and the
        # deletion of the files.
        with SharedHosts(self.project):
            # TODO locking the Flow prevents deleting it while one of its Jobs is
            # completing, and thus avoids that Jobs are dynamically created while
            # the Flow is being deleted.
            # To avoid any sort of concurrent action it may be necessary to lock all the
            # Jobs of the Flow. Consider doing this in the future.
            with self.lock_flow(
                filter={"uuid": flow_id},
                sleep=sleep,
                max_wait=wait,
                get_locked_doc=True,
                break_lock=break_lock,
            ) as flow_lock:
                if not flow_lock.locked_document:
                    if flow_lock.unavailable_document:
                        raise FlowLockedError.from_flow_doc(
                            flow_lock.unavailable_document
                        )
                    return False
                flow = flow_lock.locked_document

                job_ids = flow["jobs"]
                if delete_files or cancel_processes:
                    jobs_info = self.get_jobs_info(flow_ids=[flow_id])
                if delete_output:
                    jobstore = self.jobstore
                    if jobstore_name := flow.get("jobstore"):
                        jobstore = self.optional_jobstores[jobstore_name]
                    jobstore.remove_docs({"uuid": {"$in": job_ids}})
                if cancel_processes:
                    for ji in jobs_info:
                        # try cancelling the job submitted to the remote queue, if any
                        self._try_cancel_queue_process(
                            ji.model_dump(mode="python"),
                            context=f" while deleting Flow {flow_id}",
                        )

                self.jobs.delete_many({"uuid": {"$in": job_ids}})

                # Flow is deleted by the lock release
                flow_lock.delete_on_release = True

            # Delete the files last, after cancelling the queue processes and
            # once the Flow and its Jobs are deleted: a worker that cannot be
            # reached does not stop the deletion. Failures are logged.
            if delete_files:
                self.safe_delete_files(jobs_info)
        return True

    def unlock_jobs(
        self,
        job_ids: tuple[str, int] | list[tuple[str, int]] | None = None,
        db_ids: str | list[str] | None = None,
        flow_ids: str | list[str] | None = None,
        states: JobState | list[JobState] | None = None,
        start_date: datetime | None = None,
        end_date: datetime | None = None,
        name: str | None = None,
        metadata: dict | None = None,
        workers: str | list[str] | None = None,
    ) -> int:
        """
        Forcibly remove the lock on a locked Job document.
        This should be used only if a lock is a leftover of a process that is not
        running anymore. Doing otherwise may result in inconsistencies.

        Parameters
        ----------
        job_ids
            One or more tuples, each containing the (uuid, index) pair of the
            Jobs to retrieve.
        db_ids
            One or more db_ids of the Jobs to retrieve.
        flow_ids
            One or more Flow uuids to which the Jobs to retrieve belong. Can contain db_ids and uuids.
        states
            One or more states of the Jobs.
        start_date
            Filter Jobs that were updated_on after this date.
            Should be in the machine local time zone. It will be converted to UTC.
        end_date
            Filter Jobs that were updated_on before this date.
            Should be in the machine local time zone. It will be converted to UTC.
        name
            Pattern matching the name of Job. Default is an exact match, but all
            conventions from python fnmatch can be used (e.g. *test*)
        metadata
            A dictionary of the values of the metadata to match. Should be an
            exact match for all the values provided.
        workers
            One or more worker names.

        Returns
        -------
        int
            Number of modified Jobs.
        """
        query = self._build_query_job(
            job_ids=job_ids,
            db_ids=db_ids,
            flow_ids=flow_ids,
            states=states,
            start_date=start_date,
            end_date=end_date,
            locked=True,
            name=name,
            metadata=metadata,
            workers=workers,
            custom_query=None,
        )

        result = self.jobs.update_many(
            filter=query,
            update={"$set": {"lock_id": None, "lock_time": None}},
        )
        return result.modified_count

    def safe_delete_files(
        self, jobs_info: Sequence[JobInfo | dict]
    ) -> list[JobInfo | dict]:
        """
        Delete the files associated to the selected Jobs.

        Checks that the folder to be deleted contains the jfremote_in.json
        file to avoid mistakenly deleting other folders.

        The deletion is attempted for each Job independently: an error while
        deleting the files of a Job is logged, and the files of the other Jobs
        are still deleted. If the connection to a worker cannot be established,
        the files of all the Jobs on that worker are not deleted, without
        trying to connect again for each of them. The folder of each Job whose
        files could not be deleted is logged and, inside a
        `collect_delete_files_errors` block, added to its list.

        Parameters
        ----------
        jobs_info
            A list of JobInfo, or of dictionaries with at least the "run_dir"
            and "worker" keys, whose files should be deleted.

        Returns
        -------
        list
            The list of JobInfo whose files have been actually deleted.
        """
        deleted = []
        # the workers whose host could not be connected, with the error
        unreachable_workers: dict[str, Exception] = {}
        # the list of an active collect_delete_files_errors block, if any
        collected_errors = _delete_files_errors.get()

        with SharedHosts(self.project) as shared_hosts:
            for job_info in jobs_info:
                if isinstance(job_info, JobInfo):
                    run_dir = job_info.run_dir
                    worker = job_info.worker
                    db_id = job_info.db_id
                else:
                    run_dir = job_info["run_dir"]
                    worker = job_info["worker"]
                    db_id = job_info.get("db_id")
                if not run_dir:
                    continue
                job_desc = f"Job {db_id}" if db_id else "Job"
                if worker in unreachable_workers:
                    logger.warning(
                        f"The files of {job_desc} in {run_dir} were not deleted: "
                        f"the worker '{worker}' could not be reached."
                    )
                    if collected_errors is not None:
                        collected_errors.append(
                            (db_id, worker, run_dir, unreachable_workers[worker])
                        )
                    continue
                try:
                    backend = shared_hosts.get_transfer_backend(worker)
                except Exception as exc:
                    # the message of the connection error is explicit enough:
                    # do not log the traceback
                    unreachable_workers[worker] = exc
                    logger.warning(
                        f"The files of {job_desc} in {run_dir} were not deleted: "
                        f"{exc}. The files of the other Jobs on the worker "
                        f"'{worker}' will not be deleted either."
                    )
                    if collected_errors is not None:
                        collected_errors.append((db_id, worker, run_dir, exc))
                    continue
                try:
                    # raise on error, so that every failure has its exception.
                    # A folder that does not exist only returns False.
                    if safe_remove_job_files(
                        backend=backend, run_dir=run_dir, raise_on_error=True
                    ):
                        deleted.append(job_info)
                except Exception as exc:
                    # the reason of an UnsafeDeletionError is in its message
                    logger.warning(
                        f"The files of {job_desc} in {run_dir} on the worker "
                        f"'{worker}' were not deleted: {exc}",
                        exc_info=not isinstance(exc, UnsafeDeletionError),
                    )
                    if collected_errors is not None:
                        collected_errors.append((db_id, worker, run_dir, exc))
        return deleted

    def unlock_flows(
        self,
        job_ids: str | list[str] | None = None,
        db_ids: str | list[str] | None = None,
        flow_ids: str | list[str] | None = None,
        states: FlowState | list[FlowState] | None = None,
        start_date: datetime | None = None,
        end_date: datetime | None = None,
        name: str | None = None,
    ) -> int:
        """
        Forcibly remove the lock on a locked Flow document.
        This should be used only if a lock is a leftover of a process that is not
        running anymore. Doing otherwise may result in inconsistencies.

        Parameters
        ----------
        job_ids
            One or more strings with uuids of Jobs belonging to the Flow.
        db_ids
            One or more db_ids of Jobs belonging to the Flow.
        flow_ids
            One or more Flow uuids.
        states
            One or more states of the Flows.
        start_date
            Filter Flows that were updated_on after this date.
            Should be in the machine local time zone. It will be converted to UTC.
        end_date
            Filter Flows that were updated_on before this date.
            Should be in the machine local time zone. It will be converted to UTC.
        name
            Pattern matching the name of Flow. Default is an exact match, but all
            conventions from python fnmatch can be used (e.g. *test*)

        Returns
        -------
        int
            Number of modified Flows.
        """
        query = self._build_query_flow(
            job_ids=job_ids,
            db_ids=db_ids,
            flow_ids=flow_ids,
            states=states,
            start_date=start_date,
            end_date=end_date,
            locked=True,
            name=name,
            metadata=None,
        )

        result = self.flows.update_many(
            filter=query,
            update={"$set": {"lock_id": None, "lock_time": None}},
        )
        return result.modified_count

    def unlock_runner(self) -> tuple[int, int]:
        """
        Forcibly remove the lock on a locked Runner document.
        This should be used only if a lock is a leftover of a process that is not
        running anymore. Should also be done only when no daemon is running.
        Doing otherwise may result in inconsistencies.

        Returns
        -------
        tuple
            Number of runner documents and modified runner documents.
        """
        query = {"running_runner": {"$exists": True}}

        result = self.auxiliary.update_many(
            filter=query,
            update={"$set": {"lock_id": None, "lock_time": None}},
        )
        return result.matched_count, result.modified_count

    def reset(
        self,
        reset_output: bool = False,
        max_limit: int = 25,
        validation: str | None = None,
    ) -> bool:
        """
        Reset the content of the queue database and builds the indexes.
        Optionally deletes the content of the JobStore with the outputs.
        In this case all the data contained in the JobStore will be removed,
        not just those associated to the data in the queue.

        Notes
        -----
        This method will not check whether there is a daemon running.

        Parameters
        ----------
        reset_output
            If True also reset the JobStore containing the outputs.
        max_limit
            Maximum number of Flows present in the DB. If number is larger
            the database a validation should be passed. Set 0 for not limit.
            Setting max_limit to a large number or 0 will always lead to a
            reset of the DB without validation. Prefer setting the password
            to avoid unwanted deletions.
        validation
            A string representing today's date in the format YYYY-MM-DD.
            Required if the number of Flows to delete exceed max_limit.
        Returns
        -------
        bool
            True if the database was reset, False otherwise.
        """
        # TODO should it just delete docs related to job removed in the reset?
        # what if the outputs are in other stores? Should take those as well
        if max_limit:
            n_flows = self.flows.count_documents({})
            today = datetime.now().strftime("%Y-%m-%d")
            if n_flows >= max_limit and today != validation:
                logger.warning(
                    f"The database contains {n_flows} flows and will not be reset. "
                    "Pass today's date as `jf admin reset YYYY-MM-DD` to validate "
                    "the reset or change the max_limit value."
                )
                return False

        if reset_output:
            self.jobstore.remove_docs({})
            for opt_jobstore in self.optional_jobstores.values():
                opt_jobstore.remove_docs({})

        self.jobs.drop()
        self.flows.drop()
        self.auxiliary.drop()
        self.auxiliary.insert_one({"next_id": 1})
        self.auxiliary.insert_one({"running_runner": None})
        self.auxiliary.insert_one({"runner_pings": []})
        self.batches.drop()
        self.update_version_information()
        self.build_indexes(drop=True)

        # handle the case that self.project is None, since it is a possibility
        if self.project:
            for wname, worker_data in self.project.workers.items():
                try:
                    if worker_data.is_batch:
                        host = worker_data.get_host()
                        host.connect()
                        batch_manager = RemoteBatchManager(
                            host, worker_data.batch.jobs_handle_dir
                        )
                        if not batch_manager.cleanup():
                            logger.warning(
                                f"Could not cleanup the jobs_handle_dir for batch worker {wname}"
                            )
                except Exception:
                    logger.warning(
                        f"Error while cleaning up the jobs_handle_dir for worker {wname}",
                        exc_info=True,
                    )

        return True

    def build_indexes(
        self,
        background: bool = True,
        job_custom_indexes: list[str | list] | None = None,
        flow_custom_indexes: list[str | list] | None = None,
        drop: bool = False,
    ) -> None:
        """
        Build indexes in the database.

        Parameters
        ----------
        background
            If True, the indexes should be created in the background.
        job_custom_indexes
            List of custom indexes for the jobs collection. Each element is passed
            to pymongo's create_index, thus following those conventions.
        flow_custom_indexes
            List of custom indexes for the flows collection.
            Same as job_custom_indexes.
        drop
            If True all existing indexes in the collections will be dropped.
        """

        if drop:
            self.jobs.drop_indexes()
            self.flows.drop_indexes()
            self.auxiliary.drop_indexes()
            self.batches.drop_indexes()

        self.jobs.create_index("db_id", unique=True, background=background)
        self.jobs.create_index(
            [("uuid", pymongo.ASCENDING), ("index", pymongo.ASCENDING)],
            unique=True,
            background=background,
        )

        # No index on "uuid" alone: the compound (uuid, index) index above
        # serves the queries on uuid through its prefix.
        job_indexes = [
            "index",
            # serves the queries on updated_on alone through its prefix. With
            # state, the trends (count_states_by_update_time) are read from the
            # index alone, without the documents.
            [("updated_on", pymongo.ASCENDING), ("state", pymongo.ASCENDING)],
            "created_on",
            "job.name",
            "worker",
            # used to fetch the Jobs of a Flow (e.g. in update_flow_state)
            "job.hosts",
            [("priority", pymongo.DESCENDING)],
            # also serves the queries on state alone through its prefix, with
            # the same size as an index on state alone (retry_time_limit is
            # mostly null): no index on state alone.
            ["state", "remote.retry_time_limit"],
            # the Runner selects the next Job to check out or advance by state,
            # sorted by priority and creation: without this index all the Jobs
            # in those states are read and sorted at each selection.
            [
                ("state", pymongo.ASCENDING),
                ("priority", pymongo.DESCENDING),
                ("created_on", pymongo.ASCENDING),
            ],
        ]
        for job_index in job_indexes:
            self.jobs.create_index(job_index, background=background)

        if job_custom_indexes:
            for custom_index in job_custom_indexes:
                self.jobs.create_index(custom_index, background=background)

        self.flows.create_index("uuid", unique=True, background=background)
        flow_indexes = [
            "name",
            "state",
            # as for the Jobs: also serves the trends from the index alone
            [("updated_on", pymongo.ASCENDING), ("state", pymongo.ASCENDING)],
            "created_on",
            "ids",
            "jobs",
        ]

        for flow_index in flow_indexes:
            self.flows.create_index(flow_index, background=background)

        if flow_custom_indexes:
            for custom_index in flow_custom_indexes:
                self.flows.create_index(custom_index, background=background)

        # Here should there be an index on worker ?? in principle the batch unique id should be sufficient
        self.batches.create_index(
            [("batch_uid", 1)], unique=True, background=background
        )
        self.batches.create_index(
            [("batch_uid", 1), ("start_time", 1)], unique=True, background=background
        )
        self.batches.create_index(
            [("worker", 1), ("batch_state", 1)], background=background
        )
        self.batches.create_index([("worker", 1)], background=background)
        self.batches.create_index([("batch_state", 1)], background=background)
        self.batches.create_index([("updated_on", -1)], background=background)

        def create_jobstore_indices(jobstore: JobStore, name: str):
            # if the docs_store is a MongoStore with a collection, create a proper composed
            # index that is the most effective for retrieving outputs. Otherwise, create a simple
            # index based on the maggma interface for the two indexes separately.
            # In any case trap all exceptions, as this should not be a blocking point
            try:
                docs_store = jobstore.docs_store
                if hasattr(docs_store, "_collection"):
                    if drop:
                        docs_store._collection.drop_indexes()
                    docs_store._collection.create_index(
                        [("uuid", 1), ("index", -1)], background=background
                    )
                else:
                    docs_store.ensure_index("uuid")
                    docs_store.ensure_index("index")
            except Exception:
                logger.warning(
                    f"Could not create the index for the {name} JobStore", exc_info=True
                )
            # Use the standard interface to create an index for the additional stores
            for store_name, additional_store in jobstore.additional_stores.items():
                try:
                    additional_store.ensure_index("blob_uuid")
                except Exception:
                    logger.warning(
                        f"Could not create the blob_uuid index for additional store {store_name} in {name} Jobstore"
                    )

        create_jobstore_indices(self.jobstore, "default")
        for jobstore_name, jobstore in self.optional_jobstores.items():
            create_jobstore_indices(jobstore, jobstore_name)

    def create_indexes(
        self,
        indexes: list[str | list],
        collection: DbCollection = DbCollection.JOBS,
        unique: bool = False,
        background: bool = True,
    ) -> None:
        """
        Build the selected indexes

        Parameters
        ----------
        indexes
            List of indexes to be added to the collection. Each element is passed
            to pymongo's create_index, thus following those conventions.
        collection
            The collection where the index will be created.
        unique

        background
            If True, the indexes should be created in the background.
        """
        coll = self.get_collection(collection)
        for idx in indexes:
            coll.create_index(idx, background=background, unique=unique)

    def get_indexes(
        self, collection: DbCollection = DbCollection.JOBS
    ) -> dict[str, dict[str, Any]]:
        """
        Get the indexes present in a collection.

        Parameters
        ----------
        collection
            The collection whose indexes are listed.

        Returns
        -------
        dict
            A dictionary with the index names as keys and their information as
            values, as returned by pymongo's index_information. The "key"
            entry of each value contains the list of (field, direction) pairs.
        """
        return self.get_collection(collection).index_information()

    def get_collection(self, collection: DbCollection):
        """
        Return the internal collection corresponding to the selected DbCollection.

        Parameters
        ----------
        collection
            The collection selected.

        Returns
        -------
            The internal instance of the MongoDB collection.
        """
        return {
            DbCollection.JOBS: self.jobs,
            DbCollection.FLOWS: self.flows,
            DbCollection.AUX: self.auxiliary,
        }[collection]

    def compact(self) -> None:
        """Compact jobs and flows collections in MongoDB."""
        self.db.command({"compact": self.jobs_collection})
        self.db.command({"compact": self.flows_collection})

    def get_flow_info_by_flow_uuid(
        self, flow_uuid: str, projection: list | dict | None = None
    ):
        return self.flows.find_one({"uuid": flow_uuid}, projection=projection)

    def get_flow_info_by_job_uuid(
        self, job_uuid: str, projection: list | dict | None = None
    ):
        return self.flows.find_one({"jobs": job_uuid}, projection=projection)

    def get_job_info_by_job_uuid(
        self,
        job_uuid: str,
        job_index: int | str = "last",
        projection: list | dict | None = None,
    ):
        query: dict[str, Any] = {"uuid": job_uuid}
        sort = None
        if isinstance(job_index, int):
            query["index"] = job_index
        elif job_index == "last":
            sort = {"index": -1}
        else:
            raise ValueError(f"job_index value: {job_index} is not supported")
        return self.jobs.find_one(query, projection=projection, sort=sort)

    def get_job_info_by_pid(self, pid: int | str) -> JobInfo | None:
        """
        Retrieve job information by process ID (e.g., Slurm job ID).

        Args:
            pid (int): The process ID of the job in the queue system.

        Returns:
            JobInfo | None: Job information if found, None otherwise.
        """
        query = {"remote.process_id": str(pid)}
        jobs_info = self.get_jobs_info_query(query=query, limit=1)

        if jobs_info:
            return jobs_info[0]

        return None

    def get_job_doc(
        self,
        job_id: str | None = None,
        db_id: str | None = None,
        job_index: int | None = None,
    ) -> JobDoc | None:
        query, sort = self.generate_job_id_query(db_id, job_id, job_index)

        data = list(self.jobs.find(query, sort=sort, limit=1))
        if not data:
            return None

        return JobDoc.model_validate(data[0])

    def get_jobs(self, query, projection: list | dict | None = None):
        return list(self.jobs.find(query, projection=projection))

    def count_jobs(
        self,
        query: dict | None = None,
        job_ids: tuple[str, int] | list[tuple[str, int]] | None = None,
        db_ids: str | list[str] | None = None,
        flow_ids: str | list[str] | None = None,
        states: JobState | list[JobState] | None = None,
        locked: bool = False,
        start_date: datetime | None = None,
        end_date: datetime | None = None,
        name: str | None = None,
        metadata: dict | None = None,
        workers: str | list[str] | None = None,
        limit: int = 0,
        estimated: bool = False,
    ) -> int:
        """
        Count Jobs based on filters.

        Parameters
        ----------
        query
            A generic query.
        job_ids
            One or more tuples, each containing the (uuid, index) pair of the
            Jobs to retrieve.
        db_ids
            One or more db_ids of the Jobs to retrieve.
        flow_ids
            One or more Flow uuids to which the Jobs to retrieve belong. Can contain db_ids and uuids.
        states
            One or more states of the Jobs.
        locked
            If True only locked Jobs will be selected.
        start_date
            Filter Jobs that were updated_on after this date.
            Should be in the machine local time zone. It will be converted to UTC.
        end_date
            Filter Jobs that were updated_on before this date.
            Should be in the machine local time zone. It will be converted to UTC.
        name
            Pattern matching the name of Job. Default is an exact match, but all
            conventions from python fnmatch can be used (e.g. *test*)
        metadata
            A dictionary of the values of the metadata to match. Should be an
            exact match for all the values provided.
        workers
            One or more worker names.

        limit
            If larger than 0, stop counting when this number is reached, so that
            the returned value is at most limit. Can be much faster than a full
            count on large collections.
        estimated
            If True and no filter is applied, return the estimated number of
            documents from the collection metadata, instead of counting them.
            Much faster on large collections, but the value may be inaccurate,
            e.g. after an unclean shutdown of MongoDB. Ignored if any filter is
            applied.

        Returns
        -------
        int
            Number of Jobs matching the criteria.
        """
        full_query = self._build_query_job(
            job_ids=job_ids,
            db_ids=db_ids,
            flow_ids=flow_ids,
            states=states,
            locked=locked,
            start_date=start_date,
            end_date=end_date,
            name=name,
            metadata=metadata,
            workers=workers,
            custom_query=query,
        )
        return self._count_documents(
            self.jobs, full_query, limit=limit, estimated=estimated
        )

    def count_flows(
        self,
        query: dict | None = None,
        job_ids: str | list[str] | None = None,
        db_ids: str | list[str] | None = None,
        flow_ids: str | list[str] | None = None,
        states: FlowState | list[FlowState] | None = None,
        start_date: datetime | None = None,
        end_date: datetime | None = None,
        name: str | None = None,
        metadata: dict | None = None,
        locked: bool = False,
        limit: int = 0,
        estimated: bool = False,
    ) -> int:
        """
        Count flows based on filter parameters.

        Parameters
        ----------
        query
            A generic query on the fields of the Flow document. Keys must not
            overlap with other specified query options.
        job_ids
            One or more strings with uuids of Jobs belonging to the Flow.
        db_ids
            One or more db_ids of Jobs belonging to the Flow.
        flow_ids
            One or more Flow uuids.
        states
            One or more states of the Flows.
        start_date
            Filter Flows that were updated_on after this date.
            Should be in the machine local time zone. It will be converted to UTC.
        end_date
            Filter Flows that were updated_on before this date.
            Should be in the machine local time zone. It will be converted to UTC.
        name
            Pattern matching the name of Flow. Default is an exact match, but all
            conventions from python fnmatch can be used (e.g. *test*)
        metadata
            A dictionary of the values of the metadata to match. Should be an
            exact match for all the values provided.
        locked
            If True only locked Flows will be counted.

        limit
            If larger than 0, stop counting when this number is reached, so that
            the returned value is at most limit. Can be much faster than a full
            count on large collections.
        estimated
            If True and no filter is applied, return the estimated number of
            documents from the collection metadata, instead of counting them.
            Much faster on large collections, but the value may be inaccurate,
            e.g. after an unclean shutdown of MongoDB. Ignored if any filter is
            applied.

        Returns
        -------
        int
            Number of Flows matching the criteria.
        """
        full_query = self._build_query_flow(
            job_ids=job_ids,
            db_ids=db_ids,
            flow_ids=flow_ids,
            states=states,
            start_date=start_date,
            end_date=end_date,
            name=name,
            metadata=metadata,
            locked=locked,
            custom_query=query,
        )
        return self._count_documents(
            self.flows, full_query, limit=limit, estimated=estimated
        )

    @staticmethod
    def _count_documents(
        collection: Collection, query: dict, limit: int = 0, estimated: bool = False
    ) -> int:
        """
        Count the documents of a collection matching a query.

        Parameters
        ----------
        collection
            The collection where the documents are counted.
        query
            The filter for the documents.
        limit
            If larger than 0, the maximum number of documents counted.
        estimated
            If True and the query is empty, use the estimated number of documents
            from the collection metadata.

        Returns
        -------
        int
            The number of documents.
        """
        if estimated and not query:
            count = collection.estimated_document_count()
            return min(count, limit) if limit > 0 else count
        # count_documents adds a $limit stage if limit is passed, even if 0
        kwargs = {"limit": limit} if limit > 0 else {}
        return collection.count_documents(query, **kwargs)

    def count_jobs_states(
        self, states: list[JobState], worker: str | None = None
    ) -> dict[JobState, int]:
        """
        Count the number of jobs in each of the given states.

        Parameters
        ----------
        states
            List of JobState to count.
        worker
            Name of the worker

        Returns
        -------
        dict[JobState, int]
            A dictionary with the count of jobs in each state.
        """
        query: dict[str, Any] = {"state": {"$in": [s.value for s in states]}}
        if worker:
            query["worker"] = worker
        pipeline = [
            {"$match": query},
            {"$group": {"_id": "$state", "count": {"$sum": 1}}},
        ]
        result = self.jobs.aggregate(pipeline) or []
        out = {}
        for r in result:
            out[JobState(r["_id"])] = r["count"]

        for state in states:
            out[state] = out.get(state, 0)

        return out

    def count_jobs_states_per_worker(
        self, states: list[JobState]
    ) -> dict[str, dict[JobState, int]]:
        """
        Count the number of jobs in each of the given states, for each worker.

        A single query reads the jobs in the given states once, whatever the
        number of workers. This is faster than calling ``count_jobs_states``
        or ``count_jobs`` for each worker. Pass only the states needed.

        Parameters
        ----------
        states
            List of JobState to count.

        Returns
        -------
        dict[str, dict[JobState, int]]
            For each worker with at least one job in the given states, the
            number of its jobs in each of them, 0 included. Jobs without a
            worker are not counted.
        """
        pipeline = [
            {"$match": {"state": {"$in": [s.value for s in states]}}},
            {
                "$group": {
                    "_id": {"worker": "$worker", "state": "$state"},
                    "count": {"$sum": 1},
                }
            },
        ]
        out: dict[str, dict[JobState, int]] = {}
        for r in self.jobs.aggregate(pipeline):
            worker = r["_id"].get("worker")
            if worker is None:
                continue
            worker_counts = out.setdefault(worker, dict.fromkeys(states, 0))
            worker_counts[JobState(r["_id"]["state"])] = r["count"]

        return out

    def count_flows_states(self, states: list[FlowState]) -> dict[FlowState, int]:
        """
        Count the number of flows in each of the given states.

        Parameters
        ----------
        states
            List of FlowState to count.

        Returns
        -------
        dict[FlowState, int]
            A dictionary with the count of flows in each state.
        """
        pipeline = [
            {"$match": {"state": {"$in": [s.value for s in states]}}},
            {"$group": {"_id": "$state", "count": {"$sum": 1}}},
        ]
        result = self.flows.aggregate(pipeline) or []
        out = {}
        for r in result:
            out[FlowState(r["_id"])] = r["count"]

        for state in states:
            out[state] = out.get(state, 0)

        return out

    def get_assigned_workers(self) -> list[str]:
        """
        Get the names of the workers assigned to the Jobs in the database.

        Can include workers that are no longer defined in the project
        configuration, but are still assigned to existing Jobs.

        Returns
        -------
        list[str]
            The sorted list of the distinct worker names.
        """
        return sorted(w for w in self.jobs.distinct("worker") if w is not None)

    def count_states_by_update_time(
        self,
        states: Sequence[JobState | FlowState],
        bounds: Sequence[datetime],
    ) -> list[dict[JobState | FlowState, int]]:
        """
        Count the Jobs or Flows in each state, by the time of their last update.

        Parameters
        ----------
        states
            The states to count. JobStates count the Jobs, FlowStates count the
            Flows: the two cannot be mixed.
        bounds
            Increasing times: interval i holds the Jobs or Flows whose
            ``updated_on`` is from bounds[i] (included) to bounds[i + 1]
            (excluded). A naive datetime is taken as local time, as for the
            ``start_date`` and ``end_date`` filters. See ``get_trend_bounds`` in
            ``jobflow_remote.utils.data`` for the bounds of the usual intervals.

        Returns
        -------
        list[dict[JobState | FlowState, int]]
            For each of the len(bounds) - 1 intervals, in order, the number of
            Jobs or Flows in each of the states, 0 included.
        """
        if all(isinstance(s, JobState) for s in states):
            collection = self.jobs
        elif all(isinstance(s, FlowState) for s in states):
            collection = self.flows
        else:
            raise TypeError(f"Wrong type of state passed: {states}")

        utc_bounds = [bound.astimezone(timezone.utc) for bound in bounds]
        if len(utc_bounds) < 2:
            raise ValueError("At least two bounds are needed")
        if any(b1 >= b2 for b1, b2 in pairwise(utc_bounds)):
            raise ValueError("The bounds should be strictly increasing")

        pipeline = [
            {
                "$match": {
                    "updated_on": {"$gte": utc_bounds[0], "$lt": utc_bounds[-1]},
                    "state": {"$in": [state.value for state in states]},
                }
            },
            {
                # grouped by the index of the interval containing updated_on.
                # Empty intervals are not returned.
                "$group": {
                    "_id": _get_interval_index_expression(
                        utc_bounds, 0, len(utc_bounds) - 1
                    ),
                    **{
                        state.value: {
                            "$sum": {"$cond": [{"$eq": ["$state", state.value]}, 1, 0]}
                        }
                        for state in states
                    },
                }
            },
        ]

        counts = [dict.fromkeys(states, 0) for _ in range(len(utc_bounds) - 1)]
        for doc in collection.aggregate(pipeline):
            counts[doc["_id"]] = {state: doc[state.value] for state in states}
        return counts

    def get_trends(
        self,
        states: Sequence[JobState | FlowState],
        interval: str = "days",
        num_intervals: int | None = None,
        interval_timezone: str = "UTC",
        now: datetime | None = None,
    ) -> dict[str, dict[JobState | FlowState, int]]:
        """
        Count the Jobs or Flows in each state, by the interval of their last update.

        The intervals are the latest hours, days, weeks, months or years in the
        time zone, following its rules date by date (e.g. for daylight saving
        time). See ``get_trend_bounds`` in ``jobflow_remote.utils.data``.

        Parameters
        ----------
        states
            A list of JobStates or FlowStates to be considered in the trend.
        interval
            One of 'hours', 'days', 'weeks', 'months', or 'years' to define the grouping period.
        num_intervals
            The number of intervals to consider, the last one containing now.
            If not provided, it will be set to a default value based on the
            interval.
        interval_timezone
            The time zone of the intervals, as accepted by dateutil's ``gettz``:
            e.g. a name ("Europe/Rome") or an abbreviation of the time zone of
            the local machine ("CET").
        now
            The reference time, in the last interval. A naive datetime is taken
            as local time. If None, the current time.

        Returns
        -------
        dict[str, dict[JobState | FlowState, int]]
            A dictionary with the start of each interval in the time zone as key,
            in chronological order: "%Y-%m-%d %H" for hours, "%Y-%m-%d" for days,
            the ISO year and week for weeks (e.g. "2026-05"), "%Y-%m" for months
            and "%Y" for years. The values are dictionaries with the state as key and
            the number of Jobs or Flows in that state as value. On the night
            when the clocks go back, the two hours with the same label are
            counted together, so there is one interval less.
        """
        default_num_intervals = {
            "hours": 12,
            "days": 7,
            "weeks": 4,
            "months": 12,
            "years": 3,
        }
        if interval not in default_num_intervals:
            raise ValueError(
                f"Unknown interval {interval!r}. Use one of: {', '.join(default_num_intervals)}"
            )
        num_intervals = num_intervals or default_num_intervals[interval]

        bounds = get_trend_bounds(
            interval=interval,
            num_intervals=num_intervals,
            interval_timezone=interval_timezone,
            now=now,
        )
        counts = self.count_states_by_update_time(states=states, bounds=bounds)

        label_formats = {
            "hours": "%Y-%m-%d %H",
            "days": "%Y-%m-%d",
            "months": "%Y-%m",
            "years": "%Y",
        }
        tz = gettz(interval_timezone)
        result_dict: dict[str, dict[JobState | FlowState, int]] = {}
        for start, interval_counts in zip(bounds[:-1], counts, strict=True):
            local_start = start.astimezone(tz)
            if interval == "weeks":
                iso_year, iso_week, _ = local_start.isocalendar()
                label = f"{iso_year}-{iso_week:02d}"
            else:
                label = local_start.strftime(label_formats[interval])
            if label in result_dict:
                # the hour repeated when the clocks go back
                for state, count in interval_counts.items():
                    result_dict[label][state] += count
            else:
                result_dict[label] = interval_counts

        return result_dict

    def get_jobs_info_by_flow_uuid(
        self, flow_uuid, projection: list | dict | None = None
    ):
        query = {"job.hosts": flow_uuid}
        return list(self.jobs.find(query, projection=projection))

    def add_flow(
        self,
        flow: jobflow.Flow | jobflow.Job | list[jobflow.Job],
        worker: str,
        allow_external_references: bool = False,
        exec_config: ExecutionConfig | None = None,
        resources: ResourcesType = None,
        priority: int = 0,
        jobstore: str | None = None,
    ) -> list[str]:
        from jobflow.core.flow import get_flow

        flow = get_flow(flow, allow_external_references=allow_external_references)

        jobs_list = list(flow.iterflow())
        job_dicts = []
        n_jobs = len(jobs_list)

        doc_next_id = self.auxiliary.find_one_and_update(
            {"next_id": {"$exists": True}}, {"$inc": {"next_id": n_jobs}}
        )
        if doc_next_id is None:
            raise ValueError(
                "It seems that the database has not been initialised. If that is the"
                " case run `jf admin reset` or use the reset() method of JobController"
            )
        first_id = doc_next_id["next_id"]
        db_ids = []
        for (job, parents), db_id_int in zip(
            jobs_list, range(first_id, first_id + n_jobs), strict=True
        ):
            prefix = self.project.queue.db_id_prefix or ""
            db_id = f"{prefix}{db_id_int}"
            db_ids.append(db_id)
            job_dicts.append(
                get_initial_job_doc_dict(
                    job,
                    parents,
                    db_id,
                    worker=worker,
                    exec_config=exec_config,
                    resources=resources,
                    priority=priority,
                )
            )

        flow_doc = get_initial_flow_doc_dict(flow, job_dicts, jobstore=jobstore)

        # inserting first the flow document and, iteratively, all the jobs
        # should not lead to inconsistencies in the states, even if one of
        # the jobs is checked out in the meanwhile. The opposite could lead
        # to errors.
        try:
            self.flows.insert_one(flow_doc)
            self.jobs.insert_many(job_dicts)
        except pymongo.errors.DuplicateKeyError as exc:
            # note that if the same Flow is inserted twice, the error will happen
            # during the insert_one(flow_doc), so no inconsistency will be left in
            # the DB. Since jobflow prevents the same job to belong to two different
            # Flows, the only apparently reasonable case where the flow uuid is
            # different but a job has a duplicated uuid is a random clash between
            # two generated uuid, which should have a negligible probability of
            # occurring. If a problem shows up a solution might be enclosing the
            # previous two operations in a transaction.
            raise ValueError(
                "A duplicate key error happened while inserting the flow. Check "
                "that you are not trying to submit the same flow multiple times."
            ) from exc

        logger.info(f"Added flow ({flow.uuid}) with jobs: {flow.job_uuids}")

        return db_ids

    def _append_flow(
        self,
        job_doc: dict,
        flow_dict: dict,
        new_flow_dict: dict,
        worker: str,
        response_type: DynamicResponseType,
        exec_config: ExecutionConfig | None = None,
        resources: ResourcesType = None,
        priority: int = 0,
        stopped: bool = False,
    ) -> None:
        """
        Append a new Flow to an existing one as a child of a specific Job.

        Parameters
        ----------
        job_doc
            The dictionary representation of the JobDoc of the Job to which
             the new Flow will be appended.
        flow_dict
            The dictionary of the original Flow.
        new_flow_dict
            The dictionary of the new Flow.
        worker
            The default worker applied to the newly created Jobs, if not
            overridden by specific Job configurations.
        response_type
            Type or response.
        exec_config
            ExecConfig inherited from the generating Job, if not overridden
            by specific Job updates.
        resources
            Resources inherited from the generating Job, if not overridden
            by specific Job updates.
        priority
            Priority inherited from the generating Job.
        stopped
            If True the generated Jobs will be set in the STOPPED state.
        """
        from jobflow import Flow, Job

        decoder = MontyDecoder()

        def deserialize_partial_flow(in_dict: dict):
            """
            Recursively deserialize a Flow dictionary, avoiding the deserialization
            of all the elements that may require external packages.
            """
            if in_dict.get("@class") == "Flow":
                jobs = [deserialize_partial_flow(d) for d in in_dict.get("jobs")]
                flow_init = {
                    k: v
                    for k, v in in_dict.items()
                    if k not in ("@module", "@class", "@version", "job")
                }
                flow_init["jobs"] = jobs
                return Flow(**flow_init)
            # if it is not a Flow, should be a Job
            job_init = {
                k: v
                for k, v in in_dict.items()
                if k not in ("@module", "@class", "@version")
            }
            job_init["config"] = decoder.process_decoded(job_init["config"])
            return Job(**job_init)

        # It is sure that the new_flow_dict is a serialized Flow (and not Job
        # or list[Job]), because the get_flow has already been applied at run
        # time, during the remote execution.
        # Recursive deserialize the Flow without deserializing function and
        # arguments to take advantage of standard Flow/Job methods.
        new_flow = deserialize_partial_flow(new_flow_dict)

        # get job parents. Job parents are identified only by their uuid.
        if response_type == DynamicResponseType.REPLACE:
            job_parents = job_doc["parents"]
        else:
            job_parents = [job_doc["uuid"]]

        # add new jobs to flow
        flow_dict = dict(flow_dict)
        flow_updates: dict[str, dict[str, Any]] = {
            "$addToSet": {"jobs": {"$each": new_flow.job_uuids}},
            "$push": {},
        }

        # add new jobs
        jobs_list = list(new_flow.iterflow())
        n_new_jobs = len(jobs_list)
        first_id = self.auxiliary.find_one_and_update(
            {"next_id": {"$exists": True}}, {"$inc": {"next_id": n_new_jobs}}
        )["next_id"]
        job_dicts = []
        flow_updates["$set"] = {}
        ids_to_push = []
        for (job, parents), db_id_int in zip(
            jobs_list, range(first_id, first_id + n_new_jobs), strict=True
        ):
            prefix = self.project.queue.db_id_prefix or ""
            db_id = f"{prefix}{db_id_int}"
            # inherit the parents of the job to which we are appending
            parents = parents if parents else job_parents  # noqa: PLW2901
            init_job_doc = get_initial_job_doc_dict(
                job,
                parents,
                db_id,
                worker=worker,
                exec_config=exec_config,
                resources=resources,
                priority=priority,
            )
            if stopped:
                init_job_doc["state"] = JobState.STOPPED.value
            job_dicts.append(init_job_doc)
            flow_updates["$set"][f"parents.{job.uuid}.{job.index}"] = parents
            ids_to_push.append((job_dicts[-1]["db_id"], job.uuid, job.index))
        flow_updates["$push"]["ids"] = {"$each": ids_to_push}

        if response_type == DynamicResponseType.DETOUR:
            # if detour, update the parents of the child jobs
            leaf_uuids = [v for v, d in new_flow.graph.out_degree() if d == 0]
            self.jobs.update_many(
                {"parents": job_doc["uuid"]},
                {"$push": {"parents": {"$each": leaf_uuids}}},
            )

        # flow_dict["updated_on"] = datetime.now(timezone.utc)
        flow_updates["$set"]["updated_on"] = datetime.now(timezone.utc)

        # TODO, this could be replaced by the actual change, instead of the replace
        self.flows.update_one({"uuid": flow_dict["uuid"]}, flow_updates)
        self.jobs.insert_many(job_dicts)

        logger.info(f"Appended flow ({new_flow.uuid}) with jobs: {new_flow.job_uuids}")

    def checkout_job(
        self,
        query=None,
        flow_uuid: str = None,
        sort: list[tuple[str, int]] | None = None,
    ) -> tuple[str, int] | None:
        """
        Check out one job.

        Set the job state from READY to CHECKED_OUT with an atomic update.
        Flow state is also updated if needed.

        NB: flow is not locked during the checkout at any time.
        Does not require lock of the Job document.
        """
        # comment on locking: lock during check out may serve two purposes:
        # 1) update the state of the Flow object. With the conditional set
        #    this should be fine even without locking
        # 2) to prevent checking out jobs while other processes may be working
        #    on the same flow. (e.g. while rerunning a parent of a READY child,
        #    it would be necessary that the job is not started in the meanwhile).
        #    Without a full Flow lock this case may show up.
        # For the time being do not lock the flow and check if issues are arising.

        query = {} if query is None else dict(query)
        query.update({"state": JobState.READY.value})

        if flow_uuid is not None:
            # if flow uuid provided, only include job ids in that flow
            flow_out = self.get_flow_info_by_flow_uuid(flow_uuid, ["jobs"])
            if not flow_out:
                return None
            job_uuids = flow_out["jobs"]
            query["uuid"] = {"$in": job_uuids}

        if sort is None:
            sort = [("priority", pymongo.DESCENDING), ("created_on", pymongo.ASCENDING)]

        result = self.jobs.find_one_and_update(
            query,
            {
                "$set": {
                    "state": JobState.CHECKED_OUT.value,
                    "updated_on": datetime.now(timezone.utc),
                }
            },
            projection=["uuid", "index"],
            sort=sort,
            # return_document=ReturnDocument.AFTER,
        )

        if not result:
            return None

        reserved_uuid = result["uuid"]
        reserved_index = result["index"]

        # update flow state. If it is READY switch its state, otherwise no change
        # to the state. The operation is atomic.
        # Filtering on the index is not needed
        state_cond = {
            "$cond": {
                "if": {"$eq": ["$state", "READY"]},
                "then": "RUNNING",
                "else": "$state",
            }
        }
        updated_cond = {
            "$cond": {
                "if": {"$eq": ["$state", "READY"]},
                "then": datetime.now(timezone.utc),
                "else": "$updated_on",
            }
        }
        self.flows.find_one_and_update(
            {"jobs": reserved_uuid},
            [{"$set": {"state": state_cond, "updated_on": updated_cond}}],
        )

        return reserved_uuid, reserved_index

    def complete_job(
        self, job_doc: dict, local_path: Path | str, store: JobStore
    ) -> bool:
        # Don't sleep if the flow is locked. Only the Runner should call this,
        # and it will handle the fact of having a locked Flow.
        # Lock before reading the data. locks the Flow for a longer time, but
        # avoids parsing (potentially large) files to discover that the flow is
        # already locked.
        with self.lock_flow(
            filter={"jobs": job_doc["uuid"]}, get_locked_doc=True
        ) as flow_lock:
            if flow_lock.locked_document:
                local_path = Path(local_path)
                out_path = local_path / OUT_FILENAME
                host_flow_id = job_doc["job"]["hosts"][-1]
                # This check needs to be present because if the worker is "local"
                # the download phase is skipped and the check is not done earlier.
                if not out_path.exists():
                    msg = (
                        f"The output file {OUT_FILENAME} was not present in the download "
                        f"folder {local_path} and it is required to complete the job"
                    )
                    self.checkin_job(
                        job_doc, flow_lock.locked_document, response=None, error=msg
                    )
                    self.update_flow_state(host_flow_id)
                    return True

                # do not deserialize the response or stored data, saves time and
                # avoids the need for packages to be installed.
                out = loadfn(out_path, cls=None)
                decoder = MontyDecoder()
                doc_update = {"start_time": decoder.process_decoded(out["start_time"])}
                # update the time of the JobDoc, will be used in the checking
                end_time = decoder.process_decoded(out.get("end_time"))
                if end_time:
                    doc_update["end_time"] = end_time

                error = out.get("error")
                if error:
                    self.checkin_job(
                        job_doc,
                        flow_lock.locked_document,
                        response=None,
                        error=error,
                        doc_update=doc_update,
                    )
                    self.update_flow_state(host_flow_id)
                    return True

                response = out.get("response")
                if not response:
                    msg = (
                        f"The output file {OUT_FILENAME} was downloaded, but it does "
                        "not contain the response. The job was likely killed "
                        "before completing"
                    )
                    self.checkin_job(
                        job_doc,
                        flow_lock.locked_document,
                        response=None,
                        error=msg,
                        doc_update=doc_update,
                    )
                    self.update_flow_state(host_flow_id)
                    return True

                # Files associated with the store may not have been downloaded.
                # First check if they exist and then try to get the store
                required_store_files = get_remote_store_filenames(
                    store, config_dict=self.project.remote_jobstore
                )
                for store_file in required_store_files:
                    if not (local_path / store_file).exists():
                        msg = (
                            "No explicit error raised during the remote execution, but the output "
                            f"store file {store_file} is missing in the downloaded folder {local_path}. "
                            "The file was probably not created in the remote folder during the "
                            "execution but is needed to proceed."
                        )
                        self.checkin_job(
                            job_doc,
                            flow_lock.locked_document,
                            response=None,
                            error=msg,
                            doc_update=doc_update,
                        )
                        self.update_flow_state(host_flow_id)
                        return True

                remote_store = get_remote_store(
                    store, local_path, self.project.remote_jobstore
                )

                update_store(store, remote_store, job_doc["db_id"])

                self.checkin_job(
                    job_doc,
                    flow_lock.locked_document,
                    response=response,
                    doc_update=doc_update,
                )
                self.update_flow_state(host_flow_id)
                return True
            if flow_lock.unavailable_document:
                # raising the error if the lock could not be acquired leaves
                # the caller handle the issue. In general, it should be the
                # runner, that will retry at a later time.
                raise FlowLockedError.from_flow_doc(
                    flow_lock.unavailable_document, "Could not complete the job"
                )

        return False

    def checkin_job(
        self,
        job_doc: dict,
        flow_dict: dict,
        response: dict | None,
        error: str | None = None,
        doc_update: dict | None = None,
    ):
        stored_data = None
        queue_out = None
        queue_err = None
        if response is None:
            # set queue_out and queue_err here in case of failure
            queue_out, queue_err = self._get_downloaded_queue_files(job_doc)
            new_state = JobState.FAILED.value
        # handle response
        else:
            new_state = JobState.COMPLETED.value
            stop_generated = response["stop_children"] or response["stop_jobflow"]
            if response["replace"] is not None:
                self._append_flow(
                    job_doc,
                    flow_dict,
                    response["replace"],
                    response_type=DynamicResponseType.REPLACE,
                    worker=job_doc["worker"],
                    exec_config=job_doc["exec_config"],
                    resources=job_doc["resources"],
                    priority=job_doc["priority"],
                    stopped=stop_generated,
                )

            if response["addition"] is not None:
                self._append_flow(
                    job_doc,
                    flow_dict,
                    response["addition"],
                    response_type=DynamicResponseType.ADDITION,
                    worker=job_doc["worker"],
                    exec_config=job_doc["exec_config"],
                    resources=job_doc["resources"],
                    priority=job_doc["priority"],
                    stopped=stop_generated,
                )

            if response["detour"] is not None:
                self._append_flow(
                    job_doc,
                    flow_dict,
                    response["detour"],
                    response_type=DynamicResponseType.DETOUR,
                    worker=job_doc["worker"],
                    exec_config=job_doc["exec_config"],
                    resources=job_doc["resources"],
                    priority=job_doc["priority"],
                    stopped=stop_generated,
                )

            if response["stored_data"] is not None:
                stored_data = response["stored_data"]

            if response["stop_children"]:
                self.stop_children(job_doc["uuid"])

            if response["stop_jobflow"]:
                self.stop_jobflow(job_uuid=job_doc["uuid"])

        if not doc_update:
            doc_update = {}
        doc_update.update(
            {
                "state": new_state,
                "stored_data": stored_data,
                "error": error,
                "remote.queue_out": queue_out,
                "remote.queue_err": queue_err,
            }
        )

        result = self.jobs.update_one(
            {"uuid": job_doc["uuid"], "index": job_doc["index"]}, {"$set": doc_update}
        )
        if result.modified_count == 0:
            raise RuntimeError(
                f"The job {job_doc['uuid']} index {job_doc['index']} has not been updated in the database"
            )

        # TODO it should be fine to replace this query by constructing the list of
        # job uuids from the original + those added. Should be verified.
        job_uuids = self.get_flow_info_by_job_uuid(job_doc["uuid"], ["jobs"])["jobs"]
        return len(self.refresh_children(job_uuids)) + 1

    # TODO should this refresh all the kind of states? Or just set to ready?
    def refresh_children(self, job_uuids: list[str]) -> list[str]:
        """
        Set the state of Jobs children to READY following the completion of a Job.

        Parameters
        ----------
        job_uuids
            List of Jobs uuids belonging to a Flow.

        Returns
        -------
            List of db_ids of modified Jobs.
        """
        # go through and look for jobs whose state we can update to ready.
        # Need to ensure that all parent uuids with all indices are completed
        # first find state of all jobs; ensure larger indices are returned last.
        flow_jobs = self.jobs.find(
            {"uuid": {"$in": job_uuids}},
            sort=[("index", 1)],
            projection=["uuid", "index", "parents", "state", "job.config", "db_id"],
        )
        # the mapping only contains jobs with the larger index
        jobs_mapping = {j["uuid"]: j for j in flow_jobs}

        # Now find jobs that are queued and whose parents are all completed
        # (or allowed to fail) and ready them. Assume that none of the children
        # can be in a running state and thus no need to lock them.
        to_ready = []
        for job in jobs_mapping.values():
            allowed_states = [JobState.COMPLETED.value]
            on_missing_ref = (
                job.get("job", {}).get("config", {}).get("on_missing_references", None)
            )
            if on_missing_ref in (
                jobflow.OnMissing.NONE.value,
                jobflow.OnMissing.PASS.value,
            ):
                allowed_states.extend(
                    (JobState.FAILED.value, JobState.USER_STOPPED.value)
                )
            if job["state"] == JobState.WAITING.value and all(
                jobs_mapping[p]["state"] in allowed_states for p in job["parents"]
            ):
                # Use the db_id to identify the children, since the uuid alone is not
                # enough in some cases.
                to_ready.append(job["db_id"])

        # Here it is assuming that there will be only one job with each uuid, as
        # it should be when switching state to READY the first time.
        # The code forbids rerunning a job that have children with index larger than 1,
        # so this should always be consistent.
        if len(to_ready) > 0:
            self.jobs.update_many(
                {"db_id": {"$in": to_ready}},
                {
                    "$set": {
                        "state": JobState.READY.value,
                        "updated_on": datetime.now(timezone.utc),
                    }
                },
            )
        return to_ready

    def stop_children(self, job_uuid: str) -> int:
        """
        Stop the direct children of a Job in the WAITING state.

        Parameters
        ----------
        job_uuid
            The uuid of the Job.

        Returns
        -------
            The number of modified Jobs.
        """
        result = self.jobs.update_many(
            {
                "parents": job_uuid,
                "state": {"$in": [JobState.WAITING.value, JobState.READY.value]},
                "lock_id": None,
            },
            {
                "$set": {
                    "state": JobState.STOPPED.value,
                    "updated_on": datetime.now(timezone.utc),
                }
            },
        )
        return result.modified_count

    def stop_jobflow(self, job_uuid: str = None, flow_uuid: str = None) -> int:
        """
        Stop all the WAITING Jobs in a Flow.

        Parameters
        ----------
        job_uuid
            The uuid of Job to identify the Flow. Incompatible with flow_uuid.
        flow_uuid
            The Flow uuid. Incompatible with job_uuid.

        Returns
        -------
            The number of modified Jobs.
        """
        if job_uuid is None and flow_uuid is None:
            raise ValueError("Either job_uuid or flow_uuid must be set.")

        if job_uuid is not None and flow_uuid is not None:
            raise ValueError("Only one of job_uuid and flow_uuid should be set.")

        criteria = {"uuid": flow_uuid} if job_uuid is None else {"jobs": job_uuid}

        # get uuids of jobs in the flow
        flow_dict = self.flows.find_one(criteria, projection=["jobs"])
        if not flow_dict:
            return 0
        job_uuids = flow_dict["jobs"]

        result = self.jobs.update_many(
            {
                "uuid": {"$in": job_uuids},
                "state": {"$in": [JobState.WAITING.value, JobState.READY.value]},
                "lock_id": None,
            },
            {
                "$set": {
                    "state": JobState.STOPPED.value,
                    "updated_on": datetime.now(timezone.utc),
                }
            },
        )
        return result.modified_count

    def get_job_uuids(self, flow_uuids: list[str]) -> list[str]:
        """
        Get the list of Jobs belonging to Flows, based on their uuid.

        Parameters
        ----------
        flow_uuids
            A list of Flow uuids.

        Returns
        -------
            A list of uuids of Jobs belong to the selected Flows.
        """
        job_uuids = []
        for flow in self.flows.find({"uuid": {"$in": flow_uuids}}, projection=["jobs"]):
            job_uuids.extend(flow["jobs"])
        return job_uuids

    def get_flow_jobs_data(
        self,
        query: dict | None = None,
        projection: dict | None = None,
        sort: dict | None = None,
        limit: int = 0,
    ) -> list[dict]:
        """
        Get the data of Flows and their Jobs from the DB using an aggregation.

        In the aggregation the Jobs are identified as "jobs".

        Parameters
        ----------
        query
            The query to filter the Flow.
        projection
            The projection for the Flow and Job data.
        sort
            Sorting passed to the aggregation.
        limit
            The maximum number of results returned.

        Returns
        -------
            A list of dictionaries with the result of the query.
        """
        pipeline: list[dict] = [
            {
                "$lookup": {
                    "from": self.jobs_collection,
                    "localField": "jobs",
                    "foreignField": "uuid",
                    "as": "jobs",
                }
            }
        ]

        if query:
            pipeline.append({"$match": query})

        if projection:
            pipeline.append({"$project": projection})

        if sort:
            pipeline.append({"$sort": dict(sort)})

        if limit:
            pipeline.append({"$limit": limit})

        return list(self.flows.aggregate(pipeline))

    def get_running_runner(self) -> dict | str:
        """Get the running runner information from the auxiliary collection."""
        rr_doc = self.auxiliary.find_one({"running_runner": {"$exists": True}})
        if rr_doc:
            return rr_doc["running_runner"]
        return "NO_DOCUMENT"

    def clean_running_runner(self, break_lock: bool = False) -> None:
        db_filter = {"running_runner": {"$exists": True}}
        with self.lock_auxiliary(
            filter=db_filter, break_lock=break_lock, get_locked_doc=True
        ) as lock:
            if not lock.locked_document:
                if lock.unavailable_document:
                    raise LockedDocumentError(
                        "Document for the running runner in the auxiliary collection is locked"
                    )
                raise MissingDocumentError(
                    "Runner document missing from auxiliary collection"
                )
            lock.update_on_release = {"$set": {"running_runner": None}}

    def ping_running_runner(self, data: dict | None = None) -> tuple[bool, list]:
        """
        Ping the running_runner document, if exists and has been activated as a daemon.
        Also add a ping in the runner_pings auxiliary document. The length of the
        runner_pings list is limited in size.

        Parameters
        ----------
        data
            A dictionary of data to be added to the ping information

        Returns
        -------
        tuple
            a bool with True if the ping was successful and the list of pings
            in the runner_pings document.
        """
        ping_time = datetime.now(timezone.utc)
        ping_result = self.auxiliary.find_one_and_update(
            {"running_runner.last_pinged": {"$exists": True}},
            {"$set": {"running_runner.last_pinged": ping_time}},
            upsert=False,
        )

        data = dict(data or {})
        data["time"] = ping_time
        runner_pings_doc = self.auxiliary.find_one_and_update(
            {"runner_pings": {"$exists": True}},
            {
                "$push": {
                    "runner_pings": {
                        "$each": [data],
                        "$slice": -_MAX_ARCHIVED_RUNNER_PINGS,
                    }
                }
            },
            return_document=pymongo.ReturnDocument.AFTER,
            upsert=True,
        )

        return ping_result is not None, runner_pings_doc.get("runner_pings", [])

    def get_runner_pings(self) -> list:
        """
        Fetch the last pings from the DB.
        The content of the "runner_pings" document in the auxiliary collection.

        Returns
        -------
        list
            The list of the latests pings. Last element of the list is the last ping.
        """
        runner_pings_doc = self.auxiliary.find_one({"runner_pings": {"$exists": True}})
        # Check if not None for compatibility with potentially not upgraded DBs and
        # avoiding hard failures. Can probably be removed in the future.
        if runner_pings_doc:
            return runner_pings_doc.get("runner_pings", [])
        return []

    def clean_runner_pings(self) -> None:
        """
        Remove all the pings from the "runner_pings" document in the auxiliary collection.
        """
        self.auxiliary.find_one_and_update(
            {"runner_pings": {"$exists": True}},
            {"$set": {"runner_pings": []}},
            upsert=True,
        )

    def update_flow_state(
        self,
        flow_uuid: str,
        updated_states: dict[str, dict[int, JobState | None]] | None = None,
    ) -> FlowState:
        """
        Update the state of a Flow in the DB based on the Job's states.

        The Flow should be locked while performing this operation.

        Parameters
        ----------
        flow_uuid
            The uuid of the Flow to update.
        updated_states
            A dictionary with the updated states of Jobs that have not been
            stored in the DB yet. In the form {job_uuid: JobState value}.
            If the value is None the Job is considered deleted and the state
            of that Job will be ignored while determining the state of the
            whole Flow.

        Returns
        -------
        FlowState
            The state set for the Flow.
        """
        updated_states = updated_states or {}
        projection = ["uuid", "index", "parents", "state"]
        flow_jobs = self.get_jobs_info_by_flow_uuid(
            flow_uuid=flow_uuid, projection=projection
        )

        # update the full list of states and those of the leafs according
        # to the updated_states passed.
        # Ignore the Jobs for which the updated_states value is None.
        jobs_states = [
            updated_states.get(j["uuid"], {}).get(j["index"], JobState(j["state"]))
            for j in flow_jobs
            if updated_states.get(j["uuid"], {}).get(j["index"], JobState(j["state"]))
            is not None
        ]
        leafs = get_flow_leafs(flow_jobs)
        leaf_states = [
            updated_states.get(j["uuid"], {}).get(j["index"], JobState(j["state"]))
            for j in leafs
            if updated_states.get(j["uuid"], {}).get(j["index"], JobState(j["state"]))
            is not None
        ]
        flow_state = FlowState.from_jobs_states(
            jobs_states=jobs_states, leaf_states=leaf_states
        )

        # update flow state. If it is changed update the updated_on
        updated_cond = {
            "$cond": {
                "if": {"$eq": ["$state", flow_state.value]},
                "then": "$updated_on",
                "else": datetime.now(timezone.utc),
            }
        }
        self.flows.find_one_and_update(
            {"uuid": flow_uuid},
            [{"$set": {"state": flow_state.value, "updated_on": updated_cond}}],
        )
        return flow_state

    @contextlib.contextmanager
    def lock_job(self, **lock_kwargs) -> Generator[MongoLock, None, None]:
        """
        Lock a Job document.

        See MongoLock context manager for more details about the locking options.

        Parameters
        ----------
        lock_kwargs
            Kwargs passed to the MongoLock context manager.

        Returns
        -------
        MongoLock
            An instance of MongoLock.
        """
        with MongoLock(collection=self.jobs, **lock_kwargs) as lock:
            yield lock

    @contextlib.contextmanager
    def lock_flow(self, **lock_kwargs) -> Generator[MongoLock, None, None]:
        """
        Lock a Flow document.

        See MongoLock context manager for more details about the locking options.

        Parameters
        ----------
        lock_kwargs
            Kwargs passed to the MongoLock context manager.

        Returns
        -------
        MongoLock
            An instance of MongoLock.
        """
        with MongoLock(collection=self.flows, **lock_kwargs) as lock:
            yield lock

    @contextlib.contextmanager
    def lock_job_for_update(
        self,
        query: dict,
        max_step_attempts: int,
        delta_retry: tuple[float, ...],
        next_step_delay: int | None = None,
        **kwargs,
    ) -> Generator[MongoLock, None, None]:
        """
        Lock a Job document for state update by the Runner.

        See MongoLock context manager for more details about the locking options.

        Parameters
        ----------
        query
            The query used to select the Job document to lock.
        max_step_attempts
            The maximum number of attempts for a single step after which
            the Job should be set to the REMOTE_ERROR state.
        delta_retry
            List of increasing delay between subsequent attempts when the
            advancement of a remote step fails. Used to set the retry time.
        next_step_delay
            An amount of seconds that sets the delay for the next step to
            start even in case there are no errors.
        kwargs
            Kwargs passed to the MongoLock context manager.

        Returns
        -------
        MongoLock
            An instance of MongoLock.
        """
        db_filter = dict(query)
        db_filter["remote.retry_time_limit"] = {
            "$not": {"$gt": datetime.now(timezone.utc)}
        }

        if "sort" not in kwargs:
            kwargs["sort"] = [
                ("priority", pymongo.DESCENDING),
                ("created_on", pymongo.ASCENDING),
            ]

        with self.lock_job(
            filter=db_filter,
            **kwargs,
        ) as lock:
            doc = lock.locked_document

            no_retry = False
            error = None
            try:
                yield lock
            except (ConfigError, TypeError, UnsupportedResourcesError):
                error = traceback.format_exc()
                warnings.warn(error, stacklevel=2)
                no_retry = True
            except RemoteError as e:
                error = f"Remote error: {e.msg}"
                cause = e.__cause__
                if cause:
                    trace = traceback.format_exception(cause)
                    error += "\ncaused by:\n" + "".join(trace)
                no_retry = e.no_retry
            except Exception:
                error = traceback.format_exc()
                warnings.warn(error, stacklevel=2)

            set_output = lock.update_on_release

            update_on_release: list | dict
            if lock.locked_document:
                if not error:
                    next_step_time_limit = None
                    if next_step_delay:
                        next_step_time_limit = datetime.now(timezone.utc) + timedelta(
                            seconds=next_step_delay
                        )
                    # When succeeded don't set remote.queue_out/remote.queue_err to
                    # None, otherwise it overwrites values that may be written if the
                    # completion fails.
                    succeeded_update = {
                        "$set": {
                            "remote.step_attempts": 0,
                            "remote.retry_time_limit": next_step_time_limit,
                            "remote.error": None,
                        }
                    }
                    if isinstance(set_output, list):
                        update_on_release = [*set_output, succeeded_update]
                    else:
                        update_on_release = deep_merge_dict(
                            succeeded_update, set_output or {}
                        )
                else:
                    step_attempts = doc["remote"]["step_attempts"]
                    no_retry = no_retry or step_attempts >= max_step_attempts
                    try:
                        # prevent errors from handling queue files breaking the lock release
                        queue_out, queue_err = self._get_downloaded_queue_files(doc)
                    except Exception:
                        logger.warning(
                            "Error while trying to retrieve queue output", exc_info=True
                        )
                        queue_out, queue_err = None, None
                    if no_retry:
                        update_on_release = {
                            "$set": {
                                "state": JobState.REMOTE_ERROR.value,
                                "previous_state": doc["state"],
                                "remote.error": error,
                                "remote.queue_out": queue_out,
                                "remote.queue_err": queue_err,
                            }
                        }
                    else:
                        step_attempts += 1
                        ind = min(step_attempts, len(delta_retry)) - 1
                        delta = delta_retry[ind]
                        retry_time_limit = datetime.now(timezone.utc) + timedelta(
                            seconds=delta
                        )
                        update_on_release = {
                            "$set": {
                                "remote.step_attempts": step_attempts,
                                "remote.retry_time_limit": retry_time_limit,
                                "remote.error": error,
                                "remote.queue_out": queue_out,
                                "remote.queue_err": queue_err,
                            }
                        }
                if (
                    isinstance(update_on_release, MutableMapping)
                    and "$set" in update_on_release
                ):
                    update_on_release["$set"]["updated_on"] = datetime.now(timezone.utc)

                lock.update_on_release = update_on_release

    @contextlib.contextmanager
    def lock_job_flow(
        self,
        job_id: str | None = None,
        db_id: str | None = None,
        job_index: int | None = None,
        wait: int | None = None,
        break_lock: bool = False,
        acceptable_states: list[JobState] | None = None,
        job_lock_kwargs: dict | None = None,
        flow_lock_kwargs: dict | None = None,
    ) -> Generator[tuple[MongoLock, MongoLock], None, None]:
        """
        Lock one Job document and the Flow document the Job belongs to.

        See MongoLock context manager for more details about the locking options.

        Parameters
        ----------
        job_id
            The uuid of the Job to lock.
        db_id
            The db_id of the Job to lock.
        job_index
            The index of the Job to lock.
        wait
            The amount of seconds to wait for a lock to be released.
        break_lock
            True if the context manager is allowed to forcibly break a lock.
        acceptable_states
            A list of JobStates. If not among these a ValueError exception is
            raised.
        job_lock_kwargs
            Kwargs passed to MongoLock for the Job lock.
        flow_lock_kwargs
            Kwargs passed to MongoLock for the Flow lock.

        Returns
        -------
        MongoLock, MongoLock
            An instance of MongoLock.
        """
        lock_filter, sort = self.generate_job_id_query(db_id, job_id, job_index)
        sleep = None
        if wait:
            sleep = 10
        job_lock_kwargs = job_lock_kwargs or {}
        flow_lock_kwargs = flow_lock_kwargs or {}
        with self.lock_job(
            filter=lock_filter,
            break_lock=break_lock,
            sort=sort,
            sleep=sleep,
            max_wait=wait,
            get_locked_doc=True,
            **job_lock_kwargs,
        ) as job_lock:
            job_doc_dict = job_lock.locked_document
            if not job_doc_dict:
                if job_lock.unavailable_document:
                    raise JobLockedError.from_job_doc(job_lock.unavailable_document)
                raise JobNotFoundError(
                    f"No Job document matching criteria {lock_filter}"
                )
            job_state = JobState(job_doc_dict["state"])
            if acceptable_states and job_state not in acceptable_states:
                raise ValueError(
                    f"Job in state {job_doc_dict['state']}. The action cannot be performed"
                )

            flow_filter = {"jobs": job_doc_dict["uuid"]}
            with self.lock_flow(
                filter=flow_filter,
                sleep=sleep,
                max_wait=wait,
                get_locked_doc=True,
                break_lock=break_lock,
                **flow_lock_kwargs,
            ) as flow_lock:
                if not flow_lock.locked_document:
                    if flow_lock.unavailable_document:
                        raise FlowLockedError.from_flow_doc(
                            flow_lock.unavailable_document
                        )
                    raise FlowNotFoundError(
                        f"No Flow document matching criteria {flow_filter}"
                    )

                yield job_lock, flow_lock

    @contextlib.contextmanager
    def lock_auxiliary(self, **lock_kwargs) -> Generator[MongoLock, None, None]:
        """
        Lock a document in the auxiliary collection.

        See MongoLock context manager for more details about the locking options.

        Parameters
        ----------
        lock_kwargs
            Kwargs passed to the MongoLock context manager.

        Returns
        -------
        MongoLock
            An instance of MongoLock.
        """
        with MongoLock(collection=self.auxiliary, **lock_kwargs) as lock:
            yield lock

    def _get_downloaded_queue_files(
        self, job_doc: dict
    ) -> tuple[str | None, str | None]:
        local_path_str = get_local_data_path(
            project=self.project,
            worker=job_doc["worker"],
            job_id=job_doc["uuid"],
            index=job_doc["index"],
            run_dir=job_doc["run_dir"],
        )
        if not local_path_str:
            return None, None
        local_path = Path(local_path_str)
        queue_out_path = local_path / "queue.out"
        queue_err_path = local_path / "queue.err"
        queue_out = None
        queue_err = None
        length_limit = 3000
        if queue_out_path.exists():
            with queue_out_path.open(mode="rt") as f:
                queue_out = f.read()
                if len(queue_out) > length_limit:
                    queue_out = queue_out[:length_limit]
                    queue_out += " ...\nThe content was cut. Check the content of the actual file"
        if queue_err_path.exists():
            with queue_err_path.open(mode="rt") as f:
                queue_err = f.read()
                if len(queue_err) > length_limit:
                    queue_err = queue_err[:length_limit]
                    queue_err += " ...\nThe content was cut. Check the content of the actual file"

        return queue_out, queue_err

    def _delete_tmp_folder(self, job_doc: dict):
        worker = self.project.workers[job_doc["worker"]]
        if not worker.is_local:
            local_path = get_local_data_path(
                project=self.project,
                worker=worker,
                job_id=job_doc["uuid"],
                index=job_doc["index"],
                run_dir=job_doc["run_dir"],
            )
            if Path(local_path).exists():
                try:
                    shutil.rmtree(local_path)
                except Exception as e:
                    logger.warning(
                        f"Could not delete the temporary local folder {local_path}: {getattr(e, 'message', e)}"
                    )

    def ping_flow_doc(self, uuid: str) -> None:
        """
        Ping a Flow document to update its "updated_on" value.

        Parameters
        ----------
        uuid
            The uuid of the Flow to update.
        """
        self.flows.find_one_and_update(
            {"nodes": uuid}, {"$set": {"updated_on": datetime.now(timezone.utc)}}
        )

    def _try_cancel_queue_process(self, job_doc: dict, context: str = "") -> bool:
        """
        Try to cancel the process of a Job in the remote queue, if it has one.

        Only Jobs in the SUBMITTED and RUNNING states have a process in the
        queue that can be cancelled. Jobs in the BATCH_SUBMITTED and
        BATCH_RUNNING states run inside a batch process that cannot be
        cancelled for a single Job: a warning is logged. Nothing is done for
        the other states. A failure to cancel is logged and not raised, so that
        the calling action can proceed. Inside a `collect_cancel_errors` block
        the failure is also added to its list.

        Parameters
        ----------
        job_doc
            The dict of the JobDoc. Requires the "uuid", "index" and "state"
            values and, for the SUBMITTED and RUNNING states, "db_id",
            "worker" and "remote.process_id".
        context
            Text appended to the logged messages, e.g. to describe the action
            being performed.

        Returns
        -------
        bool
            True if the process in the queue has been cancelled.
        """
        job_state = JobState(job_doc["state"])
        job_desc = f"Job {job_doc['uuid']} {job_doc['index']}"
        if job_state in BATCH_STATES:
            logger.warning(
                f"{job_desc} is in the {job_state.value} state, so it cannot be "
                f"cancelled from execution on the worker{context}."
            )
            return False
        if job_state not in CANCELLABLE_STATES:
            return False
        try:
            self._cancel_queue_process(job_doc)
        except Exception as exc:
            logger.warning(
                f"Failed cancelling the process for {job_desc}{context}",
                exc_info=True,
            )
            if (cancel_errors := _cancel_errors.get()) is not None:
                cancel_errors.append((job_doc["db_id"], exc))
            return False
        return True

    def _cancel_queue_process(self, job_doc: dict) -> None:
        """
        Cancel the process in the remote queue.

        Parameters
        ----------
        job_doc
            The dict of the JobDoc with the Job to be cancelled.
        """
        queue_process_id = job_doc["remote"]["process_id"]
        if not queue_process_id:
            raise ValueError("The process id is not defined in the job document")
        with SharedHosts(self.project) as shared_hosts:
            worker_name = job_doc["worker"]
            worker = self.project.workers[worker_name]
            host = (
                shared_hosts.get_host(worker_name)
                if isinstance(worker, HostWorker)
                else None
            )
            queue_manager = build_queue_manager(worker.get_scheduler_io(), host)
            cancel_result = queue_manager.cancel(queue_process_id)
            if cancel_result.status != CancelStatus.SUCCESSFUL:
                raise RuntimeError(
                    f"Cancelling queue process {queue_process_id} failed. "
                    f"stdout: {cancel_result.stdout}. stderr: {cancel_result.stderr}"
                )

    @staticmethod
    def _build_query_batch(
        process_id: str | list[str] | None = None,
        batch_uid: str | list[str] | None = None,
        worker: str | list[str] | None = None,
        batch_state: BatchState | list[BatchState] | None = None,
        job_ids: tuple[str, int] | list[tuple[str, int]] | None = None,
        db_ids: str | list[str] | None = None,
    ) -> dict:
        """
        Build a query to search for batch processes, based on standard parameters.
        The BatchDoc will need to satisfy all the defined conditions.

        Parameters
        ----------
        process_id
            One or more process ids of the batch processes to retrieve.
        batch_uid
            One or more batch uids of the batch processes to retrieve.
        worker
            One or more worker names.
        batch_state
            One or more BatchStates.
        job_ids
            list of job uuids and job index pairs.
        db_ids
            list of job db_ids.

        Returns
        -------
            A dictionary with the query to be applied to a collection
            containing BatchDocs.
        """
        if job_ids and db_ids:
            raise ValueError("job_ids and db_ids cannot be specified simultaneously")
        query: dict = {}
        if process_id:
            if isinstance(process_id, str):
                query["process_id"] = process_id
            else:
                query["process_id"] = {"$in": process_id}
        if batch_uid:
            if isinstance(batch_uid, str):
                query["batch_uid"] = batch_uid
            else:
                query["batch_uid"] = {"$in": batch_uid}
        if worker:
            if isinstance(worker, str):
                query["worker"] = worker
            else:
                query["worker"] = {"$in": worker}
        if batch_state:
            if isinstance(batch_state, BatchState):
                query["batch_state"] = batch_state.value
            else:
                query["batch_state"] = {"$in": [bs.value for bs in batch_state]}
        if job_ids:
            if isinstance(job_ids[0], str):
                query["jobs"] = {"$elemMatch": {"1": job_ids[0], "2": job_ids[1]}}
            else:
                query["$or"] = [
                    {"jobs": {"$elemMatch": {"1": ji[0], "2": ji[1]}}}  # type: ignore
                    for ji in job_ids
                ]
        if db_ids:
            if isinstance(db_ids, str):
                query["jobs"] = {"$elemMatch": {"0": db_ids}}
            else:
                query["jobs"] = {"$elemMatch": {"0": {"$in": db_ids}}}
        return query

    def get_batches(
        self,
        process_id: str | list[str] | None = None,
        batch_uid: str | list[str] | None = None,
        worker: str | list[str] | None = None,
        batch_state: BatchState | list[BatchState] | None = None,
        job_ids: tuple[str, int] | list[tuple[str, int]] | None = None,
        db_ids: str | list[str] | None = None,
        limit: int = 20,
        sort: str | list | None = None,
        skip: int = 0,
    ) -> list[BatchDoc]:
        """
        Get a list of documents for batch processes.

        Parameters
        ----------
        process_id
            One or more process ids of the batch processes to retrieve.
        batch_uid
            One or more batch uids of the batch processes to retrieve.
        worker
            One or more worker names.
        batch_state
            One or more BatchStates.
        job_ids
            list of job uuids and job index pairs.
        db_ids
            list of job db_ids.
        limit
            Maximum number of entries to retrieve. 0 means no limit.
        sort
            A list of (key, direction) pairs specifying the sort order for this
            query. Follows pymongo conventions.
        skip
            The number of documents to omit (from the start of the result set).

        Returns
        -------
        list
            A list of BatchDoc object satisfying the criteria.
        """
        query = self._build_query_batch(
            process_id=process_id,
            batch_uid=batch_uid,
            worker=worker,
            batch_state=batch_state,
            job_ids=job_ids,
            db_ids=db_ids,
        )
        # Some batches may have updated at exactly the same time (up to ms precision of MongoDB)
        # To make sure we have always same order (in particular when limiting number of results),
        # we add a sort on process_id as well.
        sort = sort or [
            ("updated_on", pymongo.DESCENDING),
            ("process_id", pymongo.ASCENDING),
        ]

        return [
            BatchDoc.model_validate(bd_dict)
            for bd_dict in self.batches.find(query, sort=sort).skip(skip).limit(limit)
        ]

    def count_batches(
        self,
        process_id: str | list[str] | None = None,
        batch_uid: str | list[str] | None = None,
        worker: str | list[str] | None = None,
        batch_state: BatchState | list[BatchState] | None = None,
        job_ids: tuple[str, int] | list[tuple[str, int]] | None = None,
        db_ids: str | list[str] | None = None,
    ) -> int:
        """
        Count the batch processes documents.

        Parameters
        ----------
        process_id
            One or more process ids of the batch processes to retrieve.
        batch_uid
            One or more batch uids of the batch processes to retrieve.
        worker
            One or more worker names.
        batch_state
            One or more BatchStates.
        job_ids
            list of job uuids and job index pairs.
        db_ids
            list of job db_ids.

        Returns
        -------
        int
            The number of batch processes satisfying the criteria.
        """
        query = self._build_query_batch(
            process_id=process_id,
            batch_uid=batch_uid,
            worker=worker,
            batch_state=batch_state,
            job_ids=job_ids,
            db_ids=db_ids,
        )
        return self.batches.count_documents(query)

    def delete_batches(
        self,
        process_id: str | list[str] | None = None,
        batch_uid: str | list[str] | None = None,
        worker: str | list[str] | None = None,
        batch_state: BatchState | list[BatchState] | None = None,
    ) -> int:
        """
        Delete batch processes from the database.
        No attempt to cancel the running processes on the worker if they
        are still running.

        Parameters
        ----------
        process_id
            One or more process ids of the batch processes to delete.
        batch_uid
            One or more batch uids of the batch processes to delete.
        worker
            One or more worker names.
        batch_state
            One or more BatchStates.

        Returns
        -------
        int
            The number of deleted entries.
        """
        query = self._build_query_batch(
            process_id=process_id,
            batch_uid=batch_uid,
            worker=worker,
            batch_state=batch_state,
        )
        delete_result = self.batches.delete_many(query)

        return delete_result.deleted_count

    def get_batch_process_id(self, batch_uid: str) -> tuple[str, str]:
        """Get the process id and worker of a batch process from its unique id.

        Parameters
        ----------
        batch_uid
            The batch unique id.

        Raises
        ------
        MissingDocumentError
            If no batch with the give unique id exists in the database.
        """
        doc = self.batches.find_one(
            {"batch_uid": batch_uid}, projection=["process_id", "worker"]
        )
        if doc is None:
            raise MissingDocumentError(
                f"No batch process matching batch_uid {batch_uid}"
            )
        return doc["process_id"], doc["worker"]

    def add_batch_process(self, process_id: str, batch_uid: str, worker: str) -> dict:
        """
        Add a batch process to the list of batch processes.

        Two IDs are defined, one to keep track of the actual process number and one
        to be associated to the Jobs that are being executed. The need for two IDs
        originates from the fact that the former may not be known at runtime.

        Parameters
        ----------
        process_id
            The ID of the processes obtained from the QueueManager.
        batch_uid
            A unique ID to identify the batch process.
        worker
            The worker where the process is being executed.

        Returns
        -------
        dict
            The updated document.
        """
        batch_doc_dict = get_initial_batch_doc_dict(
            batch_uid=batch_uid, process_id=process_id, worker=worker
        )
        return self.batches.insert_one(batch_doc_dict)

    def update_job_in_batch(
        self, job_id: str, job_index: int, batch_uid: str, db_id: str
    ):
        self.batches.update_one(
            {"batch_uid": batch_uid},
            {
                "$addToSet": {
                    "jobs": [db_id, job_id, job_index],
                },
                "$set": {"updated_on": datetime.now(timezone.utc)},
            },
        )

    def set_running_batch_process(
        self, batch_uid: str, start_time: datetime | None = None
    ):
        """
        Sets state of batch process as running.

        Parameters
        ----------
        batch_uid
            The batch unique id.
        start_time
            The time at which the batch process started.

        Returns
        -------
        dict
            The updated document.
        """
        return self.batches.update_one(
            {"batch_uid": batch_uid, "start_time": None},
            {
                "$set": {
                    "batch_state": BatchState.RUNNING.value,
                    "updated_on": datetime.now(timezone.utc),
                    "start_time": start_time or datetime.now(timezone.utc),
                }
            },
        )

    def set_finished_batch_process(
        self,
        batch_uid: str,
        end_time: datetime | None = None,
        start_time: datetime | None = None,
    ) -> dict:
        """
        Sets state of batch process as finished.

        Parameters
        ----------
        batch_uid
            The batch unique id.
        end_time
            The time at which the batch process ended.
        start_time
            The time at which the batch process started. If None the value in the
            document is not modified.

        Returns
        -------
        dict
            The updated document.
        """
        set_values = {
            "batch_state": BatchState.FINISHED.value,
            "updated_on": datetime.now(timezone.utc),
            "end_time": end_time or datetime.now(timezone.utc),
        }
        if start_time:
            set_values["start_time"] = start_time
        return self.batches.update_one({"batch_uid": batch_uid}, {"$set": set_values})

    def fix_batch_doc_jobs(self) -> int:
        return self.batches.update_many(
            {},
            [
                {
                    "$set": {
                        "jobs": {
                            "$cond": {
                                "if": {"$eq": [{"$type": "$jobs"}, "object"]},
                                "then": [],
                                "else": "$jobs",
                            }
                        }
                    }
                }
            ],
        ).modified_count

    def delete_job(
        self,
        job_id: str | None = None,
        db_id: str | None = None,
        job_index: int | None = None,
        delete_output: bool = False,
        delete_files: bool = False,
        wait: int | None = None,
        break_lock: bool = False,
        cancel_processes: bool = True,
    ) -> str:
        """
        Delete a single job from the queue store and optionally from the job store.
        The Flow document will be updated accordingly but no consistency check
        is performed. The Flow may be left in an inconsistent state.
        For advanced users only.

        Parameters
        ----------
        job_id
            The uuid of the job to delete.
        db_id
            The db_id of the job to delete.
        job_index
            The index of the job. If None, the job with the largest index will be selected.
        delete_output : bool, default False
            If True, also delete the job output from the JobStore.
        delete_files
            If True also delete the files on the worker. The files are deleted
            after the Job. A failure to delete them, e.g. because the worker
            cannot be reached, is logged and does not stop the deletion of
            the Job.
        wait
            In case the Flow or Job is locked, wait this time (in seconds) for the lock to be released.
        break_lock
            Forcibly break the lock on locked documents.
        cancel_processes
            If True will attempt to cancel the process in the queue of a
            SUBMITTED or RUNNING Job. Failure to cancel will not stop the
            deletion of the Job.

        Returns
        -------
        str
            The db_id of the deleted Job.
        """

        job_lock_kwargs = dict(projection=projection_job_info)
        if not delete_files:
            job_lock_kwargs = dict(
                projection=[
                    "uuid",
                    "index",
                    "db_id",
                    "state",
                    "job",
                    # required to cancel the process in the queue
                    "worker",
                    "remote.process_id",
                ]
            )
        # avoid deleting jobs in batch states. It would require additional
        # specific handling and it is an unlikely use case.
        # Share the hosts between the cancellation of the process and the
        # deletion of the files.
        with SharedHosts(self.project):
            with self.lock_job_flow(
                job_id=job_id,
                db_id=db_id,
                job_index=job_index,
                acceptable_states=DELETABLE_STATES,
                wait=wait,
                break_lock=break_lock,
                job_lock_kwargs=job_lock_kwargs,
            ) as (job_lock, flow_lock):
                # lock_job_flow already checks that the locked document is not none, both for job and flow
                job_doc = job_lock.locked_document

                # Update FlowDoc
                flow_doc = FlowDoc.model_validate(flow_lock.locked_document)
                job_uuid, job_index = job_doc["uuid"], job_doc["index"]

                if len(flow_doc.ids) == 1:
                    raise RuntimeError(
                        "It is not possible to delete the only Job of the Flow. Delete the entire Flow."
                    )

                # Remove job from ids list
                flow_doc.ids = [
                    id_tuple
                    for id_tuple in flow_doc.ids
                    if id_tuple[1] != job_uuid or id_tuple[2] != job_index
                ]

                # Remove job from jobs list and as parent of other jobs if no job
                # with that id remains in the flow
                if not any(job_uuid == id_tuple[1] for id_tuple in flow_doc.ids):
                    # Here a flow_doc.jobs.remove could be enough. But due to a previous
                    # bug the list of jobs could contain the same uuid more than once.
                    # Make sure to remove all the instances.
                    flow_doc.jobs = [jid for jid in flow_doc.jobs if jid != job_uuid]

                    for parent_dict in flow_doc.parents.values():
                        for index_list in parent_dict.values():
                            if job_uuid in index_list:
                                index_list.remove(job_uuid)

                # Remove job from parents
                flow_doc.parents[job_uuid].pop(str(job_index), None)
                # if all the jobs with a given uuid have been removed, also remove
                # the entry from the parents
                if not flow_doc.parents[job_uuid]:
                    flow_doc.parents.pop(job_uuid, None)

                # Update flow state if necessary
                updated_states: dict[str, dict[int, Any]] = {
                    job_uuid: {job_index: None}
                }  # None indicates job removal
                self.update_flow_state(
                    flow_uuid=flow_doc.uuid, updated_states=updated_states
                )

                # Prepare flow update
                flow_update = {
                    "$set": {
                        "jobs": flow_doc.jobs,
                        "ids": flow_doc.ids,
                        "parents": flow_doc.parents,
                    }
                }
                flow_update["$set"]["updated_on"] = datetime.now(timezone.utc)

                # Set flow update to be applied on lock release
                flow_lock.update_on_release = flow_update

                job_lock.delete_on_release = True

                if cancel_processes:
                    # try cancelling the job submitted to the remote queue, if any
                    self._try_cancel_queue_process(
                        job_doc, context=" while deleting the Job"
                    )

                # Optionally delete from jobstore
                if delete_output:
                    jobstore = self.jobstore
                    if self.optional_jobstores:
                        store_name = self.get_flow_store(job_doc["job"]["hosts"][-1])
                        if store_name:
                            jobstore = self.optional_jobstores[store_name]
                    try:
                        jobstore.remove_docs({"uuid": job_uuid, "index": job_index})
                    except Exception:
                        warnings.warn(
                            f"Error while delete the output of job {job_uuid} {job_index}",
                            stacklevel=2,
                        )

            # Delete the files last, after cancelling the queue process and
            # once the Job is deleted: a worker that cannot be reached does not
            # stop the deletion. Failures are logged.
            if delete_files:
                self.safe_delete_files([JobInfo.from_query_output(job_doc)])

        return job_doc["db_id"]

    def delete_jobs(
        self,
        job_ids: tuple[str, int] | list[tuple[str, int]] | None = None,
        db_ids: str | list[str] | None = None,
        flow_ids: str | list[str] | None = None,
        states: JobState | list[JobState] | None = None,
        start_date: datetime | None = None,
        end_date: datetime | None = None,
        name: str | None = None,
        metadata: dict | None = None,
        workers: str | list[str] | None = None,
        custom_query: dict | None = None,
        raise_on_error: bool = True,
        wait: int | None = None,
        delete_output: bool = False,
        delete_files: bool = False,
        max_limit: int = 10,
        cancel_processes: bool = True,
    ) -> list[str]:
        """
        Delete selected jobs from the queue store and optionally from the job store.
        The Flow document will be updated accordingly but no consistency check
        is performed. The Flow may be left in an inconsistent state.
        For advanced users only.

        Parameters
        ----------
        job_ids
            One or more tuples, each containing the (uuid, index) pair of the
            Jobs to retrieve.
        db_ids
            One or more db_ids of the Jobs to retrieve.
        flow_ids
            One or more Flow uuids to which the Jobs to retrieve belong. Can contain db_ids and uuids.
        states
            One or more states of the Jobs.
        start_date
            Filter Jobs that were updated_on after this date.
            Should be in the machine local time zone. It will be converted to UTC.
        end_date
            Filter Jobs that were updated_on before this date.
            Should be in the machine local time zone. It will be converted to UTC.
        name
            Pattern matching the name of Job. Default is an exact match, but all
            conventions from python fnmatch can be used (e.g. *test*)
        metadata
            A dictionary of the values of the metadata to match. Should be an
            exact match for all the values provided.
        workers
            One or more worker names.
        custom_query
            A generic query. Keys must not overlap with other specified query options.
        raise_on_error
            If True raise in case of error on one job error and stop the loop.
            Otherwise, just log the error and proceed.
        wait
            In case the Flow or Jobs that need to be deleted are locked,
            wait this time (in seconds) for the lock to be released.
            Raise an error if lock is not released.
        delete_output : bool, default False
            If True, also delete the Job output from the JobStore.
        delete_files
            If True also delete the files on the worker. The files of each Job
            are deleted after the Job. A failure to delete them, e.g. because
            the worker cannot be reached, is logged and does not stop the
            deletion of the Jobs.
        max_limit
            The Jobs will be deleted only if the total number is lower than the
            specified limit. 0 means no limit.
        cancel_processes
            If True will attempt to cancel the processes in the queue of the
            SUBMITTED and RUNNING Jobs. Failure to cancel will not stop the
            deletion of the Jobs.

        Returns
        -------
        list
            List of db_ids of the deleted Jobs.
        """
        # _many_jobs_action shares the hosts among all the Jobs
        return self._many_jobs_action(
            method=self.delete_job,
            action_description="deleting",
            job_ids=job_ids,
            db_ids=db_ids,
            flow_ids=flow_ids,
            states=states,
            start_date=start_date,
            end_date=end_date,
            name=name,
            metadata=metadata,
            workers=workers,
            custom_query=custom_query,
            raise_on_error=raise_on_error,
            wait=wait,
            delete_output=delete_output,
            delete_files=delete_files,
            max_limit=max_limit,
            cancel_processes=cancel_processes,
        )

    def get_job_output(
        self,
        job_id: str | None = None,
        db_id: str | None = None,
        job_index: int | None = None,
        load: load_type = False,
    ) -> Any:
        """
        Get the output of a single Job based on db_id or uuid+index.
        Only one among db_id and job_id should be defined.

        Parameters
        ----------
        db_id
            The db_id of the Job.
        job_id
            The uuid of the Job.
        job_index
            The index of the Job. If None the Job with the largest index
            will be selected.
        load
            Which items to load from additional stores. Setting to ``True`` will load
            all items stored in additional stores. See the ``JobStore`` constructor for
            more details.

        Returns
        -------
        Any
            The output(s) for the job
        """
        job_info = None
        if db_id:
            job_info = self.get_job_info(
                job_id=job_id,
                job_index=job_index,
                db_id=db_id,
            )
            if not job_info:
                raise JobNotFoundError(f"No Job with db_id {db_id}")
            job_id = job_info.uuid
            job_index = job_info.index

        jobstore = self.jobstore
        # if jobstore are defined need to check which JobStore to use
        if self.optional_jobstores:
            if not job_info:
                job_info = self.get_job_info(
                    job_id=job_id,
                    job_index=job_index,
                )
                if not job_info:
                    raise JobNotFoundError(
                        "The Job is not present in the Queue DB, cannot "
                        "determine the store to fetch the output"
                    )
            jobstore_name = self.get_flow_store(job_info.hosts[-1])
            if jobstore_name:
                jobstore = self.optional_jobstores[jobstore_name]
        return jobstore.get_output(job_id, job_index or "last", load=load)

    def backup_dump(
        self,
        dir_path: str | Path = ".",
        mongo_bin_path: str | None = None,
        compress: bool = False,
        python: bool = False,
    ) -> dict[str, int]:
        """
        Create a backup of the queue database using either mongodump or a python implementation.
        The mongodump version is faster and stores metadata, but requires the mongodump executable
        and may not support all the connection options defined in the project configuration.
        The python version is available if the mongodump executable is not available and may support
        more connection options.

        Parameters
        ----------
        dir_path
            The path of the folder where the output files will be saved. Follows the mongodump
            convention: a subfolder with the name of the DB will created inside this path.
        mongo_bin_path
            The path to a folder containing the mongodump executable, if not present in the PATH.
        compress
            If True, the output files will be compressed with gzip.
        python
            If True a python implementation will be used to create a backup. WARNING: In this case
            metadata of the collections will not be saved.

        Returns
        -------
        dict[str, int]
            A dictionary containing the collection names as keys and the number of documents
            saved for each collection as values.
        """
        dir_path = Path(dir_path)
        doc_count = {}
        standard_collection_names = ["jobs", "flows", "jf_auxiliary", "batches"]
        if python:
            for std_name, collection in zip(
                standard_collection_names,
                [self.jobs, self.flows, self.auxiliary, self.batches],
                strict=True,
            ):
                doc_count[std_name] = pymongo_dump(
                    collection=collection, output_path=dir_path, compress=compress
                )
        else:
            for std_name, collection_name in zip(
                standard_collection_names,
                [
                    self.jobs_collection,
                    self.flows_collection,
                    self.auxiliary_collection,
                    self.batches_collection,
                ],
                strict=True,
            ):
                doc_count[std_name] = mongodump_from_store(
                    store=self.queue_store,
                    collection=collection_name,
                    output_path=dir_path,
                    compress=compress,
                    mongo_bin_path=mongo_bin_path,
                )

        # move the files produced to match the standard names
        for std_name, collection_name in zip(
            standard_collection_names,
            [
                self.jobs_collection,
                self.flows_collection,
                self.auxiliary_collection,
                self.batches_collection,
            ],
            strict=True,
        ):
            if collection_name != std_name:
                full_dir_path = dir_path / self.queue_store.database
                data_file_name = f"{collection_name}.bson"
                if compress:
                    data_file_name += ".gz"
                file_path = full_dir_path / data_file_name
                if file_path.exists():
                    new_file_name = f"{std_name}.bson"
                    if compress:
                        new_file_name += ".gz"
                    file_path.rename(full_dir_path / new_file_name)
                metadata_file_name = f"{collection_name}.metadata.json"
                if compress:
                    metadata_file_name += ".gz"
                file_path = full_dir_path / metadata_file_name
                if file_path.exists():
                    new_file_name = f"{std_name}.metadata.json"
                    if compress:
                        new_file_name += ".gz"
                    file_path.rename(full_dir_path / new_file_name)

        return doc_count

    def backup_restore(
        self,
        dir_path: str | Path = ".",
        mongo_bin_path: str | None = None,
        compress: bool | None = None,
        python: bool = False,
    ):
        """
        Restore the queue database from a backup.

        It will restore the content of the collections jobs, flows and auxiliary
        from the files '<name>.bson(.gz)' in the given directory. If `python` is not
        selected, it will use the 'mongorestore' command with the specified 'mongo_bin_path'.
        If `python` is selected it will use a pure python implementation.

        Will allow to restore the backup with pristine collections.

        Parameters
        ----------
        dir_path
            The directory where to find the backup files.
        mongo_bin_path
            The path to a folder containing the mongodump executable, if not present in the PATH.
        compress
            If True the backup files are compressed. If None it will be determined based
            on the file extension.
        python
            If True, a pure python implementation will be used instead of the 'mongorestore'
            command. WARNING: In this case metadata of the collections will not be restored.
        """
        dir_path = Path(dir_path)
        collection_names = ["jobs", "flows", "batches", "jf_auxiliary"]
        for name, db_name, collection in zip(
            collection_names,
            [
                self.jobs_collection,
                self.flows_collection,
                self.batches_collection,
            ],
            [self.jobs, self.flows, self.batches],
            strict=False,
        ):
            count = collection.count_documents({})
            if count > 0:
                raise RuntimeError(
                    f"The collection named {db_name} for {name} contains {count} documents."
                    "Choose an empty collection."
                )
        next_id_doc = self.auxiliary.find_one({"next_id": {"$exists": True}})
        if next_id_doc and next_id_doc["next_id"] != 1:
            raise RuntimeError(
                "next_id value is different from one in the auxiliary collection. "
                "Choose an empty collection."
            )
        self.auxiliary.delete_many({})
        for name, db_name, collection in zip(
            collection_names,
            [
                self.jobs_collection,
                self.flows_collection,
                self.batches_collection,
                self.auxiliary_collection,
            ],
            [self.jobs, self.flows, self.batches, self.auxiliary],
            strict=True,
        ):
            file_name = f"{name}.bson"
            # compress may be set automatically in the restore functions, but if
            # compress is set explicitly to True the name should match.
            if compress:
                file_name += ".gz"
            files_paths = list(dir_path.glob(f"{file_name}*"))
            if len(files_paths) != 1:
                if name != "batches":
                    # All collections except the "batches" one should have exactly one matching file
                    raise RuntimeError(
                        f"{len(files_paths)} files matching the name {file_name} were found in {dir_path}"
                    )
                # Cases for the batches collection:
                # - Multiple files for the batches collection is not allowed (as for other collections)
                # - No file, for when the batches collection did not exist yet
                if len(files_paths) > 1:
                    # Multiple files for the batches collection is not allowed (as for other collections)
                    raise RuntimeError(
                        f"{len(files_paths)} files matching the name {file_name} were found in {dir_path}"
                    )
                # Case in which the batches collection did not exist yet
                continue
            if python:
                pymongo_restore(collection=collection, input_file=files_paths[0])
            else:
                mongorestore_to_store(
                    store=self.queue_store,
                    collection=db_name,
                    input_file=files_paths[0],
                    compress=compress,
                    mongo_bin_path=mongo_bin_path,
                )

    def upgrade_check_jobflow(self):
        """
        Check if the jobflow version in the database matches the current one.
        Returns an empty string if they match, an error message otherwise.

        Returns
        -------
        str
            An empty string if configurations match, an error message otherwise.
        """
        environment_doc = self.auxiliary.find_one(
            {"jobflow_remote_version": {"$exists": True}}
        )
        if environment_doc is None:
            return (
                "No information about jobflow version in the database.\n"
                "The database is likely from before version 0.1.5 of jobflow-remote.\n"
            )

        previous_jobflow_version = environment_doc["jobflow_version"]
        current_jobflow_version = jobflow.__version__
        if jobflow.__version__ != previous_jobflow_version:
            return (
                f"The previous jobflow version ({previous_jobflow_version}) "
                f"is not the same as the current one ({current_jobflow_version}).\n"
            )
        return ""

    def upgrade_full_check(self):
        """
        Check if the packages used to generate the database match the current ones.
        Returns an empty string if they match, an error message otherwise.

        Returns
        -------
        str
            An empty string if configurations match, an error message otherwise.
        """
        environment_doc = self.auxiliary.find_one(
            {"jobflow_remote_version": {"$exists": True}}
        )
        if environment_doc is None:
            return (
                "No information about environment (all packages versions) in the database.\n"
                "The database is likely from before version 0.1.5 of jobflow-remote.\n"
            )

        previous_package_versions = environment_doc["full_environment"]
        installed_packages = importlib.metadata.distributions()
        package_versions = {
            package.metadata["Name"]: package.version for package in installed_packages
        }
        missing_packages = set(previous_package_versions.keys()) - set(
            package_versions.keys()
        )
        common_packages = set(previous_package_versions.keys()) & set(
            package_versions.keys()
        )
        different_version_packages = [
            (package, previous_package_versions[package], package_versions[package])
            for package in common_packages
            if previous_package_versions[package] != package_versions[package]
        ]
        if missing_packages or different_version_packages:
            msg = "Packages differ between the previous environment and the current one.\n"
            if missing_packages:
                missing_str = "\n- ".join(sorted(missing_packages))
                msg += (
                    f"The following {len(missing_packages)} packages "
                    f"are missing in the current environment:\n "
                    f"{missing_str}\n"
                )
            if different_version_packages:
                different_str = "\n- ".join(
                    [
                        f"{pkg[0]}-{pkg[2]} (previous version: {pkg[1]})"
                        for pkg in sorted(
                            different_version_packages, key=lambda x: x[0]
                        )
                    ]
                )
                msg += (
                    f"The following {len(different_version_packages)} packages "
                    f"have different versions:\n "
                    f"{different_str}\n"
                )
            return msg
        return ""

    def update_version_information(
        self, jobflow_remote_version: str | Version | None = None
    ):
        """
        Update the version information in the database.

        This method will update the version information of jobflow-remote and jobflow,
        as well as the versions of all packages in the environment.

        Parameters
        ----------
        jobflow_remote_version
            The version of jobflow-remote to use. If ``None`` the current version of
            jobflow-remote is used.
        """
        installed_packages = importlib.metadata.distributions()
        jobflow_remote_version = jobflow_remote_version or jobflow_remote.__version__
        self.auxiliary.find_one_and_update(
            filter={"jobflow_remote_version": {"$exists": True}},
            update={
                "$set": {
                    "jobflow_remote_version": str(jobflow_remote_version),
                    "jobflow_version": jobflow.__version__,
                    "full_environment": {
                        package.metadata["Name"]: package.version
                        for package in installed_packages
                    },
                }
            },
            upsert=True,
        )

    def get_current_db_version(self) -> Version:
        """Get the current database version"""
        version_doc = self.auxiliary.find_one(
            {"jobflow_remote_version": {"$exists": True}}
        )
        if not version_doc:
            return parse_version("0.1.0")  # Default for old DBs
        return parse_version(version_doc["jobflow_remote_version"])

    @cached_property
    def queue_supports_transactions(self) -> bool:
        """
        Check if the version of MongoDB defined in the queue Store supports transactions.
        It explicitly tries to open a session and use it to verify.
        Cached property.

        Returns
        -------
        bool
            True if transactions are supported.
        """
        # note: there could be cheaper methods to check if it is supported,
        # but this should be 100% sure to give the right answer and should be
        # called only on rare events. If this becomes a more common requirement
        # a benchmark of different options will be required
        try:
            with self.db.client.start_session() as session, session.start_transaction():
                self.auxiliary.find_one({}, projection=[], session=session)
                return True
        except Exception:
            return False


def get_flow_leafs(job_docs: list[dict]) -> list[dict]:
    """
    Get the leaf jobs from a list of serialized representation of JobDoc.

    Parameters
    ----------
    job_docs
        The list of serialized JobDocs in the Flow

    Returns
    -------
    list
        The list of serialized JobDocs that are leafs of the Flow.
    """
    # first sort the list, so that only the largest indexes are kept in the dictionary
    job_docs = sorted(job_docs, key=lambda j: j["index"])
    d = {j["uuid"]: j for j in job_docs}
    for j in job_docs:
        if j["parents"]:
            for parent_id in j["parents"]:
                d.pop(parent_id, None)

    return list(d.values())

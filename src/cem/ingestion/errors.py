"""Domain errors of the ingestion framework. The API maps ``IngestError`` to its status and code."""

from __future__ import annotations


class IngestError(Exception):
    status_code = 400
    code = "ingest_error"


class FeedNotRegisteredError(IngestError):
    """No ``landing.feed`` row for this source system and entity: nothing may load."""

    status_code = 404
    code = "feed_not_registered"


class FeedDisabledError(IngestError):
    """The feed is switched off or retired."""

    status_code = 409
    code = "feed_disabled"


class JobNotFoundError(IngestError):
    status_code = 404
    code = "job_not_found"


class InvalidJobStateError(IngestError):
    status_code = 409
    code = "invalid_job_state"


class JobBusyError(IngestError):
    """A call could not take a row's lock: a pause, resume or cancel found the job's row held by a
    worker's page transaction (or the control log locked), or a start found the feed's queued job,
    or the lane's insert, held by another transaction for about 2 seconds. Transient: the caller may
    retry after ``retry_after_s``."""

    status_code = 409
    code = "job_busy"
    retry_after_s = 5  # sent as the Retry-After header; the CLI maps this error to exit code 4


class ConflictingActiveJobError(IngestError):
    """A start request differs from the feed's active job in the same lane (another backfill window,
    other parity sides or mode, another start watermark). Only an equivalent request coalesces."""

    status_code = 409
    code = "conflicting_active_job"

    def __init__(self, message: str, active_job_id: int) -> None:
        super().__init__(message)
        self.active_job_id = active_job_id


class ShadowNotReadyError(IngestError):
    """A parity side names a shadow job that has not succeeded (queued, running, paused, failed)."""

    status_code = 409
    code = "shadow_not_ready"


class ShadowPurgedError(IngestError):
    """A parity run names a shadow job whose hashes were purged under the retention rule."""

    status_code = 409
    code = "shadow_purged"


class InvalidJobRequestError(IngestError):
    status_code = 422
    code = "invalid_job_request"


class LoaderConfigError(RuntimeError):
    """A loader cannot run because its configuration is missing or unsafe (no URL, credentials in the
    URL, a token over plain http). Retrying cannot fix it: the runner fails the job at once."""

    safe_to_store = True  # our own message, no source values
    retryable = False

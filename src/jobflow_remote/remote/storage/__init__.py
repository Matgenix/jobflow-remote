from jobflow_remote.remote.storage.base import BaseCloudStorage, StorageError
from jobflow_remote.remote.storage.gcs import GCSStorage
from jobflow_remote.remote.storage.s3 import S3Storage

# The keys are the possible values of storage_type in CloudWorker.
cloud_storage_mapping: dict[str, type[BaseCloudStorage]] = {
    "gcs": GCSStorage,  # type: ignore[type-abstract]
    "s3": S3Storage,
}

__all__ = [
    "BaseCloudStorage",
    "GCSStorage",
    "S3Storage",
    "StorageError",
    "cloud_storage_mapping",
]

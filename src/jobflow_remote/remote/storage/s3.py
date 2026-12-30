from __future__ import annotations

import logging
import os
import traceback
from pathlib import Path
from typing import IO, Any

from jobflow_remote.remote.storage.base import (
    BaseCloudStorage,
    StorageError,
    normalize_path,
)

try:
    from boto3.exceptions import Boto3Error
    from botocore.exceptions import BotoCoreError, ClientError

    _BOTO_ERRORS: tuple[type[Exception], ...] = (Boto3Error, BotoCoreError, ClientError)
except ModuleNotFoundError:
    _BOTO_ERRORS = ()

logger = logging.getLogger(__name__)

_DELETE_BATCH_SIZE = 1000


def _s3_error_code(exc: Exception) -> str:
    return str(getattr(exc, "response", {}).get("Error", {}).get("Code", ""))


class S3Storage(BaseCloudStorage):
    """Amazon S3 implementation of :class:`BaseCloudStorage`.

    Parameters
    ----------
    bucket
        Name of the S3 bucket.
    prefix
        Optional key prefix prepended to all the paths. The separator is always ``/``.
    region_name
        AWS region name (falls back to standard boto3 configuration if ``None``).
    profile_name
        AWS credentials profile name.
    endpoint_url
        Optional custom S3 endpoint URL (for S3-compatible stores or local testing).
    """

    def __init__(
        self,
        bucket: str,
        prefix: str = "",
        region_name: str | None = None,
        profile_name: str | None = None,
        endpoint_url: str | None = None,
    ) -> None:
        if not bucket.strip():
            raise ValueError("bucket must not be empty.")
        self.bucket = bucket.strip()
        self.prefix = normalize_path(prefix or "")
        self.region_name = region_name
        self.profile_name = profile_name
        self.endpoint_url = endpoint_url
        self._client: Any = None

    def _get_client(self) -> Any:
        """Return the boto3 S3 client, created on the first call."""
        if self._client is None:
            try:
                import boto3
            except ModuleNotFoundError as exc:
                msg = "S3Storage needs boto3. Install it with 'pip install boto3'."
                raise ImportError(msg) from exc
            try:
                session = boto3.Session(
                    region_name=self.region_name, profile_name=self.profile_name
                )
                self._client = session.client("s3", endpoint_url=self.endpoint_url)
            except _BOTO_ERRORS as exc:
                raise StorageError(f"Failed to create the S3 client: {exc}") from exc
        return self._client

    def _to_key(self, path: str | Path) -> str:
        """Return the S3 key of ``path``."""
        return normalize_path(f"{self.prefix}/{path}")

    def _to_file_key(self, path: str | Path) -> str:
        """Return the S3 key of a file, whose ``path`` cannot be empty."""
        if not normalize_path(path):
            raise ValueError("The path of a file in the storage must not be empty.")
        return self._to_key(path)

    def get_uri(self, path: str | Path) -> str:
        key = self._to_key(path)
        if key:
            return f"s3://{self.bucket}/{key}"
        return f"s3://{self.bucket}"

    def as_container_dict(self) -> dict:
        # The profile exists only on the machine of the Runner.
        return {**self.as_dict(), "profile_name": None}

    def connect(self) -> None:
        self._get_client()

    def close(self) -> bool:
        self._client = None
        return True

    @property
    def is_connected(self) -> bool:
        return self._client is not None

    def put(self, src: str | Path | IO[bytes], dst: str | Path) -> None:
        key = self._to_file_key(dst)
        client = self._get_client()
        try:
            if isinstance(src, str | Path):
                client.upload_file(str(src), self.bucket, key)
            else:
                src.seek(0)
                client.upload_fileobj(src, self.bucket, key)
        except _BOTO_ERRORS as exc:
            raise StorageError(
                f"Failed to upload to s3://{self.bucket}/{key}: {exc}"
            ) from exc

    def get(self, src: str | Path, dst: str | Path | IO[bytes]) -> None:
        key = self._to_file_key(src)
        client = self._get_client()
        try:
            if isinstance(dst, str | Path):
                Path(dst).parent.mkdir(parents=True, exist_ok=True)
                client.download_file(self.bucket, key, str(dst))
            else:
                client.download_fileobj(self.bucket, key, dst)
        except _BOTO_ERRORS as exc:
            if _s3_error_code(exc) in {"404", "NoSuchKey", "NotFound"}:
                raise FileNotFoundError(
                    f"S3 object s3://{self.bucket}/{key} does not exist."
                ) from exc
            raise StorageError(
                f"Failed to download s3://{self.bucket}/{key}: {exc}"
            ) from exc

    def exists(self, path: str | Path) -> bool:
        key = self._to_key(path)
        client = self._get_client()
        try:
            if not key:
                try:
                    client.head_bucket(Bucket=self.bucket)
                except _BOTO_ERRORS as exc:
                    if _s3_error_code(exc) in {"404", "NoSuchBucket", "NotFound"}:
                        return False
                    raise
                return True

            try:
                client.head_object(Bucket=self.bucket, Key=key)
            except _BOTO_ERRORS as exc:
                if _s3_error_code(exc) not in {"404", "NoSuchKey", "NotFound"}:
                    raise
            else:
                return True

            resp = client.list_objects_v2(
                Bucket=self.bucket, Prefix=f"{key}/", MaxKeys=1
            )
            return resp.get("KeyCount", 0) > 0
        except _BOTO_ERRORS as exc:
            raise StorageError(
                f"Failed to check s3://{self.bucket}/{key}: {exc}"
            ) from exc

    def listdir(self, path: str | Path) -> list[str]:
        key = self._to_key(path)
        prefix = f"{key}/" if key else ""
        client = self._get_client()
        names: list[str] = []
        seen: set[str] = set()
        kwargs: dict[str, Any] = {
            "Bucket": self.bucket,
            "Prefix": prefix,
            "Delimiter": "/",
        }
        try:
            while True:
                resp = client.list_objects_v2(**kwargs)
                for obj in resp.get("Contents", []):
                    rel = obj["Key"][len(prefix) :]
                    if rel and rel not in seen:
                        seen.add(rel)
                        names.append(rel)
                for common in resp.get("CommonPrefixes", []):
                    rel = common["Prefix"][len(prefix) :].rstrip("/")
                    if rel and rel not in seen:
                        seen.add(rel)
                        names.append(rel)
                if not resp.get("IsTruncated"):
                    break
                kwargs["ContinuationToken"] = resp["NextContinuationToken"]
        except _BOTO_ERRORS as exc:
            raise StorageError(
                f"Failed to list s3://{self.bucket}/{prefix}: {exc}"
            ) from exc
        return names

    def remove(self, path: str | Path) -> None:
        key = self._to_file_key(path)
        client = self._get_client()
        try:
            client.delete_object(Bucket=self.bucket, Key=key)
        except _BOTO_ERRORS as exc:
            raise StorageError(
                f"Failed to delete s3://{self.bucket}/{key}: {exc}"
            ) from exc

    def rmtree(self, path: str | Path, raise_on_error: bool = False) -> bool:
        key = self._to_key(path)
        if key == self.prefix:
            msg = "Cannot delete the root of the storage (the bucket or the storage prefix)."
            if raise_on_error:
                raise ValueError(msg)
            logger.error(msg)
            return False

        prefix = f"{key}/"
        client = self._get_client()
        keys_to_delete: list[dict[str, str]] = []
        kwargs: dict[str, Any] = {"Bucket": self.bucket, "Prefix": prefix}
        try:
            while True:
                resp = client.list_objects_v2(**kwargs)
                keys_to_delete.extend(
                    {"Key": obj["Key"]} for obj in resp.get("Contents", [])
                )
                if not resp.get("IsTruncated"):
                    break
                kwargs["ContinuationToken"] = resp["NextContinuationToken"]

            delete_errors: list[Any] = []
            for idx in range(0, len(keys_to_delete), _DELETE_BATCH_SIZE):
                chunk = keys_to_delete[idx : idx + _DELETE_BATCH_SIZE]
                del_resp = client.delete_objects(
                    Bucket=self.bucket, Delete={"Objects": chunk, "Quiet": True}
                )
                if del_resp.get("Errors"):
                    delete_errors.extend(del_resp["Errors"])
        except _BOTO_ERRORS as exc:
            if raise_on_error:
                raise StorageError(
                    f"Failed to delete s3://{self.bucket}/{prefix}: {exc}"
                ) from exc
            logger.warning(f"Failed to delete s3://{self.bucket}/{prefix}: {exc}")
            return False

        if delete_errors:
            msg = f"Failed to delete some objects under s3://{self.bucket}/{prefix}: {delete_errors}"
            if raise_on_error:
                raise StorageError(msg)
            logger.warning(msg)
            return False
        return True

    def upload_dir(
        self,
        local_dir: str | Path,
        remote_dir: str | Path,
        skip_files: set[str] | None = None,
    ) -> None:
        base_local = Path(local_dir).resolve()
        if not base_local.is_dir():
            raise FileNotFoundError(f"Local directory does not exist: {base_local}")
        base_key = self._to_key(remote_dir)
        client = self._get_client()
        try:
            for root, _dirs, files in os.walk(base_local):
                for fname in files:
                    fpath = Path(root) / fname
                    # Skip symlinks, which can point to large files of other jobs,
                    # and special files (sockets/FIFOs).
                    if fpath.is_symlink() or not fpath.is_file():
                        continue
                    rel = fpath.relative_to(base_local).as_posix()
                    if skip_files and rel in skip_files:
                        continue
                    key = f"{base_key}/{rel}" if base_key else rel
                    client.upload_file(str(fpath), self.bucket, key)
        except _BOTO_ERRORS as exc:
            raise StorageError(
                f"Failed to upload directory {base_local} to s3://{self.bucket}/{base_key}: {exc}"
            ) from exc

    def download_dir(self, remote_dir: str | Path, local_dir: str | Path) -> None:
        base_local = Path(local_dir).resolve()
        base_key = self._to_key(remote_dir)
        prefix = f"{base_key}/" if base_key else ""
        client = self._get_client()
        kwargs: dict[str, Any] = {"Bucket": self.bucket, "Prefix": prefix}
        try:
            base_local.mkdir(parents=True, exist_ok=True)
            while True:
                resp = client.list_objects_v2(**kwargs)
                for obj in resp.get("Contents", []):
                    key = obj["Key"]
                    rel = key[len(prefix) :]
                    if not rel or rel.endswith("/"):
                        continue
                    target = (base_local / rel).resolve()
                    if base_local not in target.parents:
                        raise StorageError(
                            f"Refusing to write S3 key '{key}' outside target directory '{base_local}'."
                        )
                    target.parent.mkdir(parents=True, exist_ok=True)
                    client.download_file(self.bucket, key, str(target))
                if not resp.get("IsTruncated"):
                    break
                kwargs["ContinuationToken"] = resp["NextContinuationToken"]
        except _BOTO_ERRORS as exc:
            raise StorageError(
                f"Failed to download s3://{self.bucket}/{prefix} to {base_local}: {exc}"
            ) from exc

    def test(self) -> str | None:
        try:
            client = self._get_client()
            client.head_bucket(Bucket=self.bucket)
        except Exception:
            return (
                f"Error accessing S3 bucket '{self.bucket}':\n{traceback.format_exc()}"
            )
        return None

    def __eq__(self, other: object) -> bool:
        if not isinstance(other, S3Storage):
            return False
        return (
            self.bucket == other.bucket
            and self.prefix == other.prefix
            and self.region_name == other.region_name
            and self.profile_name == other.profile_name
            and self.endpoint_url == other.endpoint_url
        )

    def __hash__(self) -> int:
        return hash(
            (
                self.bucket,
                self.prefix,
                self.region_name,
                self.profile_name,
                self.endpoint_url,
            )
        )

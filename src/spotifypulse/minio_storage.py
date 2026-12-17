"""MinIO connection for the SpotifyPulse data lake.

Credentials and endpoint come from .env; bucket names come from
config/settings.yaml. Credentials are never logged or included in errors.
This module never creates buckets.

Write-once rule: put_bytes() refuses to overwrite an existing object unless
overwrite=True is passed explicitly. remove_objects() exists ONLY to clean up
an incomplete batch after a failed ingestion (see bronze_ingestion.py); it
must not be used to change or delete completed data.
"""

from __future__ import annotations

import io
import os
from dataclasses import dataclass, field

import urllib3
from minio import Minio
from minio.error import InvalidResponseError, S3Error, ServerError
from urllib3.util import Retry, Timeout

from spotifypulse.settings import MEDALLION_LAYERS, get_bucket_names, load_env

# Bounded network behaviour (the SDK default waits up to 5 minutes, 5 retries).
CONNECT_TIMEOUT_SECONDS = 5
READ_TIMEOUT_SECONDS = 30
MAX_RETRIES = 2
RETRY_BACKOFF_FACTOR = 0.5
RETRY_STATUS_CODES = (500, 502, 503, 504)

# S3 error codes that mean the credentials are wrong or not allowed.
CREDENTIAL_ERROR_CODES = frozenset(
    {"InvalidAccessKeyId", "SignatureDoesNotMatch", "AccessDenied"}
)

_TRUE_VALUES = frozenset({"true", "1", "yes"})
_FALSE_VALUES = frozenset({"false", "0", "no"})


class MinioStorageError(Exception):
    """Raised when MinIO cannot be configured or reached, or a request fails."""

    def __init__(self, message: str, code: str | None = None) -> None:
        super().__init__(message)
        self.code = code  # S3 error code (e.g. "NoSuchKey") when available


class MinioObjectExistsError(MinioStorageError):
    """Raised when a write would overwrite an existing object (write-once)."""


# Exceptions the MinIO SDK and urllib3 raise for failed requests.
_REQUEST_ERRORS = (S3Error, ServerError, InvalidResponseError, urllib3.exceptions.HTTPError)


@dataclass(frozen=True)
class MinioSettings:
    """MinIO connection settings read from .env."""

    endpoint: str
    access_key: str = field(repr=False)
    secret_key: str = field(repr=False)
    secure: bool = False

    @classmethod
    def from_env(cls) -> MinioSettings:
        """Create settings from MINIO_* variables in the project's .env."""
        load_env()
        endpoint = os.getenv("MINIO_ENDPOINT", "").strip()
        access_key = os.getenv("MINIO_ACCESS_KEY", "").strip()
        secret_key = os.getenv("MINIO_SECRET_KEY", "").strip()
        secure_raw = os.getenv("MINIO_SECURE", "false").strip().lower()

        missing = [
            name
            for name, value in (
                ("MINIO_ENDPOINT", endpoint),
                ("MINIO_ACCESS_KEY", access_key),
                ("MINIO_SECRET_KEY", secret_key),
            )
            if not value
        ]
        if missing:
            raise MinioStorageError(f"Missing MinIO settings in .env: {', '.join(missing)}")

        if endpoint.lower().startswith(("http://", "https://")):
            raise MinioStorageError(
                "MINIO_ENDPOINT must be host:port without http:// or https:// "
                "(use MINIO_SECURE for HTTPS)."
            )

        if secure_raw in _TRUE_VALUES:
            secure = True
        elif secure_raw in _FALSE_VALUES:
            secure = False
        else:
            raise MinioStorageError("MINIO_SECURE must be true or false.")

        return cls(endpoint, access_key, secret_key, secure)


def _build_http_client() -> urllib3.PoolManager:
    """HTTP pool for the MinIO SDK with bounded timeouts and retries.

    Mirrors the SDK's own default PoolManager (certificate verification on,
    retries only for 5xx) but with shorter timeouts and fewer retries.
    """
    pool_kwargs: dict[str, object] = {
        "timeout": Timeout(connect=CONNECT_TIMEOUT_SECONDS, read=READ_TIMEOUT_SECONDS),
        "maxsize": 10,
        "cert_reqs": "CERT_REQUIRED",
        "retries": Retry(
            total=MAX_RETRIES,
            backoff_factor=RETRY_BACKOFF_FACTOR,
            status_forcelist=RETRY_STATUS_CODES,
        ),
    }
    # Same custom CA bundle hook as the SDK; otherwise the system store is used.
    ca_bundle = os.environ.get("SSL_CERT_FILE")
    if ca_bundle:
        pool_kwargs["ca_certs"] = ca_bundle
    return urllib3.PoolManager(**pool_kwargs)


class MinioStorage:
    """Connection to the SpotifyPulse MinIO data lake."""

    def __init__(self, settings: MinioSettings, buckets: dict[str, str]) -> None:
        unknown = set(buckets) - set(MEDALLION_LAYERS)
        if unknown:
            raise ValueError(f"Unknown medallion layers: {', '.join(sorted(unknown))}")
        self._endpoint = settings.endpoint
        self._secure = settings.secure
        self._buckets = dict(buckets)
        self._client = Minio(
            settings.endpoint,
            access_key=settings.access_key,
            secret_key=settings.secret_key,
            secure=settings.secure,
            http_client=_build_http_client(),
        )

    @classmethod
    def from_config(cls) -> MinioStorage:
        """Create a connection from .env (credentials) and settings.yaml (buckets)."""
        return cls(MinioSettings.from_env(), get_bucket_names())

    @property
    def client(self) -> Minio:
        """The underlying MinIO SDK client (for upload code in later steps)."""
        return self._client

    @property
    def endpoint(self) -> str:
        return self._endpoint

    @property
    def secure(self) -> bool:
        return self._secure

    def bucket(self, layer: str) -> str:
        """Return the bucket name for a medallion layer, e.g. "bronze"."""
        try:
            return self._buckets[layer]
        except KeyError:
            raise ValueError(
                f"Unknown layer {layer!r}; expected one of {', '.join(MEDALLION_LAYERS)}."
            ) from None

    def check_connection(self) -> dict[str, bool]:
        """Check (read-only) that each configured bucket exists.

        Returns {layer: exists}. Never creates buckets.
        """
        results: dict[str, bool] = {}
        for layer, bucket_name in self._buckets.items():
            try:
                results[layer] = self._client.bucket_exists(bucket_name)
            except _REQUEST_ERRORS as exc:
                raise self._translate_error(exc, f"checking bucket {bucket_name}") from None
        return results

    def list_object_names(self, layer: str, prefix: str) -> list[str]:
        """Return all object names under a prefix in the layer's bucket (read-only).

        Lists recursively and returns the names sorted.
        """
        bucket_name = self.bucket(layer)
        try:
            return sorted(
                obj.object_name
                for obj in self._client.list_objects(bucket_name, prefix=prefix, recursive=True)
                if obj.object_name
            )
        except _REQUEST_ERRORS as exc:
            raise self._translate_error(exc, f"listing {prefix}") from None

    def object_exists(self, layer: str, object_name: str) -> bool:
        """Return True if the object exists in the layer's bucket (read-only)."""
        bucket_name = self.bucket(layer)
        try:
            self._client.stat_object(bucket_name, object_name)
        except S3Error as exc:
            if exc.code == "NoSuchKey":
                return False
            raise self._translate_error(exc, f"checking {object_name}") from None
        except _REQUEST_ERRORS as exc:
            raise self._translate_error(exc, f"checking {object_name}") from None
        return True

    def put_bytes(
        self,
        layer: str,
        object_name: str,
        data: bytes,
        content_type: str = "application/octet-stream",
        metadata: dict[str, str] | None = None,
        *,
        overwrite: bool = False,
    ) -> None:
        """Upload bytes as one object in the layer's bucket.

        Write-once: raises MinioObjectExistsError if the object already exists,
        unless overwrite=True. Metadata values must be US-ASCII (SDK rule); they
        are stored as x-amz-meta-* headers.
        """
        bucket_name = self.bucket(layer)
        if not overwrite and self.object_exists(layer, object_name):
            raise MinioObjectExistsError(
                f"Object already exists (write-once): {bucket_name}/{object_name}"
            )
        try:
            self._client.put_object(
                bucket_name,
                object_name,
                io.BytesIO(data),
                length=len(data),
                content_type=content_type,
                metadata=metadata,
            )
        except _REQUEST_ERRORS as exc:
            raise self._translate_error(exc, f"uploading {object_name}") from None

    def get_bytes(self, layer: str, object_name: str) -> bytes:
        """Download one object from the layer's bucket and return its bytes."""
        bucket_name = self.bucket(layer)
        response = None
        try:
            response = self._client.get_object(bucket_name, object_name)
            return response.read()
        except _REQUEST_ERRORS as exc:
            raise self._translate_error(exc, f"downloading {object_name}") from None
        finally:
            if response is not None:
                response.close()
                response.release_conn()

    def remove_objects(self, layer: str, object_names: list[str]) -> list[str]:
        """Delete objects and return the names that could NOT be deleted.

        WRITE-ONCE EXCEPTION: use this ONLY to clean up an incomplete batch
        after a failed ingestion (a batch without a manifest). Never use it to
        change or delete completed data. Never raises for individual
        failures, so the caller can report leftovers.
        """
        bucket_name = self.bucket(layer)
        failed: list[str] = []
        for object_name in object_names:
            try:
                self._client.remove_object(bucket_name, object_name)
            except _REQUEST_ERRORS:
                failed.append(object_name)
        return failed

    def _translate_error(self, exc: Exception, action: str) -> MinioStorageError:
        """Turn an SDK/urllib3 exception into a MinioStorageError without secrets."""
        if isinstance(exc, S3Error):
            if exc.code in CREDENTIAL_ERROR_CODES:
                return MinioStorageError(
                    "MinIO rejected the credentials. "
                    "Check MINIO_ACCESS_KEY / MINIO_SECRET_KEY in .env.",
                    exc.code,
                )
            return MinioStorageError(f"MinIO error while {action}: {exc.code}", exc.code)
        if isinstance(exc, (ServerError, InvalidResponseError)):
            return MinioStorageError(
                f"MinIO returned an unexpected response while {action}: {type(exc).__name__}"
            )
        return MinioStorageError(
            f"Cannot connect to MinIO at {self._endpoint} while {action} "
            f"({type(exc).__name__}). Is the container running?"
        )


if __name__ == "__main__":
    # Manual check: read-only bucket existence checks. Never prints credentials.
    storage = MinioStorage.from_config()
    print(f"MinIO endpoint: {storage.endpoint} (secure={storage.secure})")
    for layer_name, exists in storage.check_connection().items():
        status = "OK (exists)" if exists else "MISSING"
        print(f"  {layer_name:<7} {storage.bucket(layer_name):<22} {status}")

import json
import os
import resource
import shutil
import time
from datetime import datetime
from pathlib import Path
from typing import List
from urllib.request import urlopen

from hotglue_singer_sdk import Tap, Stream, typing as th

from tap_mock.auth import MockOAuthAuthenticator
from tap_mock.streams import CustomersStream, OpportunitiesStream

JOB_ID = os.getenv("JOB_ID")
LOCAL_ROOT = f"/home/hotglue/{JOB_ID}"
SYNC_OUTPUT_PATH = f"{LOCAL_ROOT}/sync-output"
MIB = 1024**2


def _cgroup_memory() -> tuple[int, Path] | None:
    """Return the bounded cgroup limit in bytes and its usage file, if visible."""
    cgroup = Path("/sys/fs/cgroup")
    for limit_path, usage_path in (
        ("memory.max", "memory.current"),
        ("memory/memory.limit_in_bytes", "memory/memory.usage_in_bytes"),
    ):
        limit_file = cgroup / limit_path
        if limit_file.is_file():
            limit = limit_file.read_text().strip()
            if limit != "max" and 0 < int(limit) <= 64 * 1024 * MIB:
                return int(limit), cgroup / usage_path
    return None


def _memory_limit() -> tuple[int, Path | None]:
    """Return the limit in bytes, falling back to ECS when cgroups are hidden."""
    cgroup_memory = _cgroup_memory()
    if cgroup_memory is not None:
        return cgroup_memory

    metadata_uri = os.environ.get("ECS_CONTAINER_METADATA_URI_V4")
    if metadata_uri:
        with urlopen(f"{metadata_uri}/task", timeout=3) as response:
            limit = int(json.load(response)["Limits"]["Memory"])
        if 0 < limit <= 64 * 1024:
            return limit * MIB, None
    raise RuntimeError("OOM test requires a container memory limit of at most 64 GiB")


def _has_prior_oom() -> bool:
    """Read the OOM count recorded across attempts of this Hotglue job."""
    import boto3

    details = boto3.client("s3").get_object(
        Bucket=os.environ["ENV_ID"], Key=f"{os.environ['JOB_ROOT']}/job-details.json"
    )
    with details["Body"] as body:
        return json.load(body).get("memory_failure_qty", 0) > 0


def _trigger_oom(limit: int, usage_file: Path | None) -> None:
    """Commit memory pages until the kernel kills the tap or it reaches the bound."""
    chunk_size = min(16 * MIB, max(MIB, limit // 100))
    page_size = os.sysconf("SC_PAGE_SIZE")
    sample_at = limit * (0.92 if usage_file is not None else 0.75)
    chunks = []
    sampled = False
    for _ in range(limit // chunk_size + 1):
        chunk = bytearray(chunk_size)
        for offset in range(0, chunk_size, page_size):
            chunk[offset] = 1
        chunks.append(chunk)
        if not sampled:
            usage = (
                int(usage_file.read_text())
                if usage_file is not None
                else resource.getrusage(resource.RUSAGE_SELF).ru_maxrss * 1024
            )
            if usage > sample_at:
                # Give Hotglue's one-second sampler time to record the peak RSS.
                time.sleep(2)
                sampled = True
    raise RuntimeError("OOM test reached its allocation bound without a container OOM")


class TapMock(Tap):
    """Mock Singer Tap for testing purposes."""

    name = "tap-mock"
    config_jsonschema = th.PropertiesList(
        th.Property("auth_type", th.StringType(), required=True),
        th.Property("client_id", th.StringType()),
        th.Property("client_secret", th.StringType()),
        th.Property("refresh_token", th.StringType()),
        th.Property("rotate_refresh_token", th.BooleanType()),
        th.Property("api_key", th.StringType()),
        th.Property("records_qty", th.IntegerType()),
        th.Property("base_date", th.StringType()),
        th.Property("sync_test_mode", th.StringType()),
        th.Property("oom_at_or_below_mib", th.IntegerType()),
    ).to_dict()

    def __init__(self, *args, **kwargs):
        super().__init__(*args, **kwargs)
        self.copy_json_files_to_sync_output()
        self._validate_settings()

    @classmethod
    def access_token_support(cls, connector=None):
        return MockOAuthAuthenticator, "https://mock.invalid/oauth/token"

    def copy_json_files_to_sync_output(self):
        """Copy all JSON files from current working directory to SYNC_OUTPUT_PATH."""
        current_dir = os.getcwd()

        try:
            items = os.listdir(current_dir)

            json_files = []
            for item in items:
                if item.endswith('.json') and os.path.isfile(os.path.join(current_dir, item)):
                    json_files.append(item)

            if json_files:
                for json_file in sorted(json_files):
                    source_path = os.path.join(current_dir, json_file)
                    dest_path = os.path.join(SYNC_OUTPUT_PATH, f".test.{json_file}")

                    try:
                        shutil.copy2(source_path, dest_path)
                    except Exception:
                        pass  # Silently handle copy errors

        except (FileNotFoundError, PermissionError, Exception):
            pass  # Silently handle all errors

    def _validate_settings(self):
        """Validate the configuration."""
        if self.config.get("auth_type") not in ["oauth", "api_key"]:
            raise ValueError("auth_type must be either 'oauth' or 'api_key'")

        if self.config.get("auth_type") == "oauth":
            required_oauth_keys = ["client_id", "client_secret"]
            for key in required_oauth_keys:
                if key not in self.config:
                    raise ValueError(f"OAuth config missing required key: {key}")

        if self.config.get("auth_type") == "api_key":
            if "api_key" not in self.config:
                raise ValueError("API key config missing required key: 'api_key'")

        # Validate records_qty if provided
        if "records_qty" in self.config:
            records_qty = self.config["records_qty"]
            if not isinstance(records_qty, int) or records_qty < 0:
                raise ValueError("records_qty must be a non-negative integer")

        # Validate base_date if provided
        if "base_date" in self.config:
            base_date = self.config["base_date"]
            if not isinstance(base_date, str):
                raise ValueError("base_date must be a string in ISO format")
            try:
                datetime.fromisoformat(base_date.replace('Z', '+00:00'))
            except ValueError:
                raise ValueError("base_date must be a valid datetime in ISO format")

    def _authenticate(self):
        """Authenticate based on auth_type."""
        if self.config.get("auth_type") == "oauth":
            self._fetch_access_token_from_hotglue()
        else:
            self._authenticate_api_key()

    def _fetch_access_token_from_hotglue(self):
        """Get an access token through the SDK OAuth flow, which calls the Hotglue access token endpoint."""
        authenticator = MockOAuthAuthenticator(stream=_AuthStream(self))
        authenticator.update_access_token()
        self.logger.info(f"Fetched access token: {authenticator.access_token}")

    def _authenticate_api_key(self):
        """Simulate API key authentication."""
        self.logger.info("Authenticating with API key...")
        api_key = self.config.get("api_key")
        if api_key:
            self.logger.info(f"Using API key: {api_key[:10]}...")
        else:
            self.logger.info("No API key provided")
        self.logger.info("API key authentication successful")

    def discover_streams(self) -> List[Stream]:
        return [
            CustomersStream(self),
            OpportunitiesStream(self),
        ]

    def sync_all(self) -> None:
        """Emit mock records or simulate the configured sync failure."""
        try:
            mode = self.config.get("sync_test_mode", "ok")
            if mode in ("always_oom", "oom_then_fail"):
                threshold = self.config.get("oom_at_or_below_mib") if mode == "oom_then_fail" else None
                if mode == "always_oom" or threshold is not None or not _has_prior_oom():
                    limit, usage_file = _memory_limit()
                    if threshold is None or limit <= threshold * MIB:
                        self.logger.info("Triggering test OOM at a %d MiB limit", limit // MIB)
                        _trigger_oom(limit, usage_file)
            if mode in ("fail", "oom_then_fail"):
                raise RuntimeError("403 Forbidden (synthetic sync test failure)")
            if mode != "ok":
                raise ValueError(f"Unknown sync_test_mode: {mode}")
            self._authenticate()
            super().sync_all()
        finally:
            self.copy_json_files_to_sync_output()


class _AuthStream:
    """Stand-in for a stream, which the authenticator needs."""

    def __init__(self, tap: Tap):
        self._tap = tap
        self.tap_name = tap.name
        self.config = tap.config
        self.logger = tap.logger


if __name__ == "__main__":
    TapMock.cli()

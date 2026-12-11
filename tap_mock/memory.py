"""Detect memory limits and trigger real OOMs for Tap Mock retry tests."""

from __future__ import annotations

import json
import os
import resource
import time
from pathlib import Path
from urllib.request import urlopen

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


def memory_limit() -> tuple[int, Path | None]:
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


def has_prior_oom() -> bool:
    """Read the OOM count recorded across attempts of this Hotglue job."""
    import boto3

    details = boto3.client("s3").get_object(
        Bucket=os.environ["ENV_ID"], Key=f"{os.environ['JOB_ROOT']}/job-details.json"
    )
    with details["Body"] as body:
        return json.load(body).get("memory_failure_qty", 0) > 0


def trigger_oom(limit: int, usage_file: Path | None) -> None:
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

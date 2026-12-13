"""What this container may use (cgroup limits), not what the host machine has.

On UCloud, os.cpu_count() and `free` report the whole physical host (e.g. 248 cores, 754 GB),
while the job only gets the machine type it asked for (e.g. 16 vCPU, 48 GB).

    python3 cluster/resources.py   ->  "<cores> <memory GiB>"
"""
from __future__ import annotations

import os


def cores() -> int:
    try:
        quota, period = open("/sys/fs/cgroup/cpu.max").read().split()
        if quota != "max":
            return max(1, int(int(quota) / int(period)))
    except (OSError, ValueError):
        pass
    try:
        q = int(open("/sys/fs/cgroup/cpu/cpu.cfs_quota_us").read())
        p = int(open("/sys/fs/cgroup/cpu/cpu.cfs_period_us").read())
        if q > 0:
            return max(1, q // p)
    except (OSError, ValueError):
        pass
    return len(os.sched_getaffinity(0))


def memory_bytes() -> int:
    host = os.sysconf("SC_PAGE_SIZE") * os.sysconf("SC_PHYS_PAGES")
    for path in ("/sys/fs/cgroup/memory.max", "/sys/fs/cgroup/memory/memory.limit_in_bytes"):
        try:
            v = open(path).read().strip()
            if v != "max" and int(v) < host:
                return int(v)
        except (OSError, ValueError):
            pass
    return host


if __name__ == "__main__":
    print(cores(), int(memory_bytes() / 2**30))

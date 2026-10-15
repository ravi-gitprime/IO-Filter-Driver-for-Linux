# SPDX-License-Identifier: GPL-2.0
"""
rkseed - a manager's seeds on the storage share: the layout every tool agrees on.

  <root>/<node>/seed-<epoch>.raw.part   being written by the hypervisor (QEMU backup)
  <root>/<node>/seed-<epoch>.json       what the seed is: time, size, VM config, IPs
  <root>/<node>/seed-<epoch>.raw        complete; the storage host makes it sparse
                                        and immutable (+i), then keeps the newest
                                        KEEP of them and removes older ones
  <root>/<node>/seed.json               progress of the current/last seed run

A .raw name appears only by rename after the copy finished and was synced,
so a .raw file is always a whole, point-in-time disk image.
"""
import json
import os
import re

KEEP = 2
SEED_RE = re.compile(r"^seed-(\d+)\.raw$")


def write_json(path, obj):
    tmp = path + ".tmp"
    with open(tmp, "w") as f:
        json.dump(obj, f, indent=1)
        f.flush()
        os.fsync(f.fileno())
    os.replace(tmp, path)


def load_json(path, default=None):
    try:
        with open(path) as f:
            return json.load(f)
    except Exception:
        return default


def seeds(nd):
    """Complete seeds of a node dir, oldest first: [(epoch, raw_path, meta_path)]."""
    try:
        names = os.listdir(nd)
    except OSError:
        return []
    out = []
    for n in names:
        m = SEED_RE.match(n)
        if m:
            t = int(m.group(1))
            out.append((t, os.path.join(nd, n), os.path.join(nd, "seed-%d.json" % t)))
    return sorted(out)


def latest(nd):
    s = seeds(nd)
    return s[-1] if s else None


def is_seed_dir(nd):
    try:
        return any(SEED_RE.match(n) or n.endswith(".raw.part") or n == "seed.json"
                   for n in os.listdir(nd))
    except OSError:
        return False

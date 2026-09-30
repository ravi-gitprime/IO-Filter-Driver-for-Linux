#!/usr/bin/env python3
# SPDX-License-Identifier: GPL-2.0
"""
rkcdp-compact — give back the zero blocks in this node's replica.raw.

Runs ON THE NFS SERVER, over ssh, because punching holes from the client did
not free anything (30 Sep 2026: a client-side PUNCH_HOLE sweep took a replica
from 27 GB to 42 GB). `cp --sparse=always` on the server's own filesystem
writes only non-zero blocks; then the copy replaces the original.

Sequence:
  1. .rebuild.lock  -> rkcdpd parks records, stops touching replica.raw
  2. wait for state PAUSED
  3. ssh root@<server> cp --sparse=always replica.raw replica.new; mv
  4. remove the lock -> rkcdpd resumes, applies what was parked

Needs root ssh from this manager to the NFS server (rkcdp-seed already
needs it to the hypervisor host; add the server the same way).
"""
import json, os, subprocess, sys, time

CONF = "/etc/rkcdp/rkcdp.conf"


def log(m):
    sys.stderr.write("rkcdp-compact: %s\n" % m); sys.stderr.flush()


def main():
    conf = json.load(open(CONF))
    node = conf.get("node") or os.uname().nodename
    root = os.path.join(conf.get("journal", "/replication/_kvmdr/rkcdp"), node)
    replica = os.path.join(root, "replica.raw")
    lock = os.path.join(root, ".rebuild.lock")
    if not os.path.exists(replica):
        log("no replica.raw for %s" % node); return 2

    # where does this file live on the server?  findmnt -> "server:/export" + relpath
    out = subprocess.run(["findmnt", "-n", "-o", "SOURCE,TARGET", "-T", replica],
                         capture_output=True, text=True).stdout.split()
    if len(out) != 2 or ":" not in out[0]:
        log("replica is not on NFS (%s)" % " ".join(out)); return 2
    server, export = out[0].split(":", 1)
    remote = os.path.join(export, os.path.relpath(replica, out[1]))
    before = os.stat(replica).st_blocks * 512 >> 20

    open(lock, "w").write("compact %d\n" % os.getpid())
    try:
        t0 = time.time()
        while time.time() - t0 < 120:
            st = json.load(open("/run/rkcdp/status.json")) if os.path.exists("/run/rkcdp/status.json") else {}
            if st.get("state") == "PAUSED":
                break
            time.sleep(1)
        else:
            log("rkcdpd did not pause"); return 3
        total = os.stat(replica).st_size >> 20
        log("sparse-copying %s on %s (%d MiB allocated, %d MiB file)" % (remote, server, before, total))
        ssh = ["ssh", "-o", "BatchMode=yes", "-o", "StrictHostKeyChecking=no", "root@" + server]
        proc = subprocess.Popen(ssh + ["set -e; cp --sparse=always %s %s.new && mv -f %s.new %s" % ((remote,) * 4)],
                                stdout=subprocess.PIPE, stderr=subprocess.PIPE, text=True)
        # progress: the .new file's logical size grows as cp advances
        t0 = time.time()
        while proc.poll() is None:
            time.sleep(5)
            try:
                done = os.stat(replica + ".new").st_size >> 20
            except FileNotFoundError:
                continue
            rate = done / max(time.time() - t0, 1)
            eta = int((total - done) / rate) if rate > 0 else 0
            log("%5.1f%%  %d / %d MiB  %.0f MB/s  ~%d min left" % (done * 100 / max(total, 1), done, total, rate, eta // 60))
        if proc.returncode != 0:
            log("server copy failed: %s" % (proc.stderr.read() or "").strip()[:200]); return 4
    finally:
        os.unlink(lock)
    after = os.stat(replica).st_blocks * 512 >> 20
    log("done: %d -> %d MiB allocated" % (before, after))
    return 0


if __name__ == "__main__":
    sys.exit(main())

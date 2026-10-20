#!/usr/bin/env python3
# SPDX-License-Identifier: GPL-2.0
"""
rkcdp-store - runs ON THE STORAGE HOST (the NFS server), as root. It makes
every node's recovery points tamper-proof from the nodes themselves.

  rkcdp-store run      [--root /repo/_kvmdr/rkcdp] [--window 86400]   daemon
  rkcdp-store check    [--root ...]                      lock state per node
  rkcdp-store release  <node> [--root ...]   unlock a node dir so it can be
                                             removed (unpair); stops guarding it

Why it works (Linux kernel, verified in fs/nfsd/vfs.c and fs/namei.c):
  * an immutable file (+i) cannot be written, truncated, chmod'ed, renamed,
    unlinked or hard-linked - nfsd refuses WRITE/SETATTR (nfsd_permission),
    the VFS refuses unlink/rename (may_delete); this holds for root on an
    NFS client, which has no way to change the flag: NFS carries no
    command for it
  * an append-only directory (+a) accepts new files but none can be removed
    or renamed out of it (may_delete: IS_APPEND(dir)), nor can the
    directory itself be removed or renamed
So for each <node>/:
  journal/          +a   segments can be added, never removed
  closed segments   +i   every segment except the newest (the one rkcdpd
                         appends to; it rolls every ~30 s, so at most the
                         last half-minute is ever unlocked)
  base.raw          +i   the oldest point
  base.meta         +i
  fold.stage        +i   only while a fold is unfinished (a crash mid-fold)
A node - or ransomware with root on both managers - can stop writing, or
add junk, but cannot erase or alter any point older than the open segment.

Seed-only nodes (Manager Recovery today: <node>/seed-<t>.raw, see rkseed.py)
need no journal: each complete seed and its .json are made immutable the
moment they appear; the newest 2 are kept, an older one is removed only once
both newer ones are locked; a .part abandoned for 6 h is removed.

Retention moves here too: only this daemon may unlock. Every minute it folds
points older than --window into base.raw (unlock base + the segments being
dropped, fold, relock). It never folds while a recovery holds a lease.
It writes <node>/store.json as a heartbeat; rkcdpd sees it and stops doing
retention itself.

This needs a Linux NFS server with an ext4/xfs export. A NAS appliance
(NetApp, Synology, ...) cannot run it: use its own immutable snapshots.
"""
import argparse
import fcntl
import json
import os
import struct
import sys
import time

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
import rkjournal as J  # noqa: E402
import rkseed as S  # noqa: E402

FS_IOC_GETFLAGS = 0x80086601
FS_IOC_SETFLAGS = 0x40086602
FS_IMMUTABLE_FL = 0x00000010
FS_APPEND_FL = 0x00000020
RESERVED = {"rebuild", "bootstrap"}


def log(msg):
    sys.stderr.write("rkcdp-store: %s\n" % msg)
    sys.stderr.flush()


def _flags_fd(path):
    return os.open(path, os.O_RDONLY | os.O_NONBLOCK | (os.O_DIRECTORY if os.path.isdir(path) else 0))


def get_flags(path):
    fd = _flags_fd(path)
    try:
        buf = fcntl.ioctl(fd, FS_IOC_GETFLAGS, struct.pack("l", 0))
        return struct.unpack("l", buf)[0]
    finally:
        os.close(fd)


def set_flag(path, flag, on):
    """chattr +/-i or +/-a, without shelling out. Returns True if changed."""
    fd = _flags_fd(path)
    try:
        cur = struct.unpack("l", fcntl.ioctl(fd, FS_IOC_GETFLAGS, struct.pack("l", 0)))[0]
        new = (cur | flag) if on else (cur & ~flag)
        if new == cur:
            return False
        fcntl.ioctl(fd, FS_IOC_SETFLAGS, struct.pack("l", new))
        return True
    finally:
        os.close(fd)


def is_journal_dir(d):
    return os.path.isdir(os.path.join(d, "journal")) and os.path.exists(os.path.join(d, "base.raw"))


def is_node_dir(d):
    return is_journal_dir(d) or S.is_seed_dir(d)


PART_STALE_SEC = 6 * 3600


def immutable(p):
    try:
        return bool(get_flags(p) & FS_IMMUTABLE_FL)
    except OSError:
        return False


def lock_seeds(d, now, keep=S.KEEP):
    """Seed-only node: every complete seed (and its .json) immutable at once;
    keep the newest `keep`, remove older ones - but only once every newer seed
    is locked, so a node never has fewer than `keep` safe seeds. A .part left
    by a host that died mid-copy is removed after PART_STALE_SEC.
    Returns the number of changes."""
    n = 0
    seeds = S.seeds(d)
    for _t, raw, meta in seeds:
        n += set_flag(raw, FS_IMMUTABLE_FL, True)
        if os.path.exists(meta):
            n += set_flag(meta, FS_IMMUTABLE_FL, True)
    old, newest = seeds[:-keep] if keep else seeds, seeds[-keep:] if keep else []
    if old and all(immutable(raw) for _t, raw, _m in newest):
        for _t, raw, meta in old:
            for p in (raw, meta):
                if os.path.exists(p):
                    set_flag(p, FS_IMMUTABLE_FL, False)
                    os.unlink(p)
                    n += 1
            log("%s: removed old seed %s (keeping the newest %d)" % (os.path.basename(d), os.path.basename(raw), keep))
    for name in os.listdir(d):
        if name.endswith(".raw.part"):
            p = os.path.join(d, name)
            try:
                if now - os.stat(p).st_mtime > PART_STALE_SEC:
                    os.unlink(p)
                    log("%s: removed abandoned %s" % (os.path.basename(d), name))
                    n += 1
            except OSError:
                pass
    return n


def node_dirs(root):
    if not os.path.isdir(root):
        return []
    return [os.path.join(root, n) for n in sorted(os.listdir(root))
            if n not in RESERVED and not n.startswith(".") and is_node_dir(os.path.join(root, n))]


def released(d):
    return os.path.exists(os.path.join(d, ".released"))


def lock_node(d, now=None):
    """Bring a node dir to the locked state. Returns the number of changes."""
    if released(d):
        return 0
    if not is_journal_dir(d):
        return lock_seeds(d, time.time() if now is None else now)
    n = 0
    jd = J.seg_dir(d)
    n += set_flag(jd, FS_APPEND_FL, True)
    segs = J.segments(d)
    for p in segs[:-1]:                      # the newest is rkcdpd's open segment
        n += set_flag(p, FS_IMMUTABLE_FL, True)
    for name in ("base.raw", "base.meta", J.STAGE):
        p = os.path.join(d, name)
        if os.path.exists(p):
            n += set_flag(p, FS_IMMUTABLE_FL, True)
    return n


def fold_locked(d, window_sec, now):
    """Retention for one node: unlock only what the fold touches, fold, relock."""
    if J.leased(d, now):
        return None
    meta = J.read_meta(d)
    target = meta.get("folding_to")         # finish an interrupted fold first
    if not target:
        old = [s for s, t in J.checkpoints(d) if t is not None and t <= now - window_sec]
        if not old:
            return None
        target = old[-1]
    segs = J.segments(d)
    drop = []
    for i, p in enumerate(segs[:-1]):
        if int(os.path.basename(segs[i + 1])[4:24]) - 1 <= target:
            drop.append(p)
    base, bmeta, jd = (os.path.join(d, "base.raw"), os.path.join(d, "base.meta"), J.seg_dir(d))
    try:
        set_flag(base, FS_IMMUTABLE_FL, False)
        if os.path.exists(bmeta):
            set_flag(bmeta, FS_IMMUTABLE_FL, False)
        stage = os.path.join(d, J.STAGE)
        if os.path.exists(stage):
            set_flag(stage, FS_IMMUTABLE_FL, False)     # finishing a crashed fold
        set_flag(jd, FS_APPEND_FL, False)
        for p in drop:
            set_flag(p, FS_IMMUTABLE_FL, False)
        J.fold(d, target)
    finally:
        lock_node(d)
    return target


def heartbeat(d, window_sec, now):
    p = os.path.join(d, "store.json")
    tmp = p + ".tmp"
    hb = {"locked": not released(d), "time": now, "host": os.uname().nodename}
    if is_journal_dir(d):
        hb["window_sec"] = window_sec
    else:
        hb["seeds"] = [{"file": os.path.basename(raw), "time": t, "locked": immutable(raw)}
                       for t, raw, _m in S.seeds(d)]
    with open(tmp, "w") as f:
        json.dump(hb, f)
    os.replace(tmp, p)


def run(root, window_sec, interval=5, fold_every=60, once=False, clock=time.time):
    last_fold = {}
    log("guarding %s (window %ds)" % (root, window_sec))
    while True:
        now = clock()
        for d in node_dirs(root):
            name = os.path.basename(d)
            try:
                if released(d):
                    continue
                n = lock_node(d, now)
                if n:
                    log("%s: locked %d item(s)" % (name, n))
                if is_journal_dir(d) and now - last_fold.get(d, 0) >= fold_every:
                    last_fold[d] = now
                    t = fold_locked(d, window_sec, now)
                    if t:
                        log("%s: folded to seq %d" % (name, t))
                heartbeat(d, window_sec, now)
            except Exception as e:
                log("%s: %s" % (name, e))
        if once:
            return
        time.sleep(interval)


def check(root):
    bad = 0
    for d in node_dirs(root):
        if not is_journal_dir(d):
            sd = S.seeds(d)
            open_ = [os.path.basename(r) for _t, r, _m in sd if not immutable(r)]
            state = "released" if released(d) else (
                "UNLOCKED: " + ", ".join(open_) if open_ else ("LOCKED" if sd else "NO SEED"))
            bad += bool(open_) and not released(d)
            print("%-12s %s  (%d seed(s)%s)" % (os.path.basename(d), state, len(sd),
                  ", newest %s" % time.strftime("%Y-%m-%d %H:%M", time.localtime(sd[-1][0])) if sd else ""))
            continue
        segs = J.segments(d)
        issues = []
        if not get_flags(J.seg_dir(d)) & FS_APPEND_FL:
            issues.append("journal/ not append-only")
        open_ = [p for p in segs[:-1] if not get_flags(p) & FS_IMMUTABLE_FL]
        if open_:
            issues.append("%d closed segment(s) not immutable" % len(open_))
        for name in ("base.raw", "base.meta", J.STAGE):
            p = os.path.join(d, name)
            if os.path.exists(p) and not get_flags(p) & FS_IMMUTABLE_FL:
                issues.append("%s not immutable" % name)
        state = "released" if released(d) else ("LOCKED" if not issues else "UNLOCKED: " + "; ".join(issues))
        bad += bool(issues) and not released(d)
        print("%-12s %s  (%d segments, %d points)" % (os.path.basename(d), state, len(segs), len(J.checkpoints(d))))
    return 1 if bad else 0


def release(root, node):
    d = os.path.join(root, node)
    if not is_node_dir(d):
        raise SystemExit("%s is not a node dir" % d)
    open(os.path.join(d, ".released"), "w").close()
    if not is_journal_dir(d):
        for _t, raw, meta in S.seeds(d):
            for p in (raw, meta):
                if os.path.exists(p):
                    set_flag(p, FS_IMMUTABLE_FL, False)
        print("%s released: no longer guarded; it can be removed" % node)
        return
    set_flag(J.seg_dir(d), FS_APPEND_FL, False)
    for p in J.segments(d):
        set_flag(p, FS_IMMUTABLE_FL, False)
    for name in ("base.raw", "base.meta", J.STAGE):
        p = os.path.join(d, name)
        if os.path.exists(p):
            set_flag(p, FS_IMMUTABLE_FL, False)
    print("%s released: no longer guarded; it can be removed" % node)


def main():
    ap = argparse.ArgumentParser(prog="rkcdp-store")
    sub = ap.add_subparsers(dest="cmd", required=True)
    r = sub.add_parser("run")
    r.add_argument("--window", type=float, default=86400)
    r.add_argument("--once", action="store_true")
    sub.add_parser("check")
    rel = sub.add_parser("release")
    rel.add_argument("node")
    for p in (r, rel, sub.choices["check"]):
        p.add_argument("--root", default="/repo/_kvmdr/rkcdp")
    a = ap.parse_args()
    if os.geteuid() != 0:
        raise SystemExit("rkcdp-store must run as root on the storage host")
    if a.cmd == "run":
        run(a.root, a.window, once=a.once)
    elif a.cmd == "check":
        sys.exit(check(a.root))
    else:
        release(a.root, a.node)


if __name__ == "__main__":
    import rkver
    rkver.handle_argv("rkcdp-store")
    main()

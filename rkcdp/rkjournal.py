# SPDX-License-Identifier: GPL-2.0
"""
rkjournal - per-node CDP journal: base.raw + append-only write log.

  <node>/base.raw          the disk as of base.meta["folded_seq"]
  <node>/base.meta         {"folded_seq": N, "time": T}
  <node>/journal/seg-<first seq, 20 digits>.jnl   append-only segments

Record = 40-byte header + data:
  magic "RKJ1" | type u8 | pad 3 | seq u64 | time f64 | offset u64 | length u32 | crc32 u32
  type W (1): a write of `length` bytes at `offset`; crc covers the data.
  type C (2): a checkpoint - the filesystem was frozen at `time`; recoverable.
  type Z (3): `length` bytes at `offset` became zero (discard / write-zeroes); no data.

Point T (a checkpoint seq) = base.raw + every W with folded_seq < seq <= T,
applied in seq order. Nothing is ever rewritten: fold applies old records into
base.raw, records folded_seq, and only then deletes whole segments, so a crash
at any moment leaves every remaining checkpoint intact (re-folding is
idempotent).
"""
import json
import os
import struct
import zlib

MAGIC = b"RKJ1"
HDR = struct.Struct("<4sB3xQdQII")
W, C, Z = 1, 2, 3
SEG_BYTES = 256 << 20
BLOCK = 4 << 20


class JournalError(Exception):
    pass


def seg_dir(node_dir):
    return os.path.join(node_dir, "journal")


def segments(node_dir):
    d = seg_dir(node_dir)
    if not os.path.isdir(d):
        return []
    names = sorted(n for n in os.listdir(d) if n.startswith("seg-") and n.endswith(".jnl"))
    return [os.path.join(d, n) for n in names]


def read_meta(node_dir):
    try:
        with open(os.path.join(node_dir, "base.meta")) as f:
            return json.load(f)
    except FileNotFoundError:
        return {"folded_seq": 0, "time": None}


def write_meta(node_dir, meta):
    p = os.path.join(node_dir, "base.meta")
    tmp = p + ".tmp"
    with open(tmp, "w") as f:
        json.dump(meta, f)
        f.flush()
        os.fsync(f.fileno())
    os.replace(tmp, p)
    _fsync_dir(node_dir)


def _fsync_dir(d):
    fd = os.open(d, os.O_RDONLY)
    try:
        os.fsync(fd)
    finally:
        os.close(fd)


# ------------------------------------------------------------------ writer
class Writer:
    """Append records. Not thread-safe: one writer per node (rkcdpd)."""

    def __init__(self, node_dir, seg_bytes=SEG_BYTES, seg_sec=None, clock=None):
        """seg_sec: also roll a non-empty segment this often. The storage host
        locks only closed segments, so this bounds how much of the journal is
        ever unlocked (rkcdp-store)."""
        import time as _t
        self.node_dir = node_dir
        self.seg_bytes = seg_bytes
        self.seg_sec = seg_sec
        self.clock = clock or _t.time
        self.opened = 0.0
        os.makedirs(seg_dir(node_dir), exist_ok=True)
        self.fd = None
        self.size = 0
        self._cut_torn_tail()
        self.last_seq = last_seq(node_dir)

    def _cut_torn_tail(self):
        """A crash mid-append leaves a partial record at the end of the last
        segment; cut it so new records are not hidden behind it."""
        segs = segments(self.node_dir)
        if not segs:
            return
        good = 0
        for p, sm, ok in _walk(self.node_dir):
            if p == segs[-1] and ok:
                good = sm["end"]
        if os.path.getsize(segs[-1]) > good:
            try:
                os.truncate(segs[-1], good)
            except PermissionError:
                pass                        # locked by the store; readers stop at a torn end

    def _open(self, seq):
        if self.fd is not None:
            os.fsync(self.fd)
            os.close(self.fd)
        # always a NEW file (O_EXCL): never append to something already there -
        # a planted file under the next name would swallow our records
        base = os.path.join(seg_dir(self.node_dir), "seg-%020d" % seq)
        for k in range(1000):
            p = base + (".jnl" if k == 0 else "-%d.jnl" % k)
            try:
                self.fd = os.open(p, os.O_WRONLY | os.O_CREAT | os.O_EXCL | os.O_APPEND, 0o644)
                break
            except FileExistsError:
                continue
        else:
            raise JournalError("cannot create a segment for seq %d" % seq)
        self.size = 0
        self.opened = self.clock()
        _fsync_dir(seg_dir(self.node_dir))

    def _append(self, rtype, seq, t, off, data, length=None):
        if seq <= self.last_seq:
            raise JournalError("seq %d not after %d" % (seq, self.last_seq))
        if (self.fd is None or self.size >= self.seg_bytes or
                (self.seg_sec and self.size and self.clock() - self.opened >= self.seg_sec)):
            self._open(seq)
        ln = len(data) if length is None else length
        hdr = HDR.pack(MAGIC, rtype, seq, t, off, ln, zlib.crc32(data))
        try:
            os.write(self.fd, hdr + data)
        except PermissionError:
            # the storage host locked our open segment (something newer
            # appeared in the journal dir): carry on in a fresh one
            os.close(self.fd)
            self.fd = None
            self._open(seq)
            os.write(self.fd, hdr + data)
        self.size += HDR.size + len(data)
        self.last_seq = seq

    def write(self, seq, t, offset, data):
        self._append(W, seq, t, offset, bytes(data))

    def zero(self, seq, t, offset, length):
        self._append(Z, seq, t, offset, b"", length)

    def checkpoint(self, seq, t):
        """Call while the filesystem is frozen and every write before it is appended."""
        self._append(C, seq, t, 0, b"")
        self.sync()

    def sync(self):
        if self.fd is not None:
            os.fsync(self.fd)

    def close(self):
        if self.fd is not None:
            os.fsync(self.fd)
            os.close(self.fd)
            self.fd = None


# ------------------------------------------------------------------ reader
def iter_records(node_dir, with_data=False, warn=None):
    """Yield (rtype, seq, time, offset, length, path, data_pos[, data]) in seq order.
    A torn tail on the LAST segment ends iteration. A segment that is not one
    of ours - its name does not match its first record, or it does not
    continue the sequence - is skipped (warn(msg) is called): a compromised
    node can add files to the journal but must not be able to make the real
    ones unreadable. Damage inside a genuine segment still raises."""
    segs = segments(node_dir)
    prev = -1
    for i, p in enumerate(segs):
        last = i == len(segs) - 1
        try:
            named = int(os.path.basename(p)[4:24])
        except ValueError:
            named = -1
        n = 0
        bad = None
        with open(p, "rb") as f:
            pos = 0
            while True:
                hdr = f.read(HDR.size)
                if not hdr:
                    break
                if len(hdr) < HDR.size:
                    bad = "short header"
                else:
                    magic, rtype, seq, t, off, ln, crc = HDR.unpack(hdr)
                    if magic != MAGIC or rtype not in (W, C, Z):
                        bad = "bad header"
                    else:
                        dlen = ln if rtype == W else 0
                        data = f.read(dlen)
                        if len(data) < dlen:
                            bad = "short data"
                        elif zlib.crc32(data) != crc:
                            bad = "crc mismatch"
                        elif n == 0 and seq != named:
                            bad = "first seq %d does not match name" % seq
                        elif seq <= prev:
                            bad = "seq %d does not follow %d" % (seq, prev)
                if bad:
                    break
                rec = (rtype, seq, t, off, ln, p, pos + HDR.size)
                yield rec + (data,) if with_data else rec
                n += 1
                prev = seq
                pos += HDR.size + dlen
        if bad in ("short header", "short data"):
            bad = None                      # torn end: a crash mid-append, then a roll
        if bad and n == 0:
            if warn:
                warn("skipping %s: %s" % (os.path.basename(p), bad))
            continue                        # foreign or empty-garbage segment
        if bad and not last:
            raise JournalError("%s at %s+%d" % (bad, p, pos))


# Per-segment summaries, cached by (inode, size, mtime). A closed segment never
# changes (rkcdp-store makes it immutable), so it is read and CRC-checked once
# per process; after that only the open segment - at most ~30 s of writes - is
# read again. Listing points used to read and CRC every byte of the journal on
# every call: rkcdp-store does that once a minute per node, and on 12 Oct a
# 2.7 GB journal read off the Pi's SD card every minute wedged the Pi.
_SEG_CACHE = {}


def _seg_summary(p):
    """One segment on its own: {n, first, last, end, cps, bad}. n = records up
    to the first bad one; end = file offset just past record n; cps = its
    checkpoints [(seq, time)]; bad = why the scan stopped early, or None."""
    st = os.stat(p)
    key = (st.st_ino, st.st_size, st.st_mtime_ns)
    hit = _SEG_CACHE.get(p)
    if hit and hit[0] == key:
        return hit[1]
    try:
        named = int(os.path.basename(p)[4:24])
    except ValueError:
        named = -1
    sm = {"n": 0, "first": None, "last": None, "end": 0, "cps": [], "bad": None}
    prev = -1
    with open(p, "rb") as f:
        pos = 0
        while True:
            hdr = f.read(HDR.size)
            if not hdr:
                break
            bad = None
            if len(hdr) < HDR.size:
                bad = "short header"
            else:
                magic, rtype, seq, t, off, ln, crc = HDR.unpack(hdr)
                if magic != MAGIC or rtype not in (W, C, Z):
                    bad = "bad header"
                else:
                    dlen = ln if rtype == W else 0
                    data = f.read(dlen)
                    if len(data) < dlen:
                        bad = "short data"
                    elif zlib.crc32(data) != crc:
                        bad = "crc mismatch"
                    elif sm["n"] == 0 and seq != named:
                        bad = "first seq %d does not match name" % seq
                    elif seq <= prev:
                        bad = "seq %d does not follow %d" % (seq, prev)
            if bad:
                sm["bad"] = bad
                break
            if sm["n"] == 0:
                sm["first"] = seq
            if rtype == C:
                sm["cps"].append((seq, t))
            sm["n"] += 1
            sm["last"] = prev = seq
            pos += HDR.size + dlen
            sm["end"] = pos
    _SEG_CACHE[p] = (key, sm)
    return sm


def _walk(node_dir, warn=None):
    """Yield (path, summary, accepted) for every segment, applying the same
    cross-segment rules as iter_records: a segment that does not start after
    the previous one, or whose first record is bad, is foreign and skipped;
    damage inside an accepted segment that is not the last raises."""
    segs = segments(node_dir)
    live = set(segs)
    for p in list(_SEG_CACHE):
        if p.startswith(seg_dir(node_dir)) and p not in live:
            del _SEG_CACHE[p]                   # folded away
    prev = -1
    for i, p in enumerate(segs):
        sm = _seg_summary(p)
        bad = sm["bad"]
        if bad in ("short header", "short data"):
            bad = None                          # torn end: a crash mid-append, then a roll
        if sm["n"] == 0 or sm["first"] <= prev:
            why = bad or ("seq %d does not follow %d" % (sm["first"], prev) if sm["n"] else None)
            if why and warn:
                warn("skipping %s: %s" % (os.path.basename(p), why))
            yield p, sm, False
            continue
        if bad and i != len(segs) - 1:
            raise JournalError("%s at %s+%d" % (bad, p, sm["end"]))
        yield p, sm, True
        prev = sm["last"]


def last_seq(node_dir):
    s = read_meta(node_dir)["folded_seq"]
    for _p, sm, ok in _walk(node_dir):
        if ok:
            s = sm["last"]
    return s


def checkpoints(node_dir):
    """[(seq, time)] of every recoverable point still in the journal, oldest first.
    The base itself (folded_seq) is also a point when it has a time."""
    meta = read_meta(node_dir)
    floor = meta.get("folding_to")          # a fold was interrupted: base is past
    pts = [(meta["folded_seq"], meta["time"])] if meta.get("time") and not floor else []
    for _p, sm, ok in _walk(node_dir):
        if ok:
            pts += [(q, t) for q, t in sm["cps"]
                    if q > meta["folded_seq"] and (not floor or q >= floor)]
    return pts


# ------------------------------------------------------------------ point view
class ExtentMap:
    """[start, end) -> (path, file_pos of start); later inserts win.
    Bucketed by 1 MiB so an insert only touches the few extents in its own
    buckets: 264k random writes index in ~2.7 s instead of ~7.8 s."""
    B = 1 << 20

    def __init__(self):
        self.buckets = {}           # bucket -> sorted [(start, end, path, pos)]
        self.n = 0

    def insert(self, start, end, path, pos):
        b0, b1 = start // self.B, (end - 1) // self.B
        for b in range(b0, b1 + 1):
            s, e = max(start, b * self.B), min(end, (b + 1) * self.B)
            q = None if path is None else pos + (s - start)
            old = self.buckets.get(b, [])
            new = []
            for (os_, oe, op, oq) in old:
                if oe <= s or os_ >= e:
                    new.append((os_, oe, op, oq))
                    continue
                if os_ < s:
                    new.append((os_, s, op, oq))
                if oe > e:
                    new.append((e, oe, op, None if op is None else oq + (e - os_)))
            new.append((s, e, path, q))
            new.sort()
            self.n += len(new) - len(old)
            self.buckets[b] = new

    def covering(self, off, ln):
        end = off + ln
        for b in range(off // self.B, (end - 1) // self.B + 1):
            for s, e, p, q in self.buckets.get(b, ()):
                if s < end and e > off:
                    yield s, e, p, q

    def paths(self):
        return {p for lst in self.buckets.values() for _, _, p, _ in lst if p is not None}

    def __len__(self):
        return self.n


class PointView:
    """Read-only view of the disk at checkpoint `seq` (None = latest checkpoint)."""

    def __init__(self, node_dir, seq=None, tail=False):
        """tail=True: every journaled write, checkpoint or not (rkcdpd's own
        resync compare; never offered as a recovery point)."""
        self.node_dir = node_dir
        meta = read_meta(node_dir)
        if tail:
            seq, self.time = float("inf"), None
        else:
            pts = checkpoints(node_dir)
            if not pts:
                raise JournalError("no recoverable point")
            if seq is None:
                seq = pts[-1][0]
            if seq not in {p[0] for p in pts}:
                raise JournalError("seq %d is not a checkpoint" % seq)
            self.time = dict(pts)[seq]
        self.seq = seq
        self.base = os.open(os.path.join(node_dir, "base.raw"), os.O_RDONLY)
        self.size = os.fstat(self.base).st_size
        self.map = ExtentMap()
        for rtype, rseq, _t, off, ln, path, pos in iter_records(node_dir):
            if rseq > seq:
                break
            if rtype in (W, Z) and rseq > meta["folded_seq"] and ln:
                self.map.insert(off, off + ln, path if rtype == W else None, pos)
        self._fds = {p: os.open(p, os.O_RDONLY) for p in self.map.paths()}

    def _fd(self, path):
        fd = self._fds.get(path)
        if fd is None:
            fd = self._fds[path] = os.open(path, os.O_RDONLY)
        return fd

    def read(self, off, ln):
        ln = max(0, min(ln, self.size - off))
        out = bytearray(os.pread(self.base, ln, off).ljust(ln, b"\0"))
        for s, e, p, q in self.map.covering(off, ln):
            a, b = max(s, off), min(e, off + ln)
            out[a - off:b - off] = (bytes(b - a) if p is None
                                    else os.pread(self._fd(p), b - a, q + (a - s)))
        return bytes(out)

    def export(self, target, progress=None, target_zeroed=True):
        """Write the whole point to `target` (file or block device)."""
        fd = os.open(target, os.O_WRONLY | os.O_CREAT, 0o644)
        try:
            zero = bytes(BLOCK)
            done = 0
            while done < self.size:
                n = min(BLOCK, self.size - done)
                buf = self.read(done, n)
                if not (target_zeroed and buf == zero[:n]):
                    os.pwrite(fd, buf, done)
                done += n
                if progress:
                    progress(done, self.size)
            if os.path.isfile(target):
                os.ftruncate(fd, self.size)
            os.fsync(fd)
        finally:
            os.close(fd)

    def close(self):
        os.close(self.base)
        for fd in self._fds.values():
            os.close(fd)


# ------------------------------------------------------------------ retention
def fold(node_dir, upto_seq, progress=None):
    """Apply every write up to checkpoint `upto_seq` into base.raw, then drop
    the segments that hold nothing newer. Crash-safe at every step."""
    meta = read_meta(node_dir)
    if upto_seq <= meta["folded_seq"]:
        return
    pts = dict(checkpoints(node_dir))
    if upto_seq not in pts:
        raise JournalError("seq %d is not a checkpoint" % upto_seq)
    if meta.get("folding_to", upto_seq) != upto_seq:
        raise JournalError("an interrupted fold to %d must finish first" % meta["folding_to"])
    # from here base.raw stops matching folded_seq: hide every point below upto_seq
    write_meta(node_dir, dict(meta, folding_to=upto_seq))
    base = os.open(os.path.join(node_dir, "base.raw"), os.O_WRONLY)
    try:
        for rtype, seq, _t, off, _ln, _p, _pos, data in iter_records(node_dir, with_data=True):
            if seq > upto_seq:
                break
            if seq <= meta["folded_seq"]:
                continue
            if rtype == W:
                os.pwrite(base, data, off)
            elif rtype == Z:
                done = 0
                while done < _ln:
                    n = min(BLOCK, _ln - done)
                    os.pwrite(base, bytes(n), off + done)
                    done += n
                if progress:
                    progress(seq, upto_seq)
        os.fsync(base)
    finally:
        os.close(base)
    write_meta(node_dir, {"folded_seq": upto_seq, "time": pts[upto_seq]})
    segs = segments(node_dir)
    for i, p in enumerate(segs[:-1]):          # never delete the open segment
        nxt_first = int(os.path.basename(segs[i + 1])[4:24])
        if nxt_first - 1 <= upto_seq:
            os.remove(p)
    _fsync_dir(seg_dir(node_dir))


LEASE_SEC = 120


def lease(node_dir, name, now):
    """Mark a view as in use (rebuild / NBD export). Refresh every 30 s."""
    d = os.path.join(node_dir, "leases")
    os.makedirs(d, exist_ok=True)
    p = os.path.join(d, name)
    with open(p, "w") as f:
        f.write(str(now))
    return p


def leased(node_dir, now):
    d = os.path.join(node_dir, "leases")
    if not os.path.isdir(d):
        return False
    for n in os.listdir(d):
        try:
            with open(os.path.join(d, n)) as f:
                if now - float(f.read().strip() or 0) < LEASE_SEC:
                    return True
        except (OSError, ValueError):
            pass
    return False


def retain(node_dir, window_sec, now):
    """Fold to the newest checkpoint older than the window (finishing any
    interrupted fold first)."""
    if leased(node_dir, now):
        return                                  # a recovery is reading: never move the base under it
    pending = read_meta(node_dir).get("folding_to")
    if pending:
        fold(node_dir, pending)
    old = [s for s, t in checkpoints(node_dir) if t is not None and t <= now - window_sec]
    if old:
        fold(node_dir, old[-1])

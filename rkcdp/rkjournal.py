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
  type D (4): a write, stored compactly; `length` is the stored payload size,
              the crc covers it. Payload: DHDR (logical length, n units), n DUNIT
              (kind, start relative to offset, length, stored length), then
              the n blobs. A unit is literal (raw or zlib) or XOR (zlib of the
              XOR with the bytes' previous content in the journal).

Why D: a block device only ever sees whole pages, and an idle Linux node
rewrites the same few pages (journald's index and header, Postgres WAL pages)
every few seconds, changing a handful of bytes each time. On 12 Oct tgt11
journaled 385 MB of which only 59 MB were distinct pages; as compressed XOR
against each page's previous version the same writes are 17 MB.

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
from collections import OrderedDict

MAGIC = b"RKJ1"
HDR = struct.Struct("<4sB3xQdQII")
W, C, Z, D = 1, 2, 3, 4
DATA_TYPES = (W, D)                # records followed by a payload
SEG_BYTES = 256 << 20
BLOCK = 4 << 20
PAGE = 4096
DHDR = struct.Struct("<II")         # logical length, number of units
DUNIT = struct.Struct("<BIII")      # kind, start (relative to offset), length, stored length
U_RAW, U_ZLIB, U_XOR = 0, 1, 2
CACHE_PAGES = 8192                  # writer: last version of up to this many pages (32 MiB)
MAX_CHAIN = 64                      # writer: a full page is stored whole after this many XORs
STAGE = "fold.stage"


def _xor(a, b):
    return (int.from_bytes(a, "little") ^ int.from_bytes(b, "little")).to_bytes(len(a), "little")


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

    def __init__(self, node_dir, seg_bytes=SEG_BYTES, seg_sec=None, clock=None,
                 delta=True, cache_pages=CACHE_PAGES, max_chain=MAX_CHAIN):
        """seg_sec: also roll a non-empty segment this often. The storage host
        locks only closed segments, so this bounds how much of the journal is
        ever unlocked (rkcdp-store).
        delta: store writes as D records (compressed, XOR against the page's
        previous version when it is cached); False = plain W records."""
        import time as _t
        self.node_dir = node_dir
        self.seg_bytes = seg_bytes
        self.seg_sec = seg_sec
        self.clock = clock or _t.time
        self.opened = 0.0
        os.makedirs(seg_dir(node_dir), exist_ok=True)
        self.fd = None
        self.size = 0
        self.delta = delta
        self.cache_pages = cache_pages
        self.max_chain = max_chain
        # page -> [bytearray(PAGE) = its content at the journal's tail,
        #          XORs stored since it was last stored whole]
        self.pages = OrderedDict()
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
        data = bytes(data)
        if not self.delta or not data:
            self._append(W, seq, t, offset, data)
            return
        payload, updates = self._encode(offset, data)
        self._append(D, seq, t, offset, payload)
        self._remember(updates)

    def _encode(self, offset, data):
        """Split the write into page slices; a slice of a cached page is an
        XOR against its cached content (unless a full page whose chain is long:
        then it is stored whole, so readers never walk a long chain). Adjacent
        slices of the same kind form one unit."""
        end = offset + len(data)
        slices = []                         # [kind, start, end]
        updates = []                        # (page, lo, hi, kind, full)
        pos = offset
        while pos < end:
            p = pos // PAGE
            ps = p * PAGE
            pe = min(ps + PAGE, end)
            full = pos == ps and pe == ps + PAGE
            c = self.pages.get(p)
            kind = "X" if c is not None and (not full or c[1] < self.max_chain) else "L"
            if slices and slices[-1][0] == kind:
                slices[-1][2] = pe
            else:
                slices.append([kind, pos, pe])
            updates.append((p, pos - ps, pe - ps, kind, full, data[pos - offset:pe - offset]))
            pos = pe
        table, blobs = [], []
        for kind, a, b in slices:
            raw = data[a - offset:b - offset]
            if kind == "X":
                prev = bytearray()
                q = a
                while q < b:
                    p = q // PAGE
                    hi = min(b, (p + 1) * PAGE)
                    prev += self.pages[p][0][q - p * PAGE:hi - p * PAGE]
                    q = hi
                blob, k = zlib.compress(_xor(raw, bytes(prev)), 1), U_XOR
            else:
                z = zlib.compress(raw, 1)
                blob, k = (z, U_ZLIB) if len(z) < len(raw) else (raw, U_RAW)
            table.append(DUNIT.pack(k, a - offset, b - a, len(blob)))
            blobs.append(blob)
        return DHDR.pack(len(data), len(table)) + b"".join(table) + b"".join(blobs), updates

    def _remember(self, updates):
        for p, lo, hi, kind, full, new in updates:
            c = self.pages.get(p)
            if full:
                if c is None:
                    c = self.pages[p] = [bytearray(new), 0]
                else:
                    c[0][:] = new
                    c[1] = 0 if kind == "L" else c[1] + 1
            elif c is not None:
                c[0][lo:hi] = new
                if kind == "X":
                    c[1] += 1
            if c is not None:
                self.pages.move_to_end(p)
        while len(self.pages) > self.cache_pages:
            self.pages.popitem(last=False)

    def zero(self, seq, t, offset, length):
        self._append(Z, seq, t, offset, b"", length)
        if not self.pages or not length:
            return
        end = offset + length
        p0, p1 = offset // PAGE, (end - 1) // PAGE
        keys = ([p for p in self.pages if p0 <= p <= p1] if p1 - p0 > len(self.pages)
                else [p for p in range(p0, p1 + 1) if p in self.pages])
        for p in keys:
            ps = p * PAGE
            lo, hi = max(offset, ps) - ps, min(end, ps + PAGE) - ps
            c = self.pages[p]
            c[0][lo:hi] = bytes(hi - lo)
            if lo == 0 and hi == PAGE:
                c[1] = 0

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
                    if magic != MAGIC or rtype not in (W, C, Z, D):
                        bad = "bad header"
                    else:
                        dlen = ln if rtype in DATA_TYPES else 0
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
                if magic != MAGIC or rtype not in (W, C, Z, D):
                    bad = "bad header"
                else:
                    dlen = ln if rtype in DATA_TYPES else 0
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
KL, KC, KO = "L", "C", "O"          # literal raw / literal zlib / zeros


class ExtentMap:
    """[start, end) -> payload; later inserts win. payload =
    (kind, path, file pos, stored length, start of the unit on disk, seq).
    Bucketed by 1 MiB so an insert only touches the few extents in its own
    buckets: 264k random writes index in ~2.7 s instead of ~7.8 s."""
    B = 1 << 20

    def __init__(self):
        self.buckets = {}           # bucket -> sorted [(start, end, payload)]
        self.n = 0

    def insert(self, start, end, pl):
        b0, b1 = start // self.B, (end - 1) // self.B
        for b in range(b0, b1 + 1):
            s, e = max(start, b * self.B), min(end, (b + 1) * self.B)
            old = self.buckets.get(b, [])
            new = []
            for (os_, oe, opl) in old:
                if oe <= s or os_ >= e:
                    new.append((os_, oe, opl))
                    continue
                if os_ < s:
                    new.append((os_, s, opl))
                if oe > e:
                    new.append((e, oe, opl))
            new.append((s, e, pl))
            new.sort(key=lambda x: x[0])
            self.n += len(new) - len(old)
            self.buckets[b] = new

    def covering(self, off, ln):
        end = off + ln
        for b in range(off // self.B, (end - 1) // self.B + 1):
            for s, e, pl in self.buckets.get(b, ()):
                if s < end and e > off:
                    yield s, e, pl

    def items(self):
        for b in sorted(self.buckets):
            yield from self.buckets[b]

    def paths(self):
        return {pl[1] for lst in self.buckets.values() for _, _, pl in lst if pl[1] is not None}

    def __len__(self):
        return self.n


class PageIndex:
    """Every write with lo_seq < seq <= hi_seq. Literal and zero data as
    ranges (latest wins); XOR units per page, in order, kept only for pages
    whose latest whole-page literal is older (a whole-page literal makes the
    earlier XORs irrelevant). XOR units with seq <= x_after are left out
    (their pages come from the fold stage)."""

    def __init__(self, node_dir, lo_seq, hi_seq, x_after=0):
        self.ext = ExtentMap()
        self.x = {}                 # page -> [(seq, start, end, path, pos, stored)]
        for rtype, rseq, _t, off, ln, path, pos, data in iter_records(node_dir, with_data=True):
            if rseq > hi_seq:
                break
            if rseq <= lo_seq or not ln:
                continue
            if rtype == W:
                self._lit(off, off + ln, (KL, path, pos, ln, off, rseq))
            elif rtype == Z:
                self._lit(off, off + ln, (KO, None, 0, 0, off, rseq))
            elif rtype == D:
                self._delta(off, rseq, path, pos, data, x_after)

    def _lit(self, s, e, pl):
        self.ext.insert(s, e, pl)
        p0, p1 = (s + PAGE - 1) // PAGE, e // PAGE      # pages wholly inside
        if p1 > p0 and self.x:
            if p1 - p0 > len(self.x):
                for p in [k for k in self.x if p0 <= k < p1]:
                    del self.x[p]
            else:
                for p in range(p0, p1):
                    self.x.pop(p, None)

    def _delta(self, off, rseq, path, pos, data, x_after):
        if len(data) < DHDR.size:
            raise JournalError("D record %d: short payload" % rseq)
        ln, nu = DHDR.unpack_from(data, 0)
        q = DHDR.size + nu * DUNIT.size
        bp = pos + q
        for i in range(nu):
            k, rs, rl, sl = DUNIT.unpack_from(data, DHDR.size + i * DUNIT.size)
            if rs + rl > ln or q + sl > len(data) or not rl:
                raise JournalError("D record %d: bad unit %d" % (rseq, i))
            s, e = off + rs, off + rs + rl
            if k == U_RAW:
                self._lit(s, e, (KL, path, bp, sl, s, rseq))
            elif k == U_ZLIB:
                self._lit(s, e, (KC, path, bp, sl, s, rseq))
            elif k == U_XOR:
                if rseq > x_after:
                    u = (rseq, s, e, path, bp, sl)
                    for p in range(s // PAGE, (e - 1) // PAGE + 1):
                        self.x.setdefault(p, []).append(u)
            else:
                raise JournalError("D record %d: unit kind %d" % (rseq, k))
            q += sl
            bp += sl
        if q != len(data):
            raise JournalError("D record %d: payload size" % rseq)

    def paths(self):
        return self.ext.paths() | {u[3] for lst in self.x.values() for u in lst}

    def __len__(self):
        return len(self.ext) + len(self.x)


def _write_stage(node_dir, upto, pages):
    """pages: {page: bytes}. Atomic: a crash leaves no stage or a whole one."""
    p = os.path.join(node_dir, STAGE)
    tmp = p + ".tmp"
    body = bytearray(struct.pack("<8sQQ", b"RKSTAGE1", upto, len(pages)))
    for pg in sorted(pages):
        body += struct.pack("<QI", pg, len(pages[pg])) + pages[pg]
    body += struct.pack("<I", zlib.crc32(body))
    with open(tmp, "wb") as f:
        f.write(body)
        f.flush()
        os.fsync(f.fileno())
    os.replace(tmp, p)
    _fsync_dir(node_dir)


def _read_stage(node_dir, upto):
    try:
        with open(os.path.join(node_dir, STAGE), "rb") as f:
            body = f.read()
    except FileNotFoundError:
        raise JournalError("fold to %d is pending but %s is missing" % (upto, STAGE))
    if len(body) < 28 or struct.unpack("<I", body[-4:])[0] != zlib.crc32(body[:-4]):
        raise JournalError("%s is damaged" % STAGE)
    magic, s_upto, n = struct.unpack_from("<8sQQ", body, 0)
    if magic != b"RKSTAGE1" or s_upto != upto:
        raise JournalError("%s is for seq %d, not %d" % (STAGE, s_upto, upto))
    pages, q = {}, 24
    for _ in range(n):
        pg, ln = struct.unpack_from("<QI", body, q)
        q += 12
        pages[pg] = bytes(body[q:q + ln])
        q += ln
    return pages


class PointView:
    """Read-only view of the disk at checkpoint `seq` (None = latest checkpoint)."""
    CACHE = 4096                    # decompressed units kept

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
        # mid-fold (folding_to set), base.raw is part old, part new: every
        # literal from folded_seq on is re-applied (idempotent), and pages with
        # XORs come from the stage (their content at folding_to) instead
        self.folding = meta.get("folding_to") or 0
        self.stage = _read_stage(node_dir, self.folding) if self.folding else {}
        self.base = os.open(os.path.join(node_dir, "base.raw"), os.O_RDONLY)
        self.size = os.fstat(self.base).st_size
        self.map = PageIndex(node_dir, meta["folded_seq"], seq, x_after=self.folding)
        self._fds = {}
        self._cache = OrderedDict()

    def _fd(self, path):
        fd = self._fds.get(path)
        if fd is None:
            fd = self._fds[path] = os.open(path, os.O_RDONLY)
        return fd

    def _lit_bytes(self, s, e, pl, a, b):
        kind, path, pos, stored, ustart, _seq = pl
        if kind == KO:
            return bytes(b - a)
        if kind == KL:
            return os.pread(self._fd(path), b - a, pos + (a - ustart))
        return self._unit_slice(path, pos, stored, ustart, a, b)

    def _unit_slice(self, path, pos, stored, ustart, a, b):
        key = (path, pos)
        got = self._cache.get(key)
        if got is None:
            got = zlib.decompress(os.pread(self._fd(path), stored, pos))
            self._cache[key] = got
            if len(self._cache) > self.CACHE:
                self._cache.popitem(last=False)
        else:
            self._cache.move_to_end(key)
        if b - ustart > len(got):
            raise JournalError("unit at %s+%d shorter than its range" % (path, pos))
        return got[a - ustart:b - ustart]

    def read(self, off, ln):
        ln = max(0, min(ln, self.size - off))
        if not ln:
            return b""
        end = off + ln
        out = bytearray(os.pread(self.base, ln, off).ljust(ln, b"\0"))
        segs = list(self.map.ext.covering(off, ln))

        def lay(s, e, pl):
            a, b = max(s, off), min(e, end)
            out[a - off:b - off] = self._lit_bytes(s, e, pl, a, b)

        for s, e, pl in segs:                       # up to the fold point
            if pl[5] <= self.folding:
                lay(s, e, pl)
        for pg in range(off // PAGE, (end - 1) // PAGE + 1):
            st = self.stage.get(pg)                 # content at folding_to
            if st is not None:
                a, b = max(pg * PAGE, off), min(pg * PAGE + len(st), end)
                if a < b:
                    out[a - off:b - off] = st[a - pg * PAGE:b - pg * PAGE]
        for s, e, pl in segs:                       # after it
            if pl[5] > self.folding:
                lay(s, e, pl)
        units = {}
        for pg in range(off // PAGE, (end - 1) // PAGE + 1):
            for u in self.map.x.get(pg, ()):
                units[u] = None
        for u in sorted(units, key=lambda u: u[0]):
            useq, us, ue, path, pos, stored = u
            a, b = max(us, off), min(ue, end)
            if a >= b:
                continue
            delta = self._unit_slice(path, pos, stored, us, a, b)
            # an XOR applies to bytes whose latest literal is older than it
            q = a
            for s, e, pl in sorted((x for x in segs if x[0] < b and x[1] > a), key=lambda x: x[0]):
                s2, e2 = max(s, a), min(e, b)
                if q < s2:
                    out[q - off:s2 - off] = _xor(bytes(out[q - off:s2 - off]), delta[q - a:s2 - a])
                if pl[5] < useq:
                    out[s2 - off:e2 - off] = _xor(bytes(out[s2 - off:e2 - off]), delta[s2 - a:e2 - a])
                q = max(q, e2)
            if q < b:
                out[q - off:b - off] = _xor(bytes(out[q - off:b - off]), delta[q - a:b - a])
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
def fold(node_dir, upto_seq, progress=None, _stop=None):
    """Apply every write up to checkpoint `upto_seq` into base.raw, then drop
    the segments that hold nothing newer. Crash-safe at every step, and
    idempotent: an XOR must never be applied twice, so
      1. the final content (at upto_seq) of every page an XOR touches is
         computed while base.raw is untouched and written to fold.stage,
         atomically; only then is folding_to recorded
      2. base.raw gets the final literal/zero data (rewriting it is harmless)
         and the stage pages; then folded_seq, then the stage and old
         segments go.
    A crash in 1 leaves base.raw and the meta untouched; in 2, the redo
    rewrites the same final bytes. _stop: test hook ("stage", "base")."""
    meta = read_meta(node_dir)
    if upto_seq <= meta["folded_seq"]:
        return
    pts = dict(checkpoints(node_dir))
    if upto_seq not in pts:
        raise JournalError("seq %d is not a checkpoint" % upto_seq)
    if meta.get("folding_to", upto_seq) != upto_seq:
        raise JournalError("an interrupted fold to %d must finish first" % meta["folding_to"])
    if not meta.get("folding_to"):
        v = PointView(node_dir, upto_seq)
        try:
            pages = {pg: v.read(pg * PAGE, PAGE) for pg in v.map.x}
        finally:
            v.close()
        _write_stage(node_dir, upto_seq, pages)
        if _stop == "stage":
            return
        # from here base.raw stops matching folded_seq: hide every point below upto_seq
        write_meta(node_dir, dict(meta, folding_to=upto_seq))
    stage = _read_stage(node_dir, upto_seq)
    idx = PageIndex(node_dir, meta["folded_seq"], upto_seq, x_after=upto_seq)
    base = os.open(os.path.join(node_dir, "base.raw"), os.O_WRONLY)
    rd = PointView.__new__(PointView)               # just its unit readers
    rd._fds, rd._cache = {}, OrderedDict()
    try:
        items = list(idx.ext.items())
        for i, (s, e, pl) in enumerate(items):
            q = s
            while q < e:
                n = min(BLOCK, e - q)
                os.pwrite(base, rd._lit_bytes(s, e, pl, q, q + n), q)
                q += n
            if _stop == "base" and i == len(items) // 2:
                return
            if progress:
                progress(i + 1, len(items) + 1)
        for pg, data in stage.items():
            os.pwrite(base, data, pg * PAGE)
        os.fsync(base)
    finally:
        os.close(base)
        for fd in rd._fds.values():
            os.close(fd)
    write_meta(node_dir, {"folded_seq": upto_seq, "time": pts[upto_seq]})
    os.remove(os.path.join(node_dir, STAGE))
    _fsync_dir(node_dir)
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

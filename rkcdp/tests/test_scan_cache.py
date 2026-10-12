"""Listing points must not re-read the journal.

12 Oct: rkcdp-store listed every node's points once a minute by reading and
CRC-checking every byte of the journal; a 2.7 GB journal read off the Pi's
SD card every minute wedged the Pi. Closed segments never change, so each is
read once; after that only the open segment is read again.
"""
import builtins, os, random, sys, tempfile
sys.path.insert(0, os.path.join(os.path.dirname(__file__), ".."))
import rkjournal as J
import test_rkjournal as T


def old_checkpoints(d):
    """The previous implementation, kept as the reference answer."""
    meta = J.read_meta(d)
    floor = meta.get("folding_to")
    pts = [(meta["folded_seq"], meta["time"])] if meta.get("time") and not floor else []
    pts += [(r[1], r[2]) for r in J.iter_records(d)
            if r[0] == J.C and r[1] > meta["folded_seq"] and (not floor or r[1] >= floor)]
    return pts


def old_last_seq(d):
    s = J.read_meta(d)["folded_seq"]
    for r in J.iter_records(d):
        s = r[1]
    return s


class Reads:
    """Count bytes read from journal segments."""
    def __enter__(self):
        self.n = 0
        real = builtins.open
        me = self

        class F:
            def __init__(s, f): s.f = f
            def read(s, k=-1):
                b = s.f.read(k); me.n += len(b); return b
            def __enter__(s): return s
            def __exit__(s, *a): s.f.close()
            def __getattr__(s, a): return getattr(s.f, a)

        def counting(p, mode="r", *a, **k):
            f = real(p, mode, *a, **k)
            return F(f) if str(p).endswith(".jnl") and "b" in mode else f
        J.open = counting
        return self

    def __exit__(self, *a):
        del J.open


def same_answer(d):
    J._SEG_CACHE.clear()
    assert J.checkpoints(d) == old_checkpoints(d)
    assert J.last_seq(d) == old_last_seq(d)
    assert J.checkpoints(d) == old_checkpoints(d)      # from the cache too


def test_same_as_before():
    for seed in range(5):
        d, _ = T.run(seed)
        same_answer(d)


def test_torn_tail_and_foreign_segment():
    d, _ = T.run(11)
    segs = J.segments(d)
    with open(segs[-1], "ab") as f:                     # torn: half a header
        f.write(J.MAGIC + b"\x01")
    same_answer(d)
    junk = os.path.join(J.seg_dir(d), "seg-%020d.jnl" % 5)   # planted, out of order
    with open(junk, "wb") as f:
        f.write(os.urandom(4096))
    same_answer(d)
    warned = []
    list(J._walk(d, warn=warned.append))
    assert warned, "foreign segment not reported"


def test_mid_segment_damage_still_raises():
    d, _ = T.run(12)
    segs = J.segments(d)
    seen = {}
    target = None
    for rt, _q, _t, _o, ln, path, dpos in J.iter_records(d):
        seen[path] = seen.get(path, 0) + 1
        if rt in (J.W, J.D) and ln and seen[path] > 1 and path != segs[-1]:
            target = (path, dpos)                       # a later record in a closed segment
            break
    p, dpos = target
    b = bytearray(open(p, "rb").read())
    b[dpos] ^= 0xFF                                     # flip a payload byte
    open(p, "wb").write(bytes(b))
    J._SEG_CACHE.clear()
    for f in (J.checkpoints, old_checkpoints):
        try:
            f(d)
        except J.JournalError:
            continue
        raise AssertionError("%s accepted a corrupt segment" % f.__name__)


def test_second_listing_reads_only_the_open_segment():
    d, _ = T.run(3, seg_bytes=64 << 10, n=6000)
    segs = J.segments(d)
    total = sum(os.path.getsize(p) for p in segs)
    J._SEG_CACHE.clear()
    with Reads() as r1:
        J.checkpoints(d)
    with open(segs[-1], "ab"):                          # touch nothing; then append one record
        pass
    w = J.Writer(d, seg_bytes=64 << 10)
    w.checkpoint(w.last_seq + 1, 9e9)
    w.close()
    with Reads() as r2:
        pts = J.checkpoints(d)
    open_seg = os.path.getsize(J.segments(d)[-1])
    assert pts == old_checkpoints(d)
    assert r1.n >= total * 0.99, (r1.n, total)
    assert r2.n <= open_seg + J.HDR.size, (r2.n, open_seg)
    return total, r1.n, r2.n


if __name__ == "__main__":
    test_same_as_before(); print("ok same answer as before (5 journals)")
    test_torn_tail_and_foreign_segment(); print("ok torn tail + planted segment")
    test_mid_segment_damage_still_raises(); print("ok damage inside a closed segment raises")
    total, a, b = test_second_listing_reads_only_the_open_segment()
    print("ok journal %d KB: first listing read %d KB, second %d KB" % (total >> 10, a >> 10, b >> 10))

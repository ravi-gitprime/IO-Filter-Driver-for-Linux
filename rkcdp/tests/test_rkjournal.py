"""Model-checked tests: every checkpoint must read back exactly as the disk was."""
import os, random, sys, tempfile
sys.path.insert(0, os.path.join(os.path.dirname(__file__), ".."))
import rkjournal as J

SIZE = 8 << 20

def setup(tmp):
    with open(os.path.join(tmp, "base.raw"), "wb") as f:
        f.truncate(SIZE)
    J.write_meta(tmp, {"folded_seq": 0, "time": 1000.0})

def run(seed, seg_bytes=64 << 10, n=3000):
    rnd = random.Random(seed)
    tmp = tempfile.mkdtemp()
    setup(tmp)
    disk = bytearray(SIZE)
    snaps = {0: bytes(disk)}
    w = J.Writer(tmp, seg_bytes=seg_bytes)
    seq, t = 0, 1000.0
    for _ in range(n):
        seq += 1; t += 0.01
        if rnd.random() < 0.03:
            w.checkpoint(seq, t); snaps[seq] = bytes(disk)
        elif rnd.random() < 0.05:
            ln = rnd.randint(1, 1 << 20); off = rnd.randrange(0, SIZE - ln)
            w.zero(seq, t, off, ln); disk[off:off + ln] = bytes(ln)
        else:
            ln = rnd.choice([512, 4096, 65536, rnd.randint(1, 200000)])
            off = rnd.randrange(0, SIZE - ln)
            data = rnd.randbytes(ln)
            w.write(seq, t, off, data); disk[off:off + ln] = data
    w.close()
    snaps["tail"] = bytes(disk)                     # every write, incl. after the last point
    return tmp, snaps

def check_all(tmp, snaps):
    pts = J.checkpoints(tmp)
    assert pts, "no points"
    for s, _ in pts:
        v = J.PointView(tmp, s)
        assert v.read(0, SIZE) == snaps[s], "point %d differs" % s
        # random partial reads too
        r = random.Random(s)
        for _ in range(20):
            o = r.randrange(0, SIZE); l = r.randrange(1, 300000)
            assert v.read(o, l) == snaps[s][o:o + l][:SIZE - o]
        v.close()
    return pts

def test_points():
    for seed in range(5):
        tmp, snaps = run(seed)
        check_all(tmp, snaps)

def test_fold_keeps_later_points():
    tmp, snaps = run(11)
    pts = J.checkpoints(tmp)
    mid = pts[len(pts) // 2][0]
    nsegs = len(J.segments(tmp))
    J.fold(tmp, mid)
    assert len(J.segments(tmp)) < nsegs, "fold freed nothing"
    left = check_all(tmp, snaps)
    assert left[0][0] == mid
    assert open(os.path.join(tmp, "base.raw"), "rb").read() == snaps[mid]

def test_fold_crash_is_idempotent():
    """A crash at each step of a fold, then the redo: every point from the fold
    point on stays exact and base.raw ends as the fold point. XORs make this
    matter: re-applying one twice would corrupt the base."""
    for stop in ("stage", "base"):
        tmp, snaps = run(12)
        pts = J.checkpoints(tmp)
        mid = pts[len(pts) // 2][0]
        J.fold(tmp, mid, _stop=stop)                # crashed here
        left = check_all(tmp, snaps)                # still readable mid-fold
        if stop == "base":
            assert left[0][0] == mid, "points below an interrupted fold must be hidden"
        J.fold(tmp, mid)                            # redo
        left = check_all(tmp, snaps)
        assert left[0][0] == mid
        assert open(os.path.join(tmp, "base.raw"), "rb").read() == snaps[mid], stop
        J.fold(tmp, mid)                            # and once more: no-op

def test_torn_tail():
    tmp, snaps = run(13)
    last = J.segments(tmp)[-1]
    with open(last, "ab") as f:
        f.write(b"RKJ1\x01garbage")
    check_all(tmp, snaps)          # torn tail ignored, all points intact
    w = J.Writer(tmp)              # cuts the torn tail, resumes after it
    seq = w.last_seq
    disk = bytearray(snaps["tail"])                 # the model's disk, incl. after the last point
    v = J.PointView(tmp, tail=True)
    assert v.read(0, SIZE) == snaps["tail"], "tail view differs from the model"
    v.close()
    w.write(seq + 1, 9e9, 4096, b"x" * 8192); disk[4096:12288] = b"x" * 8192
    w.checkpoint(seq + 2, 9e9 + 1); snaps[seq + 2] = bytes(disk)
    w.close()
    assert J.checkpoints(tmp)[-1][0] == seq + 2, "new records lost behind torn tail"
    check_all(tmp, snaps)

def test_retain():
    tmp, snaps = run(14)
    pts = J.checkpoints(tmp)
    J.retain(tmp, window_sec=5, now=pts[-1][1])
    left = check_all(tmp, snaps)
    assert all(t >= pts[-1][1] - 5 - 1 for _, t in left[1:])

if __name__ == "__main__":
    for name, fn in list(globals().items()):
        if name.startswith("test_"):
            fn(); print("ok", name)

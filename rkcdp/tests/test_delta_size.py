"""Journal size on the write pattern of an idle node.

12 Oct, tgt11: 385 MB journaled, 59 MB of distinct pages; journald rewrote the
same index/header pages every few seconds, a few bytes changed each time.
Model: a log file whose tail page, header page and a few hash pages are
rewritten whole (4 KiB, as the block layer sees them) for every log line.
The journal must stay a small multiple of the bytes that really changed, and
every point must read back exactly.
"""
import os, random, sys, tempfile, zlib
sys.path.insert(0, os.path.join(os.path.dirname(__file__), ".."))
import rkjournal as J

SIZE = 16 << 20
PAGE = 4096


def run(delta, seed=1, lines=4000):
    rnd = random.Random(seed)
    tmp = tempfile.mkdtemp()
    with open(os.path.join(tmp, "base.raw"), "wb") as f:
        f.truncate(SIZE)
    J.write_meta(tmp, {"folded_seq": 0, "time": 1000.0})
    w = J.Writer(tmp, seg_bytes=1 << 20, delta=delta)
    disk = bytearray(SIZE)
    snaps = {0: bytes(SIZE)}
    seq, t = 0, 1000.0
    log_at, hdr_pg = 1 << 20, 0
    changed = 0
    for i in range(lines):
        line = ("Oct 12 22:%02d:%02d tgt11 sshd[%d]: Accepted publickey for root from "
                "192.168.1.242 port %d ssh2: ED25519 SHA256:7aCT0yurRManGEunkx8xOA4hvlJ5BFXsCeYNf7KIXTU\n"
                % (i // 60 % 60, i % 60, 2770000 + i, 30000 + rnd.randrange(30000))).encode()
        disk[log_at:log_at + len(line)] = line
        changed += len(line)
        pages = {log_at // PAGE, (log_at + len(line) - 1) // PAGE, hdr_pg}
        disk[hdr_pg * PAGE + 8:hdr_pg * PAGE + 16] = i.to_bytes(8, "little")      # header counters
        for _ in range(3):                                                       # hash buckets
            hp = 1 + rnd.randrange(64)
            o = hp * PAGE + rnd.randrange(0, PAGE - 16, 8)
            disk[o:o + 16] = rnd.randbytes(16)
            pages.add(hp)
            changed += 16
        log_at += len(line)
        for pg in sorted(pages):                                                 # the block layer: whole pages
            seq += 1; t += 0.01
            w.write(seq, t, pg * PAGE, bytes(disk[pg * PAGE:(pg + 1) * PAGE]))
        if i % 25 == 24:
            seq += 1; t += 0.01
            w.checkpoint(seq, t); snaps[seq] = bytes(disk)
    w.close()
    jbytes = sum(os.path.getsize(p) for p in J.segments(tmp))
    return tmp, snaps, jbytes, changed


def test_delta_is_small_and_exact():
    tmp, snaps, plain, changed = run(delta=False)
    tmp2, snaps2, dj, _ = run(delta=True)
    pts = J.checkpoints(tmp2)
    for s, _ in pts[::7] + pts[-1:]:
        v = J.PointView(tmp2, s)
        assert v.read(0, SIZE) == snaps2[s], "point %d differs" % s
        v.close()
    assert plain > 20 * dj, "delta journal %d vs plain %d" % (dj, plain)
    return plain, dj, changed


if __name__ == "__main__":
    plain, dj, changed = test_delta_is_small_and_exact()
    print("ok plain journal %d KB, delta journal %d KB (%.0fx smaller); bytes really changed %d KB"
          % (plain >> 10, dj >> 10, plain / dj, changed >> 10))

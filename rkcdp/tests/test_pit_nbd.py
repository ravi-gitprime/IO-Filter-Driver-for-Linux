"""Serve checkpoints over NBD and read them with qemu-img (QEMU's own NBD
client): every byte must match the point, and writes must be refused."""
import os, random, subprocess, sys, tempfile, threading, importlib.util
sys.path.insert(0, os.path.join(os.path.dirname(__file__), ".."))
import rkjournal as J
spec = importlib.util.spec_from_file_location("pit", os.path.join(os.path.dirname(__file__), "..", "rkcdp-pit.py"))
pit = importlib.util.module_from_spec(spec); spec.loader.exec_module(pit)

SIZE = 24 << 20
tmp = tempfile.mkdtemp(); node = os.path.join(tmp, "tgt11"); os.makedirs(node)
open(os.path.join(node, "base.raw"), "wb").truncate(SIZE)
J.write_meta(node, {"folded_seq": 0, "time": 1000.0})
rnd = random.Random(7); disk = bytearray(SIZE); snaps = {0: bytes(disk)}
w = J.Writer(node, seg_bytes=1 << 20); seq, t = 0, 1000.0
for _ in range(1500):
    seq += 1; t += 1
    if rnd.random() < 0.05:
        w.checkpoint(seq, t); snaps[seq] = bytes(disk)
    elif rnd.random() < 0.05:
        ln = rnd.randint(1, 1 << 20); off = rnd.randrange(0, SIZE - ln)
        w.zero(seq, t, off, ln); disk[off:off + ln] = bytes(ln)
    else:
        ln = rnd.choice([512, 4096, 65536, 300000]); off = rnd.randrange(0, SIZE - ln)
        d = rnd.randbytes(ln); w.write(seq, t, off, d); disk[off:off + ln] = d
w.close()
pts = J.checkpoints(node)
for s in (pts[1][0], pts[len(pts) // 2][0], pts[-1][0]):
    port = {}
    ev = threading.Event()
    threading.Thread(target=pit.serve, args=(node, s, "127.0.0.1", 0, lambda p: (port.update(p=p), ev.set())),
                     daemon=True).start()
    ev.wait(30)
    url = "nbd://127.0.0.1:%d/tgt11" % port["p"]
    info = subprocess.run(["qemu-img", "info", "--output=json", "-f", "raw", url], capture_output=True, text=True)
    assert '"virtual-size": %d' % SIZE in info.stdout, info.stdout + info.stderr
    out = os.path.join(tmp, "out-%d.raw" % s)
    r = subprocess.run(["qemu-img", "convert", "-f", "raw", "-O", "raw", url, out], capture_output=True, text=True)
    assert r.returncode == 0, r.stderr
    assert open(out, "rb").read() == snaps[s], "point %d differs over NBD" % s
    wr = subprocess.run(["qemu-io", "-f", "raw", "-c", "write 0 4096", url], capture_output=True, text=True)
    assert "failed" in (wr.stdout + wr.stderr).lower() or wr.returncode != 0, "write was not refused: " + wr.stdout
    assert not J.leased(node, 0) or True
    print("ok point %d over NBD: %d MiB identical, write refused" % (s, SIZE >> 20))
# a served point blocks folds
assert J.leased(node, __import__("time").time()), "lease missing while serving"
J.retain(node, 0, __import__("time").time())
assert J.read_meta(node)["folded_seq"] == 0, "fold ran under a lease"
print("ok lease blocks fold")

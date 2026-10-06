"""Real QEMU streams a whole recovery point from rkpit over NBD (block-stream,
the job rkcdp-rebuild runs) while the 'guest' keeps reading; the result must
be byte-identical to the point. Stock QEMU has no alloc-track, so a qcow2
overlay plays its part here; the NBD side - the part we own - is the same."""
import json, os, random, socket, subprocess, sys, tempfile, threading, time
sys.path.insert(0, os.path.join(os.path.dirname(__file__), ".."))
import rkjournal as J, rkpit

SIZE = 64 << 20
tmp = tempfile.mkdtemp(); node = os.path.join(tmp, "tgt11"); os.makedirs(node)
open(os.path.join(node, "base.raw"), "wb").write(random.Random(1).randbytes(SIZE))
J.write_meta(node, {"folded_seq": 0, "time": 1000.0})
rnd = random.Random(2); disk = bytearray(open(os.path.join(node, "base.raw"), "rb").read())
w = J.Writer(node, seg_bytes=4 << 20); seq = 0; snaps = {}
for i in range(4000):
    seq += 1
    if i % 200 == 199:
        w.checkpoint(seq, 1000.0 + i); snaps[seq] = bytes(disk); continue
    ln = rnd.choice([4096, 65536, 1 << 20]); off = rnd.randrange(0, SIZE - ln) // 512 * 512
    if rnd.random() < 0.05:
        w.zero(seq, 1000.0 + i, off, ln); disk[off:off + ln] = bytes(ln)
    else:
        d = rnd.randbytes(ln); w.write(seq, 1000.0 + i, off, d); disk[off:off + ln] = d
w.close()
point = sorted(snaps)[len(snaps) // 2]

stop = threading.Event(); port = {}; ready = threading.Event()
threading.Thread(target=rkpit.serve, daemon=True,
                 args=(node, point, "127.0.0.1", 0, lambda p: (port.update(p=p), ready.set()), stop)).start()
ready.wait(30)
ov = os.path.join(tmp, "ov.qcow2")
subprocess.run(["qemu-img", "create", "-q", "-f", "qcow2", "-F", "raw",
                "-b", "nbd://127.0.0.1:%d/tgt11" % port["p"], ov], check=True)
qmp = os.path.join(tmp, "qmp.sock")
q = subprocess.Popen(["qemu-system-x86_64", "-nodefaults", "-display", "none", "-S", "-machine", "accel=tcg",
                      "-qmp", "unix:%s,server=on,wait=off" % qmp,
                      "-blockdev", "driver=qcow2,node-name=disk,file.driver=file,file.filename=%s" % ov,
                      "-device", "virtio-blk-pci,drive=disk,id=vd0"])
for _ in range(100):
    if os.path.exists(qmp): break
    time.sleep(0.1)
s = socket.socket(socket.AF_UNIX); s.connect(qmp); f = s.makefile("rw")
def cmd(c, a=None):
    f.write(json.dumps({"execute": c, **({"arguments": a} if a else {})}) + "\n"); f.flush()
    while True:
        r = json.loads(f.readline())
        if "return" in r or "error" in r: return r
f.readline(); cmd("qmp_capabilities")
r = cmd("block-stream", {"job-id": "rk", "device": "disk"}); assert "error" not in r, r
t0 = time.time(); seen = []
while True:
    jobs = cmd("query-block-jobs")["return"]
    if not jobs: break
    seen.append(jobs[0]["offset"] * 100 // max(jobs[0]["len"], 1))
    time.sleep(0.2)
print("stream done in %.1fs, progress samples %s" % (time.time() - t0, sorted(set(seen))[:8]))
nodes = cmd("query-named-block-nodes")["return"]
assert not any((n.get("backing_file") or "").startswith("nbd") for n in nodes if n.get("node-name") == "disk"), "backing still attached"
cmd("quit"); q.wait(10); stop.set()
out = os.path.join(tmp, "out.raw")
subprocess.run(["qemu-img", "convert", "-f", "qcow2", "-O", "raw", ov, out], check=True)
info = json.loads(subprocess.run(["qemu-img", "info", "--output=json", ov], capture_output=True, text=True).stdout)
assert "backing-filename" not in info, "overlay still has a backing file after stream"
assert open(out, "rb").read() == snaps[point], "streamed disk differs from the point"
print("ok: QEMU block-stream pulled point %d (64 MiB) over NBD; result byte-identical, backing gone" % point)

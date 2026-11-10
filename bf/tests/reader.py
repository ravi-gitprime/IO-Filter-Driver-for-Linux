#!/usr/bin/env python3
"""Live consumer, same logic as the agent: coalesce, fetch the bitmap on a
gap, and on SIGTERM cut one delta (re-reading gap ranges from the device)."""
import os, select, signal, sys
sys.path.insert(0, sys.argv[1])
import lxc_cdp as L
if os.environ.get("KBF_BUFFERED"):          # reproduce the stale-cache bug on purpose
    def _buffered(dev_path, ranges):
        with open(dev_path, "rb", buffering=0) as f:
            return [(o, os.pread(f.fileno(), n, o)) for o, n in ranges]
    L.read_ranges = _buffered
node, dev, delta = sys.argv[2:5]
stop = []
signal.signal(signal.SIGTERM, lambda *_: stop.append(1))
fd = os.open(node, os.O_RDONLY | os.O_NONBLOCK)
c = L.Coalescer(1 << 34)
tail = b""
gaps = 0
open(delta.rstrip("/") + ".ready", "w").close()     # handler is installed
while True:
    select.select([fd], [], [], 0.2)
    while True:
        try:
            b = os.read(fd, 16 << 20)
        except BlockingIOError:
            break
        if not b:
            break
        tail = c.feed_buffer(tail + b)
        if c.need_bitmap:
            gaps += 1
            c.add_reread(L.cdp_read_bitmap(fd, clear=True))
    if stop:
        break
st = L.sync_overflow(c, fd)
c.feed_buffer(L.pack_rec(L.REC_FLUSH, 0, (c.last_seq or 0) + 1, 0, 0))
cut = c.cut()
reread = L.read_ranges(dev, cut["reread"]) if cut else []
res = L.write_delta(delta, "rootfs", cut, reread, dev_bytes=st["dev_sectors"] * 512) if cut else {}
print("reader: records=%d overflows=%d gaps=%d reread_ranges=%d delta=%s"
      % (st["records"], st["overflows"], gaps, len(cut["reread"]) if cut else 0, res))

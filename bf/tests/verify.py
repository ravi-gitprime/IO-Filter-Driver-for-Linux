#!/usr/bin/env python3
"""Apply the delta to the base copy and byte-compare with the device."""
import os, sys
sys.path.insert(0, sys.argv[1])
import lxc_cdp as L
base, dev, deltas = sys.argv[2:5]
L.apply_deltas(base, deltas, "rootfs")
fd = os.open(dev, os.O_RDONLY); n = os.lseek(fd, 0, 2); os.close(fd)
with open(base, "r+b") as f:
    f.truncate(n)
bad, off = 0, 0
with open(base, "rb") as a, L.DirectReader(dev) as b:      # never trust the device cache
    while off < n:
        x, y = a.read(1 << 20), b.pread(1 << 20, off)
        if x != y:
            bad += 1
            if bad < 5:
                print("MISMATCH at MiB", off >> 20)
        off += len(x)
print("COMPARE", "PASS" if bad == 0 else "FAIL (%d MiB differ)" % bad, "over", n >> 20, "MiB")

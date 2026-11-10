#!/usr/bin/env python3
# SPDX-License-Identifier: GPL-2.0
"""kbfctl - attach / detach kvmdr-bf.

  kbfctl.py attach <block device> [ring_mb]   prints /dev/kvmdrbfN
  kbfctl.py detach <N>
"""
import fcntl
import os
import struct
import sys

CTL = "/dev/kvmdr-bf"
ATTACH_FMT = "<IIII2Q"          # major, minor, ring_mb, out_minor, reserved[2]
DETACH_FMT = "<II"


def _iowr(nr, size):
    return (3 << 30) | (size << 16) | (0xCE << 8) | nr


def _iow(nr, size):
    return (1 << 30) | (size << 16) | (0xCE << 8) | nr


IOC_ATTACH = _iowr(1, struct.calcsize(ATTACH_FMT))
IOC_DETACH = _iow(2, struct.calcsize(DETACH_FMT))


def attach(dev, ring_mb=0):
    st = os.stat(os.path.realpath(dev))
    buf = bytearray(struct.pack(ATTACH_FMT, os.major(st.st_rdev), os.minor(st.st_rdev),
                                int(ring_mb), 0, 0, 0))
    fd = os.open(CTL, os.O_RDWR)
    try:
        fcntl.ioctl(fd, IOC_ATTACH, buf, True)
    finally:
        os.close(fd)
    return "/dev/kvmdrbf%d" % struct.unpack(ATTACH_FMT, buf)[3]


def detach(minor):
    fd = os.open(CTL, os.O_RDWR)
    try:
        fcntl.ioctl(fd, IOC_DETACH, struct.pack(DETACH_FMT, int(minor), 0))
    finally:
        os.close(fd)


if __name__ == "__main__":
    if len(sys.argv) >= 3 and sys.argv[1] == "attach":
        print(attach(sys.argv[2], sys.argv[3] if len(sys.argv) > 3 else 0))
    elif len(sys.argv) == 3 and sys.argv[1] == "detach":
        detach(sys.argv[2])
        print("detached")
    else:
        print(__doc__)
        sys.exit(1)

#!/bin/bash
# Stale block-device cache regression (px1, 10 Nov 2026). ext4 mounted on a
# thin LV; the block device cache is warmed by a buffered read; a file is
# then written through ext4 while the 4 MiB ring overflows; the consumer
# re-reads those blocks from the device. Buffered re-read returns the old
# cached blocks (KBF_BUFFERED=1 reproduces it); O_DIRECT must not.
set -u
export LVM_SUPPRESS_FD_WARNINGS=1
R=/home/claude/io-filter-driver-for-linux
T=/tmp/kbfs
step() { echo; echo "=== $*"; }
rm -rf $T; mkdir -p $T/delta && cd $T
modprobe dm-thin-pool || exit 1
truncate -s 400M $T/pv.img
LOOP=$(losetup -f --show $T/pv.img)
pvcreate -q $LOOP && vgcreate -q svg $LOOP
lvcreate -q -L 300M -T svg/pool
lvcreate -q -V 128M -T svg/pool -n ct
mkfs.ext4 -q /dev/svg/ct
mkdir -p /mnt/s && mount /dev/svg/ct /mnt/s
insmod $R/bf/kvmdr-bf.ko || exit 1
NODE=$(python3 $R/bf/kbfctl.py attach /dev/svg/ct 4) || exit 1
python3 $R/bf/tests/reader.py /home/claude/agent $NODE /dev/svg/ct $T/delta/1 & RD=$!
while [ ! -e $T/delta/1.ready ]; do sleep 0.5; done

step base copy with O_DIRECT, then warm the block device cache
python3 -c "import sys; sys.path.insert(0,'/home/claude/agent'); import lxc_cdp as L; L.full_copy('/dev/svg/ct', '$T/base.raw', log=lambda m: None)"
cat /dev/svg/ct > /dev/null

step write 40 MiB through ext4, ring overflowing
dd if=/dev/urandom of=/mnt/s/f bs=1M count=40 conv=fsync status=none
echo "source f $(sha256sum /mnt/s/f | cut -c1-16)"
fsfreeze -f /mnt/s          # stays mounted (cache intact), disk stable for the compare
sleep 3
kill -TERM $RD; wait $RD

step rebuild and compare while still mounted
python3 $R/bf/tests/verify.py /home/claude/agent $T/base.raw /dev/svg/ct $T/delta
fsfreeze -u /mnt/s
python3 $R/bf/kbfctl.py detach ${NODE#/dev/kvmdrbf}
rmmod kvmdr-bf
e2fsck -fy $T/base.raw >/dev/null 2>&1
mkdir -p /mnt/c && mount -o ro,loop $T/base.raw /mnt/c && echo "copy   f $(sha256sum /mnt/c/f | cut -c1-16)"
umount /mnt/c
umount /mnt/s

#!/bin/bash
# Build rkcdp userspace as Nuitka onefile binaries into ./dist, then the single
# installer rkcdp-setup with every asset embedded. Run on the build box after
# `make` in the repo root (needs ../dm-cdp.ko).
#
# Onefile binaries unpack ONCE into a static cache,
# /var/cache/kvmdr-onefile/<name>-<version>/, and reuse it on every later run
# (Nuitka "cached" mode: the spec has no runtime-varying part). Before this
# every run extracted ~15 MB into /tmp on the root disk; on a manager whose
# root is under dm-cdp the timer binaries alone made ~8 MB/s of phantom
# writes and kept the CDP ring full all day (30 Sep 2026). Verified: the
# second run writes 0 files. A new version gets a new dir.
set -euo pipefail
cd "$(dirname "$0")"
KO=${KO:-../dm-cdp.ko}
[ -f "$KO" ] || { echo "dm-cdp.ko not found at $KO (run make in the repo root)"; exit 1; }
VER=$(git rev-list --count HEAD 2>/dev/null || echo 0)
NUITKA="ionice -c3 nice -n19 python3 -m nuitka --onefile --company-name=kvmdr --product-version=$VER --onefile-tempdir-spec=/var/cache/kvmdr-onefile/{PRODUCT}-{VERSION} --assume-yes-for-downloads --remove-output --output-dir=dist"
mkdir -p dist
for prog in rkcdpd rkcdp-rebuild rkcdp-seed rkcdp-compact; do
    echo "== $prog"
    $NUITKA --product-name=$prog --output-filename=$prog --include-module=dmcdp "$prog.py"
done
echo "== assets"
rm -rf assets && mkdir -p assets
cp "$KO" assets/dm-cdp.ko
cp dist/rkcdpd dist/rkcdp-rebuild dist/rkcdp-seed dist/rkcdp-compact assets/
cp systemd/rkcdpd.service assets/
cp initramfs/hook initramfs/local-top udev/99-rkcdp.rules assets/
echo "== rkcdp-setup"
$NUITKA --product-name=rkcdp-setup --output-filename=rkcdp-setup --include-data-dir=assets=assets rkcdp-setup.py
ls -la dist/

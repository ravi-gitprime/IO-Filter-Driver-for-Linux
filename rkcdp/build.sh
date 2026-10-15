#!/bin/bash
# Build rkcdp userspace as Nuitka standalone dirs into ./dist (dist/<prog>.dist/<prog>;
# nothing extracted at run time, so no writes to the dm-cdp-tracked root on start),
# then the single installer rkcdp-setup (onefile; runs once) with every asset embedded. Run on the build box after
# `make` in the repo root (needs ../dm-cdp.ko).
set -euo pipefail
cd "$(dirname "$0")"
KO=${KO:-../dm-cdp.ko}
[ -f "$KO" ] || { echo "dm-cdp.ko not found at $KO (run make in the repo root)"; exit 1; }
mkdir -p dist
for prog in rkcdpd rkcdp-rebuild rkcdp-seed rkcdp-pit; do
    echo "== $prog"
    rm -rf "dist/$prog.dist"
    ionice -c3 nice -n19 python3 -m nuitka --standalone --output-dir=dist --output-filename=$prog \
        --include-module=dmcdp --include-module=rkjournal --include-module=rkpit --include-module=rkseed \
        --assume-yes-for-downloads --remove-output "$prog.py"
done
echo "== assets"
rm -rf assets && mkdir -p assets
cp "$KO" assets/dm-cdp.ko
cp -a dist/rkcdpd.dist dist/rkcdp-rebuild.dist dist/rkcdp-seed.dist dist/rkcdp-pit.dist assets/
cp systemd/rkcdpd.service assets/
cp initramfs/hook initramfs/local-top udev/99-rkcdp.rules assets/
echo "== rkcdp-setup"
ionice -c3 nice -n19 python3 -m nuitka --onefile --output-dir=dist --output-filename=rkcdp-setup \
    --include-raw-dir=assets=assets --assume-yes-for-downloads --remove-output rkcdp-setup.py
ls -la dist/

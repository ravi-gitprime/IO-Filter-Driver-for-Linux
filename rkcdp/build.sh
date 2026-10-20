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
# Build identity: the manager VERSION this is built for + the git commit
# (-dirty if uncommitted changes). Every program and rkcdp-setup carries it.
MGR_VERSION_FILE=${MGR_VERSION_FILE:-/opt/kvmdr/VERSION}
VER=${RKCDP_VERSION:-$(tr -d '[:space:]' < "$MGR_VERSION_FILE" 2>/dev/null || true)}
[ -n "$VER" ] || { echo "no version: set RKCDP_VERSION or provide $MGR_VERSION_FILE"; exit 1; }
COMMIT=$(git rev-parse --short HEAD)
git diff --quiet HEAD -- . || COMMIT="$COMMIT-dirty"
BUILT=$(date -u +%Y-%m-%dT%H:%MZ)
printf 'VERSION = "%s"\nCOMMIT = "%s"\nBUILT = "%s"\n' "$VER" "$COMMIT" "$BUILT" > _rkbuild.py
echo "== version $VER ($COMMIT)"
for prog in rkcdpd rkcdp-rebuild rkcdp-seed rkcdp-pit; do
    echo "== $prog"
    rm -rf "dist/$prog.dist"
    ionice -c3 nice -n19 python3 -m nuitka --standalone --output-dir=dist --output-filename=$prog \
        --include-module=dmcdp --include-module=rkjournal --include-module=rkpit --include-module=rkseed --include-module=rkver --include-module=_rkbuild \
        --assume-yes-for-downloads --remove-output "$prog.py"
done
echo "== assets"
rm -rf assets && mkdir -p assets
cp "$KO" assets/dm-cdp.ko
cp -a dist/rkcdpd.dist dist/rkcdp-rebuild.dist dist/rkcdp-seed.dist dist/rkcdp-pit.dist assets/
cp systemd/rkcdpd.service assets/
cp initramfs/hook initramfs/local-top udev/99-rkcdp.rules assets/
printf '{"version": "%s", "commit": "%s", "built": "%s"}\n' "$VER" "$COMMIT" "$BUILT" > assets/VERSION.json
echo "== rkcdp-setup"
ionice -c3 nice -n19 python3 -m nuitka --onefile --output-dir=dist --output-filename=rkcdp-setup \
    --include-raw-dir=assets=assets --include-module=rkver --include-module=_rkbuild \
    --assume-yes-for-downloads --remove-output rkcdp-setup.py
ls -la dist/
echo "built rkcdp $VER ($COMMIT)"

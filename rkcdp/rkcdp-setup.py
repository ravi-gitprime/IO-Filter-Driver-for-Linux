#!/usr/bin/env python3
# SPDX-License-Identifier: GPL-2.0
"""
rkcdp-setup - single-file installer for KVMDR Manager Recovery (seed-only).

Embedded at build time (assets/): rkcdp-seed, rkcdp-rebuild, rkcdp-pit
(Nuitka standalone dirs) and VERSION.json.

  rkcdp-setup            install/upgrade (idempotent)
  rkcdp-setup --check    report what is installed, exit 1 if incomplete
  rkcdp-setup --remove   remove the tools
  rkcdp-setup --version  the build it carries (manager VERSION + git commit)
  rkcdp-setup --force    install even over a newer installed build

Seed-only (20 Oct 2026, Ravi): no dm-cdp, no rkcdpd. Install removes what
earlier builds left behind: the dm-cdp module, the initramfs hook that
wrapped the root disk, the udev rule, rkcdpd and its unit. A node that is
wrapped now boots unwrapped from its next boot (the boot config uses
UUIDs; install refuses if anything names /dev/mapper/rkcdp*).

The installed build is recorded in /opt/rkcdp/VERSION.json; an older
rkcdp-setup refuses to overwrite a newer install (20 Oct 2026: scrub ran a
stale rkcdp-setup on mastercut and put old binaries into the image).

Run on mastercut (kvmdr-scrub calls it); run again on a live node to upgrade.
"""
import glob
import json
import os
import shutil
import subprocess
import sys

import rkver

ASSETS = os.path.join(os.path.dirname(os.path.abspath(__file__)), "assets")
JOURNAL_DEFAULT = "/replication/_kvmdr/rkcdp"
# Nuitka standalone programs: assets/<p>.dist -> /opt/rkcdp/<p>.dist,
# /opt/rkcdp/<p> is a symlink to <p>.dist/<p> (callers keep using /opt/rkcdp/<p>).
PROGS = ["rkcdp-seed", "rkcdp-rebuild", "rkcdp-pit"]
OPT = "/opt/rkcdp"
CONF_DIR = "/etc/rkcdp"
CONF = f"{CONF_DIR}/rkcdp.conf"
INSTALLED = f"{OPT}/VERSION.json"

# Everything dm-cdp / rkcdpd / the journal era installed. Removed on install.
LEGACY_FILES = [
    "/etc/initramfs-tools/hooks/rkcdp",
    "/etc/initramfs-tools/scripts/local-top/rkcdp",
    "/etc/udev/rules.d/99-rkcdp.rules",
    "/etc/modprobe.d/dm-cdp.conf",
    f"{CONF_DIR}/initramfs.conf",
    "/etc/systemd/system/rkcdpd.service",
    "/etc/systemd/system/rkcdp-applier.service",
    "/etc/systemd/system/rkcdp-firstboot.service",
    "/opt/rkcdp/rkcdp-firstboot.sh",
    "/opt/rkcdp/rkcdpd", "/opt/rkcdp/rkcdpd.py", "/opt/rkcdp/rkcdp-applier", "/opt/rkcdp/rkcdp-applier.py",
    "/opt/rkcdp/rkcdp-rebuild.py", "/opt/rkcdp/dmcdp.py",
]
LEGACY_DIRS = ["/etc/systemd/system/rkcdpd.service.d", "/opt/rkcdp/rkcdpd.dist"]
BOOT_CONFIG = ["/etc/fstab", "/etc/default/grub", "/boot/grub/grub.cfg", "/etc/crypttab"]


def embedded_version():
    try:
        with open(os.path.join(ASSETS, "VERSION.json")) as f:
            return json.load(f)
    except (OSError, ValueError):
        return {"version": "unknown", "commit": "unknown"}


def installed_version():
    try:
        with open(INSTALLED) as f:
            return json.load(f)
    except (OSError, ValueError):
        return None


def sh(cmd, check=True):
    r = subprocess.run(cmd, shell=True, capture_output=True, text=True)
    if check and r.returncode != 0:
        raise SystemExit(f"rkcdp-setup: {cmd.split()[0]} failed: {(r.stderr or r.stdout).strip()[:300]}")
    return r


def install_prog(prog):
    src = os.path.join(ASSETS, f"{prog}.dist")
    if not os.path.isdir(src):
        raise SystemExit(f"rkcdp-setup: embedded asset missing: {prog}.dist")
    os.makedirs(OPT, exist_ok=True)
    dst = f"{OPT}/{prog}.dist"
    new, old = dst + ".new", dst + ".old"
    for d in (new, old):
        shutil.rmtree(d, ignore_errors=True)
    shutil.copytree(src, new, symlinks=True)
    os.chmod(f"{new}/{prog}", 0o755)
    if os.path.isdir(dst):
        os.rename(dst, old)       # a running program keeps its open files
    os.rename(new, dst)
    shutil.rmtree(old, ignore_errors=True)
    link, tmp = f"{OPT}/{prog}", f"{OPT}/{prog}.lnk"
    if os.path.lexists(tmp):
        os.remove(tmp)
    os.symlink(f"{prog}.dist/{prog}", tmp)
    os.replace(tmp, link)         # atomic; replaces an old onefile binary too


def dm_cdp_modules():
    return sorted(glob.glob("/lib/modules/*/extra/dm-cdp.ko"))


def boot_config_names_rkcdp():
    hits = []
    for p in BOOT_CONFIG:
        try:
            with open(p, errors="replace") as f:
                if "/dev/mapper/rkcdp" in f.read():
                    hits.append(p)
        except OSError:
            pass
    return hits


def remove_dm_cdp():
    """Remove dm-cdp and rkcdpd. Returns True if the initramfs must be rebuilt."""
    sh("systemctl disable --now rkcdpd rkcdp-applier rkcdp-firstboot >/dev/null 2>&1", check=False)
    hook = os.path.exists("/etc/initramfs-tools/scripts/local-top/rkcdp")
    mods = dm_cdp_modules()
    for p in LEGACY_FILES + mods:
        if os.path.lexists(p):
            os.remove(p)
            print(f"rkcdp-setup: removed {p}")
    for d in LEGACY_DIRS:
        if os.path.isdir(d):
            shutil.rmtree(d)
            print(f"rkcdp-setup: removed {d}")
    if mods:
        sh("depmod -a")
    return hook or bool(mods)


def do_install(journal, force=False):
    if os.geteuid() != 0:
        raise SystemExit("rkcdp-setup: run as root")
    new, cur = embedded_version(), installed_version()
    if cur and not force:
        kn, kc = rkver.key(new.get("version")), rkver.key(cur.get("version"))
        if kn is None or kc is None or kn < kc:
            raise SystemExit("rkcdp-setup: installed %s (%s) is newer than or not comparable with this "
                             "build %s (%s); refusing (--force to override)"
                             % (cur.get("version"), cur.get("commit"), new.get("version"), new.get("commit")))
    hits = boot_config_names_rkcdp()
    if hits:
        # unwrapping would leave the next boot looking for a device that no longer exists
        raise SystemExit("rkcdp-setup: %s name /dev/mapper/rkcdp*; switch them to UUID= first, nothing changed"
                         % ", ".join(hits))
    print("rkcdp-setup: installing %s (%s)%s" % (new.get("version"), new.get("commit"),
          "" if not cur else ", replacing %s (%s)" % (cur.get("version"), cur.get("commit"))))

    for prog in PROGS:
        install_prog(prog)
    rebuild_initrd = remove_dm_cdp()

    os.makedirs(CONF_DIR, exist_ok=True)
    if not os.path.exists(CONF):
        with open(CONF, "w") as f:
            json.dump({"journal": journal}, f, indent=1)
            f.write("\n")

    with open(INSTALLED + ".new", "w") as f:
        json.dump(new, f)
        f.write("\n")
    os.replace(INSTALLED + ".new", INSTALLED)

    if rebuild_initrd:
        sh("update-initramfs -u -k all")
    sh("systemctl daemon-reload")
    wrapped = root_wrapped()
    print("rkcdp-setup: installed %s." % ", ".join(PROGS)
          + (" dm-cdp removed; the root disk boots unwrapped from the next boot." if wrapped else ""))


def root_wrapped():
    return sh("findmnt -n -o SOURCE /", check=False).stdout.strip().startswith("/dev/mapper/rkcdp")


def do_check():
    ok = True

    def line(label, good, detail=""):
        nonlocal ok
        ok = ok and good
        print(f"  {label:<18}{'ok' if good else 'BAD'}  {detail}")
    cur = installed_version()
    line("installed build", bool(cur), "%s (%s)" % (cur.get("version"), cur.get("commit")) if cur else "no VERSION.json")
    for prog in PROGS:
        line(prog, os.path.exists(f"{OPT}/{prog}"))
    left = [p for p in LEGACY_FILES + dm_cdp_modules() if os.path.lexists(p)] + [d for d in LEGACY_DIRS if os.path.isdir(d)]
    line("dm-cdp/rkcdpd", not left, "absent" if not left else "left: " + ", ".join(left))
    if root_wrapped():
        print(f"  {'root wrapped':<18}yes  (unwrapped from the next boot)")
    return 0 if ok else 1


def do_remove():
    for prog in PROGS:
        if os.path.lexists(f"{OPT}/{prog}"):
            os.remove(f"{OPT}/{prog}")
        shutil.rmtree(f"{OPT}/{prog}.dist", ignore_errors=True)
    if os.path.exists(INSTALLED):
        os.remove(INSTALLED)
    if remove_dm_cdp():
        sh("update-initramfs -u -k all")
    sh("systemctl daemon-reload")
    print("rkcdp-setup: removed")


def main():
    a = sys.argv[1:]
    if a[:1] == ["--version"]:
        e = embedded_version()
        print("rkcdp-setup %s (%s)" % (e.get("version"), e.get("commit")))
        return 0
    journal = JOURNAL_DEFAULT
    if "--journal" in a:
        journal = a[a.index("--journal") + 1]
    if "--check" in a:
        return do_check()
    if "--remove" in a:
        do_remove()
        return 0
    do_install(journal, force="--force" in a)
    return 0


if __name__ == "__main__":
    sys.exit(main())

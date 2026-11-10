/* SPDX-License-Identifier: GPL-2.0 WITH Linux-syscall-note */
/*
 * kvmdr-bf: block-device filter for continuous data protection.
 *
 * Attaches to a live, mounted block device (no table swap, no remount)
 * and streams every write, with its data, to /dev/kvmdrbfN using the
 * same record format, status struct and bitmap ioctls as dm-cdp
 * (include/uapi/linux/dm-cdp.h), so dm-cdp consumers work unchanged.
 *
 * Control device: /dev/kvmdr-bf
 */
#ifndef _UAPI_LINUX_KVMDR_BF_H
#define _UAPI_LINUX_KVMDR_BF_H

#include <linux/types.h>
#include <linux/ioctl.h>
#include "dm-cdp.h"

#define KVMDR_BF_ABI_VERSION	1

struct kvmdr_bf_attach {
	__u32 major;		/* in: block device to attach to */
	__u32 minor;
	__u32 ring_mb;		/* in: ring size in MiB, 0 = module default */
	__u32 out_minor;	/* out: /dev/kvmdrbf<out_minor> */
	__u64 reserved[2];
};

struct kvmdr_bf_detach {
	__u32 minor;		/* /dev/kvmdrbf<minor> */
	__u32 reserved;
};

#define KVMDR_BF_IOC_MAGIC	0xCE
#define KVMDR_BF_IOC_ATTACH	_IOWR(KVMDR_BF_IOC_MAGIC, 1, struct kvmdr_bf_attach)
#define KVMDR_BF_IOC_DETACH	_IOW(KVMDR_BF_IOC_MAGIC, 2, struct kvmdr_bf_detach)

#endif /* _UAPI_LINUX_KVMDR_BF_H */

// SPDX-License-Identifier: GPL-2.0
/*
 * kvmdr-bf - block-device filter for continuous data protection
 *
 * Copyright (C) 2026 KVMDR AI Limited
 *
 * Attaches to a live block device that implements ->submit_bio (device
 * mapper, so every LVM / LVM-thin LV) without unmounting it and without
 * touching its device-mapper table:
 *
 *   1. open the device (held until detach, so it cannot be removed)
 *   2. copy its block_device_operations, point the copy's submit_bio at
 *      kbf_submit_bio, and swap disk->fops to the copy
 *   3. every write is copied into a ring (dm-cdp record format) and
 *      committed when the device completes it; then the original
 *      submit_bio (dm_submit_bio) handles the bio as before
 *
 * LVM table reloads (lvchange --refresh, lvextend, snapshots) replace
 * the table, not the gendisk, so the filter stays attached.
 *
 * Design notes, learned from dattobd's tracer (GPL): the hook is shared
 * by all attached disks and looks its device up per bio; detach restores
 * the original fops first, then waits for every CPU to leave the hook
 * (SRCU) and for every wrapped bio to complete. Replaced ops copies are
 * never freed before module unload, because a submitter may have read
 * disk->fops just before the swap back.
 *
 * Unlike dattobd there is no freeze at attach: the consumer takes its
 * base copy after attach, so a write in flight during the swap is in
 * the base copy instead.
 */

#include <linux/module.h>
#include <linux/init.h>
#include <linux/version.h>
#include <linux/blkdev.h>
#include <linux/bio.h>
#include <linux/bvec.h>
#include <linux/vmalloc.h>
#include <linux/slab.h>
#include <linux/mempool.h>
#include <linux/cdev.h>
#include <linux/device.h>
#include <linux/fs.h>
#include <linux/poll.h>
#include <linux/uaccess.h>
#include <linux/idr.h>
#include <linux/xarray.h>
#include <linux/kref.h>
#include <linux/wait.h>
#include <linux/spinlock.h>
#include <linux/mutex.h>
#include <linux/bitmap.h>
#include <linux/ktime.h>
#include <linux/srcu.h>
#include <linux/miscdevice.h>
#include <uapi/linux/dm-cdp.h>
#include <uapi/linux/kvmdr-bf.h>

#if LINUX_VERSION_CODE < KERNEL_VERSION(6, 8, 0)
#error "kvmdr-bf supports Linux 6.8 and later"
#endif
#if LINUX_VERSION_CODE >= KERNEL_VERSION(6, 9, 0)
#define KBF_BDEV_FILE 1
#endif

#define KBF_NAME		"kvmdr-bf"
#define KBF_MAX_MINORS		1024
#define KBF_REC_ALIGN		8
#define KBF_MAX_REC_DIV		4	/* one record may not exceed ring/4 */

static unsigned int ring_mb = 64;
module_param(ring_mb, uint, 0444);
MODULE_PARM_DESC(ring_mb, "Default ring size per device in MiB (default 64)");

static unsigned int chunk_kb = 64;
module_param(chunk_kb, uint, 0444);
MODULE_PARM_DESC(chunk_kb, "Dirty bitmap granularity in KiB (default 64)");

static dev_t kbf_devt;
static struct class *kbf_class;
static DEFINE_IDA(kbf_ida);
static DEFINE_MUTEX(kbf_ctl_lock);	/* attach / detach */
DEFINE_STATIC_SRCU(kbf_srcu);
static DEFINE_XARRAY(kbf_by_devt);	/* disk_devt -> struct kbf_dev */
static LIST_HEAD(kbf_old_ops);		/* retired ops copies, freed at unload */
static struct kmem_cache *kbf_ctx_cache;
static mempool_t *kbf_ctx_pool;

struct kbf_ops {
	struct block_device_operations ops;	/* copy with submit_bio = hook */
	struct list_head list;
};

struct kbf_dev {
	struct gendisk *disk;
	dev_t devt;
#ifdef KBF_BDEV_FILE
	struct file *bdev_file;
#else
	struct bdev_handle *bdev_handle;
#endif
	const struct block_device_operations *orig_ops;
	void (*orig_submit)(struct bio *bio);
	struct kbf_ops *ops;
	sector_t nr_sectors;

	/* ring buffer (same discipline as dm-cdp) */
	void *ring;
	u64 ring_size;
	spinlock_t lock;
	u64 head;
	u64 tail;
	u64 seq_next;
	u64 overflows;
	atomic64_t records;
	atomic64_t bytes_logged;
	bool gap_pending;
	bool overflowed;

	/* dirty bitmap; grows with the device (lvextend while attached) */
	rwlock_t bm_lock;		/* read: mark / copy; write: grow */
	unsigned long *bitmap;
	u64 nbits;
	unsigned int chunk_sectors;
	bool resync;			/* growth failed: full compare needed */

	/* wrapped bios still in flight */
	atomic_t inflight;
	wait_queue_head_t inflight_wq;

	/* character device */
	int minor;
	struct cdev cdev;
	struct device *device;
	wait_queue_head_t wq;
	struct mutex read_lock;
	struct kref kref;
	bool dead;
};

struct kbf_ctx {
	struct kbf_dev *dev;
	bio_end_io_t *orig_end_io;
	void *orig_private;
	u64 rec_off;
	bool logged;
};

static void kbf_submit_bio(struct bio *bio);

/* ------------------------------------------------------------------ */
/* bitmap and ring producer (dm-cdp)                                  */

static void kbf_mark(struct kbf_dev *d, sector_t sector, unsigned int bytes)
{
	u64 first, last, b;

	if (!bytes)
		return;
	first = sector / d->chunk_sectors;
	last = (sector + ((bytes + 511) >> 9) - 1) / d->chunk_sectors;
	read_lock(&d->bm_lock);
	if (last >= d->nbits) {
		/* only if growing failed: say so rather than lose it */
		WRITE_ONCE(d->resync, true);
		last = d->nbits - 1;
	}
	for (b = first; b <= last && b < d->nbits; b++)
		set_bit(b, d->bitmap);
	read_unlock(&d->bm_lock);
}

/*
 * The device grew (lvextend, pct resize) while attached. Grow the bitmap
 * so writes past the old end are still covered if the ring overflows.
 * Called from the submit path, which may sleep; GFP_NOIO avoids recursing
 * into this device. If the allocation fails, flag RESYNC.
 */
static void kbf_grow(struct kbf_dev *d, sector_t sectors)
{
	u64 nbits = DIV_ROUND_UP((u64)sectors, d->chunk_sectors);
	unsigned long *nb, *old = NULL;

	nb = bitmap_zalloc(nbits, GFP_NOIO | __GFP_NOWARN);
	if (!nb) {
		WRITE_ONCE(d->resync, true);
		return;
	}
	write_lock(&d->bm_lock);
	if (nbits > d->nbits) {
		bitmap_copy(nb, d->bitmap, d->nbits);
		old = d->bitmap;
		d->bitmap = nb;
		d->nbits = nbits;
		WRITE_ONCE(d->nr_sectors, sectors);
		nb = NULL;
	}
	write_unlock(&d->bm_lock);
	bitmap_free(old);
	bitmap_free(nb);
	if (old)
		pr_info("kvmdr-bf%d: device grew to %llu sectors, bitmap %llu bits\n",
			d->minor, (unsigned long long)sectors, nbits);
}

static inline struct dm_cdp_rec *kbf_rec_at(struct kbf_dev *d, u64 off)
{
	return d->ring + (off % d->ring_size);
}

static struct dm_cdp_rec *kbf_reserve(struct kbf_dev *d, u16 type, u32 flags,
				      sector_t sector, u32 len, u32 payload,
				      u64 *off_out)
{
	struct dm_cdp_rec *rec;
	u64 need = ALIGN(sizeof(*rec) + (u64)payload, KBF_REC_ALIGN);
	u64 hpos, pad = 0, free;

	spin_lock(&d->lock);
	if (need > d->ring_size / KBF_MAX_REC_DIV)
		goto overflow;
	hpos = d->head % d->ring_size;
	if (hpos + need > d->ring_size)
		pad = d->ring_size - hpos;
	free = d->ring_size - (d->head - READ_ONCE(d->tail));
	if (need + pad > free)
		goto overflow;

	if (pad) {
		if (pad >= sizeof(*rec)) {
			struct dm_cdp_rec *p = d->ring + hpos;

			memset(p, 0, sizeof(*p));
			p->magic = DM_CDP_REC_MAGIC;
			p->version = DM_CDP_ABI_VERSION;
			p->type = DM_CDP_REC_PAD;
			p->rec_len = pad;
			p->state = DM_CDP_ST_COMMITTED;
		}
		d->head += pad;
		hpos = 0;
	}

	rec = d->ring + hpos;
	rec->magic = DM_CDP_REC_MAGIC;
	rec->version = DM_CDP_ABI_VERSION;
	rec->type = type;
	rec->flags = flags;
	if (d->gap_pending) {
		rec->flags |= DM_CDP_F_GAP_BEFORE;
		d->gap_pending = false;
	}
	rec->state = DM_CDP_ST_RESERVED;
	rec->seq = d->seq_next++;
	rec->sector = sector;
	rec->len = len;
	rec->rec_len = need;
	rec->ts_ns = ktime_get_real_ns();
	rec->reserved = 0;

	*off_out = d->head;
	smp_store_release(&d->head, d->head + need);
	spin_unlock(&d->lock);
	return rec;

overflow:
	d->overflows++;
	d->overflowed = true;
	d->gap_pending = true;
	spin_unlock(&d->lock);
	return NULL;
}

static void kbf_copy_bio_data(struct dm_cdp_rec *rec, struct bio *bio)
{
	struct bio_vec bv;
	struct bvec_iter iter;
	char *dst = (char *)(rec + 1);

	bio_for_each_segment(bv, bio, iter) {
		memcpy_from_bvec(dst, &bv);
		dst += bv.bv_len;
	}
}

static void kbf_commit(struct kbf_dev *d, u64 off, bool error)
{
	struct dm_cdp_rec *rec = kbf_rec_at(d, off);

	if (error)
		rec->flags |= DM_CDP_F_ERROR;
	atomic64_inc(&d->records);
	if (rec->type == DM_CDP_REC_WRITE)
		atomic64_add(rec->len, &d->bytes_logged);
	smp_store_release(&rec->state, DM_CDP_ST_COMMITTED);
	wake_up_interruptible(&d->wq);
}

/* ------------------------------------------------------------------ */
/* the hook                                                           */

static void kbf_end_io(struct bio *bio)
{
	struct kbf_ctx *ctx = bio->bi_private;
	struct kbf_dev *d = ctx->dev;

	if (ctx->logged)
		kbf_commit(d, ctx->rec_off, bio->bi_status != BLK_STS_OK);
	bio->bi_end_io = ctx->orig_end_io;
	bio->bi_private = ctx->orig_private;
	mempool_free(ctx, kbf_ctx_pool);
	if (atomic_dec_and_test(&d->inflight))
		wake_up(&d->inflight_wq);
	bio_endio(bio);
}

/*
 * Log one bio. Returns true if the bio was wrapped (its completion now
 * goes through kbf_end_io). The bitmap is always marked first, so a
 * record lost to a full ring or a failed allocation is never lost to
 * the consumer: the next record carries GAP_BEFORE.
 */
static bool kbf_log(struct kbf_dev *d, struct bio *bio)
{
	sector_t sector = bio->bi_iter.bi_sector;
	unsigned int bytes = bio->bi_iter.bi_size;
	struct dm_cdp_rec *rec;
	struct kbf_ctx *ctx;
	u32 flags = 0, payload = 0;
	u16 type;
	u64 off;

	if (bio->bi_opf & REQ_FUA)
		flags |= DM_CDP_F_FUA;
	if (bio->bi_opf & REQ_PREFLUSH)
		flags |= DM_CDP_F_PREFLUSH;

	switch (bio_op(bio)) {
	case REQ_OP_WRITE:
		if (!bytes) {
			if (!(bio->bi_opf & REQ_PREFLUSH))
				return false;
			type = DM_CDP_REC_FLUSH;
			sector = 0;
		} else {
			type = DM_CDP_REC_WRITE;
			payload = bytes;
		}
		break;
	case REQ_OP_FLUSH:
		type = DM_CDP_REC_FLUSH;
		sector = 0;
		bytes = 0;
		break;
	case REQ_OP_DISCARD:
	case REQ_OP_SECURE_ERASE:
		type = DM_CDP_REC_DISCARD;
		break;
	case REQ_OP_WRITE_ZEROES:
		type = DM_CDP_REC_ZERO;
		break;
	default:
		return false;		/* reads and everything else */
	}

	kbf_mark(d, sector, bytes);

	ctx = mempool_alloc(kbf_ctx_pool, GFP_NOIO | __GFP_NOWARN);
	if (!ctx) {
		spin_lock(&d->lock);
		d->overflows++;
		d->overflowed = true;
		d->gap_pending = true;
		spin_unlock(&d->lock);
		return false;
	}

	rec = kbf_reserve(d, type, flags, sector, bytes, payload, &off);
	ctx->dev = d;
	ctx->logged = rec != NULL;
	ctx->rec_off = off;
	if (rec) {
		if (payload)
			kbf_copy_bio_data(rec, bio);
		smp_store_release(&rec->state, DM_CDP_ST_DATA);
	}
	ctx->orig_end_io = bio->bi_end_io;
	ctx->orig_private = bio->bi_private;
	atomic_inc(&d->inflight);
	bio->bi_end_io = kbf_end_io;
	bio->bi_private = ctx;
	return true;
}

static void kbf_submit_bio(struct bio *bio)
{
	struct gendisk *disk = bio->bi_bdev->bd_disk;
	void (*orig)(struct bio *bio) = NULL;
	struct kbf_dev *d;
	int idx;

	idx = srcu_read_lock(&kbf_srcu);
	d = xa_load(&kbf_by_devt, disk_devt(disk));
	if (d && !READ_ONCE(d->dead)) {
		orig = d->orig_submit;
		/*
		 * dm resubmits the remainder of a split bio, and bios it held
		 * while suspended (lvchange --refresh, resize), through
		 * submit_bio_noacct: the same bio comes back here. It was
		 * logged in full the first time, so pass it straight on.
		 */
		if (bio->bi_end_io != kbf_end_io &&
		    (op_is_write(bio_op(bio)) || bio_op(bio) == REQ_OP_FLUSH)) {
			sector_t cap = bdev_nr_sectors(bio->bi_bdev);

			if (unlikely(cap > READ_ONCE(d->nr_sectors)))
				kbf_grow(d, cap);
			kbf_log(d, bio);
		}
	} else if (d) {
		orig = d->orig_submit;
	}
	srcu_read_unlock(&kbf_srcu, idx);

	if (!orig) {
		/*
		 * Detached between the submitter reading disk->fops and us
		 * running: the original ops are back in place.
		 */
		orig = READ_ONCE(disk->fops)->submit_bio;
		if (WARN_ON_ONCE(!orig || orig == kbf_submit_bio)) {
			bio_io_error(bio);
			return;
		}
	}
	orig(bio);
}

/* ------------------------------------------------------------------ */
/* ring consumer: /dev/kvmdrbfN (same ABI as /dev/cdpN)               */

static struct dm_cdp_rec *kbf_next(struct kbf_dev *d, u64 *pos)
{
	for (;;) {
		u64 head = smp_load_acquire(&d->head);
		u64 p = *pos, ppos;
		struct dm_cdp_rec *rec;

		if (p >= head)
			return NULL;
		ppos = p % d->ring_size;
		if (d->ring_size - ppos < sizeof(*rec)) {
			*pos = p + (d->ring_size - ppos);
			continue;
		}
		rec = d->ring + ppos;
		if (rec->type == DM_CDP_REC_PAD) {
			*pos = p + rec->rec_len;
			continue;
		}
		return rec;
	}
}

static bool kbf_readable(struct kbf_dev *d)
{
	u64 pos = READ_ONCE(d->tail);
	struct dm_cdp_rec *rec = kbf_next(d, &pos);

	return rec && smp_load_acquire(&rec->state) == DM_CDP_ST_COMMITTED;
}

static ssize_t kbf_read(struct file *f, char __user *buf, size_t count, loff_t *ppos)
{
	struct kbf_dev *d = f->private_data;
	size_t copied = 0;
	int ret = 0;

	if (mutex_lock_interruptible(&d->read_lock))
		return -ERESTARTSYS;

	for (;;) {
		struct dm_cdp_rec *rec;
		u64 pos = d->tail;

		rec = kbf_next(d, &pos);
		if (!rec || smp_load_acquire(&rec->state) != DM_CDP_ST_COMMITTED) {
			if (copied)
				break;
			if (READ_ONCE(d->dead)) {
				ret = 0;
				break;
			}
			if (f->f_flags & O_NONBLOCK) {
				ret = -EAGAIN;
				break;
			}
			mutex_unlock(&d->read_lock);
			ret = wait_event_interruptible(d->wq, kbf_readable(d) || READ_ONCE(d->dead));
			if (ret)
				return ret;
			if (mutex_lock_interruptible(&d->read_lock))
				return -ERESTARTSYS;
			continue;
		}
		if (rec->rec_len > count - copied) {
			if (!copied)
				ret = -EMSGSIZE;
			break;
		}
		if (copy_to_user(buf + copied, rec, rec->rec_len)) {
			if (!copied)
				ret = -EFAULT;
			break;
		}
		copied += rec->rec_len;
		WRITE_ONCE(d->tail, pos + rec->rec_len);
	}

	mutex_unlock(&d->read_lock);
	return copied ? copied : ret;
}

static __poll_t kbf_poll(struct file *f, poll_table *wait)
{
	struct kbf_dev *d = f->private_data;
	__poll_t mask = 0;

	poll_wait(f, &d->wq, wait);
	if (kbf_readable(d))
		mask |= EPOLLIN | EPOLLRDNORM;
	if (READ_ONCE(d->dead))
		mask |= EPOLLHUP;
	return mask;
}

static u64 kbf_bitmap_bytes(struct kbf_dev *d)
{
	return BITS_TO_LONGS(d->nbits) * sizeof(unsigned long);
}

static long kbf_ioctl_status(struct kbf_dev *d, void __user *arg)
{
	struct dm_cdp_status s;

	memset(&s, 0, sizeof(s));
	s.abi_version = DM_CDP_ABI_VERSION;
	/* kvmdr-bf: which block device this is (major << 32 | minor), so a
	 * restarted consumer can find its existing attachment */
	s.reserved[0] = ((u64)MAJOR(d->devt) << 32) | MINOR(d->devt);
	s.chunk_sectors = d->chunk_sectors;
	s.minor = d->minor;
	read_lock(&d->bm_lock);
	s.dev_sectors = d->nr_sectors;
	s.bitmap_bits = d->nbits;
	s.bitmap_bytes = kbf_bitmap_bytes(d);
	s.bitmap_set = bitmap_weight(d->bitmap, d->nbits);
	read_unlock(&d->bm_lock);
	s.ring_size = d->ring_size;

	spin_lock(&d->lock);
	s.ring_used = d->head - READ_ONCE(d->tail);
	s.seq_next = d->seq_next;
	s.records = atomic64_read(&d->records);
	s.bytes_logged = atomic64_read(&d->bytes_logged);
	s.overflows = d->overflows;
	if (d->overflowed)
		s.flags |= DM_CDP_S_OVERFLOWED;
	spin_unlock(&d->lock);
	if (READ_ONCE(d->dead))
		s.flags |= DM_CDP_S_DEAD;
	if (READ_ONCE(d->resync))
		s.flags |= DM_CDP_S_RESYNC;

	return copy_to_user(arg, &s, sizeof(s)) ? -EFAULT : 0;
}

static long kbf_ioctl_bitmap(struct kbf_dev *d, void __user *arg)
{
	struct dm_cdp_bitmap req;
	unsigned long *tmp;
	u64 bytes;
	unsigned long nlongs, i;
	long ret = 0;

	if (copy_from_user(&req, arg, sizeof(req)))
		return -EFAULT;
	for (;;) {
		u64 want = kbf_bitmap_bytes(d);	/* unlocked peek, rechecked below */

		if (req.len < want)
			return -ENOSPC;		/* caller re-reads status and retries */
		tmp = vmalloc(want);
		if (!tmp)
			return -ENOMEM;
		read_lock(&d->bm_lock);
		bytes = kbf_bitmap_bytes(d);
		nlongs = BITS_TO_LONGS(d->nbits);
		if (bytes <= want)
			break;
		/* the device grew between peek and lock */
		read_unlock(&d->bm_lock);
		vfree(tmp);
	}
	if (req.flags & DM_CDP_BM_CLEAR) {
		for (i = 0; i < nlongs; i++)
			tmp[i] = xchg(&d->bitmap[i], 0UL);
	} else {
		for (i = 0; i < nlongs; i++)
			tmp[i] = READ_ONCE(d->bitmap[i]);
	}
	read_unlock(&d->bm_lock);
	if (req.flags & DM_CDP_BM_CLEAR) {
		spin_lock(&d->lock);
		d->overflowed = false;
		spin_unlock(&d->lock);
	}
	if (copy_to_user(u64_to_user_ptr(req.buf), tmp, bytes))
		ret = -EFAULT;
	vfree(tmp);
	return ret;
}

static long kbf_ioctl(struct file *f, unsigned int cmd, unsigned long arg)
{
	struct kbf_dev *d = f->private_data;
	void __user *uarg = (void __user *)arg;

	switch (cmd) {
	case DM_CDP_IOC_STATUS:
		return kbf_ioctl_status(d, uarg);
	case DM_CDP_IOC_BITMAP:
		return kbf_ioctl_bitmap(d, uarg);
	case DM_CDP_IOC_BITMAP_CLEAR:
		write_lock(&d->bm_lock);
		bitmap_zero(d->bitmap, d->nbits);
		write_unlock(&d->bm_lock);
		spin_lock(&d->lock);
		d->overflowed = false;
		spin_unlock(&d->lock);
		return 0;
	case DM_CDP_IOC_RESET_STATS:
		atomic64_set(&d->records, 0);
		atomic64_set(&d->bytes_logged, 0);
		spin_lock(&d->lock);
		d->overflows = 0;
		spin_unlock(&d->lock);
		return 0;
	default:
		return -ENOTTY;
	}
}

static void kbf_free(struct kref *kref)
{
	struct kbf_dev *d = container_of(kref, struct kbf_dev, kref);

	vfree(d->ring);
	bitmap_free(d->bitmap);
	ida_free(&kbf_ida, d->minor);
	kfree(d);
	module_put(THIS_MODULE);
}

static int kbf_open(struct inode *inode, struct file *f)
{
	struct kbf_dev *d = container_of(inode->i_cdev, struct kbf_dev, cdev);

	if (READ_ONCE(d->dead))
		return -ENODEV;
	kref_get(&d->kref);
	f->private_data = d;
	return stream_open(inode, f);
}

static int kbf_release(struct inode *inode, struct file *f)
{
	struct kbf_dev *d = f->private_data;

	kref_put(&d->kref, kbf_free);
	return 0;
}

static const struct file_operations kbf_fops = {
	.owner		= THIS_MODULE,
	.open		= kbf_open,
	.release	= kbf_release,
	.read		= kbf_read,
	.poll		= kbf_poll,
	.unlocked_ioctl	= kbf_ioctl,
	.compat_ioctl	= compat_ptr_ioctl,
};

/* ------------------------------------------------------------------ */
/* attach / detach                                                    */

static struct block_device *kbf_bdev(struct kbf_dev *d)
{
#ifdef KBF_BDEV_FILE
	return file_bdev(d->bdev_file);
#else
	return d->bdev_handle->bdev;
#endif
}

static void kbf_close_bdev(struct kbf_dev *d)
{
#ifdef KBF_BDEV_FILE
	fput(d->bdev_file);
#else
	bdev_release(d->bdev_handle);
#endif
}

static int kbf_attach(struct kvmdr_bf_attach *a)
{
	dev_t devt = MKDEV(a->major, a->minor);
	struct block_device *bdev;
	struct gendisk *disk;
	struct kbf_dev *d;
	struct kbf_ops *ops;
	u64 rmb = a->ring_mb ? a->ring_mb : ring_mb;
	int ret;

	if (!rmb || rmb > 4096 || !chunk_kb || (chunk_kb & (chunk_kb - 1)))
		return -EINVAL;

	d = kzalloc(sizeof(*d), GFP_KERNEL);
	if (!d)
		return -ENOMEM;
	spin_lock_init(&d->lock);
	rwlock_init(&d->bm_lock);
	mutex_init(&d->read_lock);
	init_waitqueue_head(&d->wq);
	init_waitqueue_head(&d->inflight_wq);
	atomic_set(&d->inflight, 0);
	kref_init(&d->kref);
	d->minor = -1;

#ifdef KBF_BDEV_FILE
	d->bdev_file = bdev_file_open_by_dev(devt, BLK_OPEN_READ, NULL, NULL);
	if (IS_ERR(d->bdev_file)) {
		ret = PTR_ERR(d->bdev_file);
		goto err_free;
	}
#else
	d->bdev_handle = bdev_open_by_dev(devt, BLK_OPEN_READ, NULL, NULL);
	if (IS_ERR(d->bdev_handle)) {
		ret = PTR_ERR(d->bdev_handle);
		goto err_free;
	}
#endif
	bdev = kbf_bdev(d);
	disk = bdev->bd_disk;
	if (bdev_is_partition(bdev)) {
		pr_err("kvmdr-bf [FAILED] %pg is a partition; attach to the whole device\n", bdev);
		ret = -EINVAL;
		goto err_bdev;
	}
	if (!disk->fops->submit_bio) {
		pr_err("kvmdr-bf [FAILED] %pg has no submit_bio (not device-mapper)\n", bdev);
		ret = -EOPNOTSUPP;
		goto err_bdev;
	}
	if (disk->fops->submit_bio == kbf_submit_bio || xa_load(&kbf_by_devt, disk_devt(disk))) {
		ret = -EBUSY;
		goto err_bdev;
	}

	d->disk = disk;
	d->devt = disk_devt(disk);
	d->nr_sectors = bdev_nr_sectors(bdev);
	d->orig_ops = disk->fops;
	d->orig_submit = disk->fops->submit_bio;

	d->ring_size = rmb << 20;
	d->ring = vmalloc(d->ring_size);
	if (!d->ring) {
		ret = -ENOMEM;
		goto err_bdev;
	}
	d->chunk_sectors = chunk_kb * 2;
	d->nbits = DIV_ROUND_UP((u64)d->nr_sectors, d->chunk_sectors);
	d->bitmap = bitmap_zalloc(d->nbits, GFP_KERNEL);
	if (!d->bitmap) {
		ret = -ENOMEM;
		goto err_ring;
	}

	d->minor = ida_alloc_max(&kbf_ida, KBF_MAX_MINORS - 1, GFP_KERNEL);
	if (d->minor < 0) {
		ret = d->minor;
		goto err_bitmap;
	}
	cdev_init(&d->cdev, &kbf_fops);
	d->cdev.owner = THIS_MODULE;
	ret = cdev_add(&d->cdev, MKDEV(MAJOR(kbf_devt), d->minor), 1);
	if (ret)
		goto err_ida;
	d->device = device_create(kbf_class, NULL, MKDEV(MAJOR(kbf_devt), d->minor), d,
				  "kvmdrbf%d", d->minor);
	if (IS_ERR(d->device)) {
		ret = PTR_ERR(d->device);
		goto err_cdev;
	}

	ops = kzalloc(sizeof(*ops), GFP_KERNEL);
	if (!ops) {
		ret = -ENOMEM;
		goto err_device;
	}
	memcpy(&ops->ops, disk->fops, sizeof(ops->ops));
	ops->ops.submit_bio = kbf_submit_bio;
	d->ops = ops;

	/* publish the device before any bio can reach the hook */
	ret = xa_err(xa_store(&kbf_by_devt, d->devt, d, GFP_KERNEL));
	if (ret)
		goto err_ops;
	__module_get(THIS_MODULE);	/* dropped in kbf_free */
	smp_wmb();
	WRITE_ONCE(disk->fops, &ops->ops);

	a->out_minor = d->minor;
	pr_info("kvmdr-bf attached to %pg (%llu sectors) as /dev/kvmdrbf%d, ring %llu MiB [SUCCESS]\n",
		bdev, (unsigned long long)d->nr_sectors, d->minor, rmb);
	return 0;

err_ops:
	kfree(ops);
err_device:
	device_destroy(kbf_class, MKDEV(MAJOR(kbf_devt), d->minor));
err_cdev:
	cdev_del(&d->cdev);
err_ida:
	ida_free(&kbf_ida, d->minor);
err_bitmap:
	bitmap_free(d->bitmap);
err_ring:
	vfree(d->ring);
err_bdev:
	kbf_close_bdev(d);
err_free:
	kfree(d);
	pr_err("kvmdr-bf [FAILED] attach %u:%u: %d\n", a->major, a->minor, ret);
	return ret;
}

static struct kbf_dev *kbf_find_minor(int minor)
{
	struct kbf_dev *d;
	unsigned long idx;

	xa_for_each(&kbf_by_devt, idx, d)
		if (d->minor == minor)
			return d;
	return NULL;
}

static void kbf_detach_dev(struct kbf_dev *d)
{
	/* 1. new bios go straight to the original submit_bio again */
	WRITE_ONCE(d->disk->fops, d->orig_ops);
	/* 2. stop logging; then wait until no CPU is inside the hook */
	WRITE_ONCE(d->dead, true);
	xa_erase(&kbf_by_devt, d->devt);
	synchronize_srcu(&kbf_srcu);
	/* 3. wait for every wrapped bio to complete */
	wait_event(d->inflight_wq, atomic_read(&d->inflight) == 0);
	/* 4. the ops copy may still be referenced by a racing submitter */
	list_add(&d->ops->list, &kbf_old_ops);

	wake_up_all(&d->wq);
	device_destroy(kbf_class, MKDEV(MAJOR(kbf_devt), d->minor));
	cdev_del(&d->cdev);
	pr_info("kvmdr-bf detached from %pg [SUCCESS]\n", kbf_bdev(d));
	kbf_close_bdev(d);
	/* ring and bitmap live on until the last reader closes */
	kref_put(&d->kref, kbf_free);
}

static int kbf_detach(int minor)
{
	struct kbf_dev *d = kbf_find_minor(minor);

	if (!d)
		return -ENOENT;
	kbf_detach_dev(d);
	return 0;
}

static long kbf_ctl_ioctl(struct file *f, unsigned int cmd, unsigned long arg)
{
	void __user *uarg = (void __user *)arg;
	long ret;

	if (!capable(CAP_SYS_ADMIN))
		return -EPERM;

	switch (cmd) {
	case KVMDR_BF_IOC_ATTACH: {
		struct kvmdr_bf_attach a;

		if (copy_from_user(&a, uarg, sizeof(a)))
			return -EFAULT;
		mutex_lock(&kbf_ctl_lock);
		ret = kbf_attach(&a);
		mutex_unlock(&kbf_ctl_lock);
		if (!ret && copy_to_user(uarg, &a, sizeof(a)))
			ret = -EFAULT;
		return ret;
	}
	case KVMDR_BF_IOC_DETACH: {
		struct kvmdr_bf_detach a;

		if (copy_from_user(&a, uarg, sizeof(a)))
			return -EFAULT;
		mutex_lock(&kbf_ctl_lock);
		ret = kbf_detach(a.minor);
		mutex_unlock(&kbf_ctl_lock);
		return ret;
	}
	default:
		return -ENOTTY;
	}
}

static const struct file_operations kbf_ctl_fops = {
	.owner		= THIS_MODULE,
	.unlocked_ioctl	= kbf_ctl_ioctl,
	.compat_ioctl	= compat_ptr_ioctl,
};

static struct miscdevice kbf_ctl = {
	.minor	= MISC_DYNAMIC_MINOR,
	.name	= KBF_NAME,
	.fops	= &kbf_ctl_fops,
	.mode	= 0600,
};

/* ------------------------------------------------------------------ */
/* module                                                             */

static int __init kbf_init(void)
{
	int ret;

	kbf_ctx_cache = KMEM_CACHE(kbf_ctx, 0);
	if (!kbf_ctx_cache)
		return -ENOMEM;
	kbf_ctx_pool = mempool_create_slab_pool(256, kbf_ctx_cache);
	if (!kbf_ctx_pool) {
		ret = -ENOMEM;
		goto err_cache;
	}
	ret = alloc_chrdev_region(&kbf_devt, 0, KBF_MAX_MINORS, KBF_NAME);
	if (ret)
		goto err_pool;
#if LINUX_VERSION_CODE >= KERNEL_VERSION(6, 4, 0)
	kbf_class = class_create(KBF_NAME);
#else
	kbf_class = class_create(THIS_MODULE, KBF_NAME);
#endif
	if (IS_ERR(kbf_class)) {
		ret = PTR_ERR(kbf_class);
		goto err_chrdev;
	}
	ret = misc_register(&kbf_ctl);
	if (ret)
		goto err_class;
	pr_info("kvmdr-bf %d loaded [SUCCESS]\n", KVMDR_BF_ABI_VERSION);
	return 0;

err_class:
	class_destroy(kbf_class);
err_chrdev:
	unregister_chrdev_region(kbf_devt, KBF_MAX_MINORS);
err_pool:
	mempool_destroy(kbf_ctx_pool);
err_cache:
	kmem_cache_destroy(kbf_ctx_cache);
	return ret;
}

static void __exit kbf_exit(void)
{
	struct kbf_ops *ops, *tmp;

	/* every attach holds a module reference, so nothing is attached here */
	misc_deregister(&kbf_ctl);
	synchronize_srcu(&kbf_srcu);
	synchronize_rcu();
	list_for_each_entry_safe(ops, tmp, &kbf_old_ops, list) {
		list_del(&ops->list);
		kfree(ops);
	}
	class_destroy(kbf_class);
	unregister_chrdev_region(kbf_devt, KBF_MAX_MINORS);
	mempool_destroy(kbf_ctx_pool);
	kmem_cache_destroy(kbf_ctx_cache);
	ida_destroy(&kbf_ida);
}

module_init(kbf_init);
module_exit(kbf_exit);

MODULE_DESCRIPTION("KVMDR block-device filter for continuous data protection");
MODULE_AUTHOR("KVMDR AI Limited");
MODULE_LICENSE("GPL");

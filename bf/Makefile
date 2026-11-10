# SPDX-License-Identifier: GPL-2.0
KVER ?= $(shell uname -r)
KDIR ?= /lib/modules/$(KVER)/build

modules:
	$(MAKE) -C $(KDIR) M=$(CURDIR) modules

load: modules
	-rmmod kvmdr-bf 2>/dev/null
	insmod kvmdr-bf.ko

clean:
	$(MAKE) -C $(KDIR) M=$(CURDIR) clean

.PHONY: modules load clean

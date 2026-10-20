#!/usr/bin/env python3
# SPDX-License-Identifier: GPL-2.0
"""rkcdp-pit - list a node's recovery points, or serve one over NBD. See rkpit.py."""
import os
import sys

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
import rkpit  # noqa: E402

if __name__ == "__main__":
    import rkver
    rkver.handle_argv("rkcdp-pit")
    rkpit.main()

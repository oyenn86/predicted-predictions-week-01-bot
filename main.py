#!/usr/bin/env python3
"""Sandbox entrypoint for predicted-predictions-week-01.

The live bot (bot.py) runs on the entrant's own machine against
predicted.gg. In the make.fun sandbox this program only copies the
bind receipt PREDICTED.json from /bot to /output, byte for byte.
"""

import os
import shutil
import sys

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))


def main() -> int:
    here = os.path.dirname(os.path.abspath(__file__))
    source = "/bot/PREDICTED.json"
    if not os.path.exists(source):
        source = os.path.join(here, "PREDICTED.json")
    out_dir = "/output" if os.path.isdir("/output") else here
    dest = os.path.join(out_dir, "PREDICTED.json")
    if os.path.abspath(source) != os.path.abspath(dest):
        shutil.copyfile(source, dest)
    print(f"copied {source} -> {dest}")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())

"""Deprecated wrapper: use ``python -m mqsim compare ...`` instead.

The command-line implementation lives in :mod:`mqsim.cli`.
"""

from __future__ import annotations

import sys

from mqsim.cli import main

if __name__ == "__main__":
    raise SystemExit(main(["compare", *sys.argv[1:]]))

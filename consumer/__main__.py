"""Entry point: `python -m consumer` (ADR 0003 section 6)."""

import sys

from .app import main

sys.exit(main())

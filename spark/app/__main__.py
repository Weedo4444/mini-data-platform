"""Entry point: `python3 -m app` (ADR 0004 section 6: Python is the parent of the JVM, so SIGTERM can drain)."""

import sys

from .main import main

sys.exit(main())

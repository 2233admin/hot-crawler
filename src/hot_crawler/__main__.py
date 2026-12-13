"""Entry point for `python -m hot_crawler`.

The import is absolute on purpose: the uv trampoline runs this file as a
script, where a relative import has no package context.
"""

from hot_crawler.cli import main

raise SystemExit(main())

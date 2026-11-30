#!/usr/bin/env python3
"""Compatibility entry point that delegates to :mod:`export_results`.

Previously built ``master_street_ids.csv`` from the legacy 25-settlement
``street_data.json`` dump.  The full national export now reads all
``data/diagnostic_report_*.csv`` files and LAMAS official street metadata,
writing release-ready CSV/gzip outputs to ``dist/``.
"""

from __future__ import annotations

from typing import Optional, Sequence

from export_results import main as export_main


def main(argv: Optional[Sequence[str]] = None) -> int:
    return export_main(argv)


if __name__ == "__main__":
    raise SystemExit(main())

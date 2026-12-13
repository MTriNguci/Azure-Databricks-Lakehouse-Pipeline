"""Upload raw CSVs to ADLS Gen2 with azcopy.

Local-only dry run needs no Azure account::

    python ingest/upload_raw.py --dry-run
"""

from __future__ import annotations

import argparse
import datetime as dt
import subprocess
from pathlib import Path

RAW_DIR = Path("data/raw")


def main() -> None:
    parser = argparse.ArgumentParser(description="Upload raw CSVs to the lake")
    parser.add_argument("--source", default=str(RAW_DIR))
    parser.add_argument("--storage", default="")
    parser.add_argument("--container", default="lake")
    parser.add_argument("--date", default=dt.date.today().isoformat())
    parser.add_argument("--dry-run", action="store_true")
    args = parser.parse_args()

    files = sorted(Path(args.source).glob("*.csv"))
    if not files:
        raise SystemExit(f"no CSV files found in {args.source}")

    dest = (
        f"https://{args.storage or '<storage>'}.blob.core.windows.net/"
        f"{args.container}/raw/olist/ingest_date={args.date}/"
    )
    command = ["azcopy", "copy", f"{args.source}/*.csv", dest, "--recursive"]

    if args.dry_run:
        print("dry run:", " ".join(command))
        for path in files:
            print(f"  {path.name} ({path.stat().st_size:,} bytes)")
        return

    if not args.storage:
        raise SystemExit("--storage is required (or use --dry-run)")

    print("running:", " ".join(command))
    subprocess.run(command, check=True)  # noqa: S603 - explicit, user-supplied command


if __name__ == "__main__":
    main()

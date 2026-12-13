"""
Synthetic Transaction Data Generator for Spark Structured Streaming Demo.

Generates reproducible, synthetic newline-delimited JSON transaction events
into data/streaming/incoming/ (completely separate from bank.csv).
"""

from __future__ import annotations

import argparse
import json
import logging
import random
import sys
import time
from datetime import datetime, timedelta, timezone
from pathlib import Path
from typing import List

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s [%(levelname)s] %(message)s",
)
logger = logging.getLogger("generate_transactions")

MERCHANT_CATEGORIES = [
    "groceries", "utilities", "retail", "travel", "dining", "electronics", "healthcare"
]
TRANSACTION_TYPES = ["debit", "credit", "transfer", "payment"]
TRANSACTION_STATUSES = ["completed", "completed", "completed", "pending"]
CHANNELS = ["mobile_app", "web_banking", "atm", "pos_terminal", "branch"]
CITIES = ["Mumbai", "Bengaluru", "Delhi", "Hyderabad", "Pune", "Chennai"]


def generate_events(
    num_events: int,
    seed: int,
    high_value_ratio: float = 0.12,
    base_time: datetime | None = None,
) -> List[dict]:
    """Generate deterministic synthetic transaction records."""
    rng = random.Random(seed)
    start_ts = base_time or datetime(2026, 12, 11, 10, 0, 0, tzinfo=timezone.utc)
    events: List[dict] = []

    for idx in range(1, num_events + 1):
        is_high_value = rng.random() < high_value_ratio
        if is_high_value:
            amount = round(rng.uniform(10500.0, 48000.0), 2)
        else:
            amount = round(rng.uniform(25.0, 4500.0), 2)

        event_ts = start_ts + timedelta(seconds=idx * rng.randint(5, 25))
        events.append(
            {
                "transaction_id": f"SYNTH-TXN-{seed}-{idx:05d}",
                "customer_id": f"SYNTH-CUST-{rng.randint(1000, 1150)}",
                "transaction_amount": amount,
                "merchant_category": rng.choice(MERCHANT_CATEGORIES),
                "transaction_type": rng.choice(TRANSACTION_TYPES),
                "transaction_timestamp": event_ts.strftime("%Y-%m-%dT%H:%M:%SZ"),
                "transaction_status": rng.choice(TRANSACTION_STATUSES),
                "channel": rng.choice(CHANNELS),
                "city": rng.choice(CITIES),
            }
        )
    return events


def write_batches(
    events: List[dict],
    output_dir: Path,
    batch_size: int,
    interval: float,
    seed: int,
    overwrite: bool = False,
) -> List[Path]:
    """Write synthetic events as newline-delimited JSON batch files."""
    output_dir.mkdir(parents=True, exist_ok=True)
    existing = list(output_dir.glob("*.json"))
    if existing and overwrite:
        for f in existing:
            f.unlink()
        logger.info("Cleared %d existing JSON files (--overwrite enabled).", len(existing))
        run_tag = f"seed{seed}"
    elif existing:
        run_tag = f"seed{seed}_{int(time.time())}"
        logger.info(
            "Existing JSON files detected (%d); using unique run tag '%s' to avoid overwriting.",
            len(existing),
            run_tag,
        )
    else:
        run_tag = f"seed{seed}"

    created_files: List[Path] = []
    for batch_idx, start in enumerate(range(0, len(events), batch_size), start=1):
        batch = events[start : start + batch_size]
        out_file = output_dir / f"transactions_{run_tag}_batch_{batch_idx:03d}.json"
        with out_file.open("w", encoding="utf-8") as fh:
            for rec in batch:
                fh.write(json.dumps(rec) + "\n")
        created_files.append(out_file)
        logger.info("Wrote %d events to %s", len(batch), out_file)
        if interval > 0 and start + batch_size < len(events):
            time.sleep(interval)

    return created_files


def parse_args(argv: List[str] | None = None) -> argparse.Namespace:
    parser = argparse.ArgumentParser(
        description="Generate reproducible synthetic transaction JSON files for Spark Structured Streaming."
    )
    parser.add_argument("--num-events", type=int, default=60, help="Total synthetic events to generate (>0).")
    parser.add_argument("--batch-size", type=int, default=15, help="Events per JSON batch file (>0).")
    parser.add_argument("--interval", type=float, default=0.0, help="Seconds to wait between batches (>=0).")
    parser.add_argument("--seed", type=int, default=42, help="Random seed for reproducibility.")
    parser.add_argument(
        "--output-dir",
        type=str,
        default="data/streaming/incoming",
        help="Target directory for JSON event files.",
    )
    parser.add_argument(
        "--overwrite",
        action="store_true",
        help="Clear existing *.json files in output-dir before writing.",
    )
    args = parser.parse_args(argv)
    if args.num_events <= 0:
        parser.error("--num-events must be > 0")
    if args.batch_size <= 0:
        parser.error("--batch-size must be > 0")
    if args.interval < 0:
        parser.error("--interval must be >= 0")
    return args


def main() -> int:
    args = parse_args()
    project_root = Path(__file__).resolve().parents[2]
    out_dir = Path(args.output_dir)
    if not out_dir.is_absolute():
        out_dir = project_root / out_dir

    events = generate_events(num_events=args.num_events, seed=args.seed)
    files = write_batches(
        events=events,
        output_dir=out_dir,
        batch_size=args.batch_size,
        interval=args.interval,
        seed=args.seed,
        overwrite=args.overwrite,
    )
    high_val_count = sum(1 for e in events if e["transaction_amount"] >= 10000.0)
    logger.info(
        "Generation complete: %d events (%d >= 10,000 threshold) across %d files in %s",
        len(events),
        high_val_count,
        len(files),
        out_dir,
    )
    return 0


if __name__ == "__main__":
    raise SystemExit(main())

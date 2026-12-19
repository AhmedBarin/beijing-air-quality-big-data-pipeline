"""Simulated real-time IoT sensor feed using unseen 2017 hold-out data.

Reads data/processed/stream_source_2017/ (created by Task 1) and emits
chronological CSV micro-batches atomically into data/stream_input/ using the
exact raw station schema (including "PM2.5" and "NA" for missing readings).
"""

from __future__ import annotations

import argparse
import json
import os
import shutil
import time
from pathlib import Path

import pandas as pd

from src.config import STREAM_INPUT_DIR, STREAM_SOURCE_PATH

OUTPUT_COLUMNS = [
    ("row_no", "No"),
    ("year", "year"),
    ("month", "month"),
    ("day", "day"),
    ("hour", "hour"),
    ("pm25", "PM2.5"),
    ("pm10", "PM10"),
    ("so2", "SO2"),
    ("no2", "NO2"),
    ("co", "CO"),
    ("o3", "O3"),
    ("temp", "TEMP"),
    ("pres", "PRES"),
    ("dewp", "DEWP"),
    ("rain", "RAIN"),
    ("wd", "wd"),
    ("wspm", "WSPM"),
    ("station", "station"),
]

OFFSET_FILE = STREAM_INPUT_DIR / ".producer_offset.json"


def reset_stream_input() -> None:
    if STREAM_INPUT_DIR.exists():
        for item in STREAM_INPUT_DIR.iterdir():
            if item.is_dir():
                shutil.rmtree(item)
            else:
                item.unlink()
    STREAM_INPUT_DIR.mkdir(parents=True, exist_ok=True)


def load_offset() -> int:
    if OFFSET_FILE.exists():
        try:
            data = json.loads(OFFSET_FILE.read_text(encoding="utf-8"))
            return int(data.get("next_hour_index", 0))
        except Exception:
            return 0
    return 0


def save_offset(next_hour_index: int) -> None:
    tmp = OFFSET_FILE.with_suffix(".tmp")
    tmp.write_text(json.dumps({"next_hour_index": next_hour_index}), encoding="utf-8")
    os.replace(tmp, OFFSET_FILE)


def main() -> None:
    parser = argparse.ArgumentParser(description="Replay 2017 Beijing air-quality batches.")
    parser.add_argument("--hours-per-batch", type=int, default=3, help="Hours per emitted CSV file")
    parser.add_argument("--interval", type=float, default=2.0, help="Seconds between micro-batches")
    parser.add_argument("--max-batches", type=int, default=20, help="Number of batches (0 = all remaining)")
    parser.add_argument("--initial-delay", type=float, default=0.0, help="Seconds to wait before first batch")
    parser.add_argument("--reset", action="store_true", help="Clear stream_input and restart from 2017-01-01")
    args = parser.parse_args()

    if not STREAM_SOURCE_PATH.exists():
        raise FileNotFoundError(
            f"Stream source Parquet not found at {STREAM_SOURCE_PATH}. "
            "Run Task 1 (batch_etl_sql.py) first."
        )

    if args.reset:
        reset_stream_input()
        print("Cleared stream_input directory and reset offset to 0.")
    else:
        STREAM_INPUT_DIR.mkdir(parents=True, exist_ok=True)

    if args.initial_delay > 0:
        print(f"Waiting {args.initial_delay:.1f}s for Structured Streaming startup ...")
        time.sleep(args.initial_delay)

    df = pd.read_parquet(STREAM_SOURCE_PATH)
    df = df.sort_values(["timestamp", "station"]).reset_index(drop=True)
    unique_timestamps = df["timestamp"].drop_duplicates().sort_values().tolist()
    total_hours = len(unique_timestamps)

    if total_hours == 0:
        raise RuntimeError("No 2017 records available to stream.")

    start_idx = load_offset() % total_hours
    batches_emitted = 0
    cursor = start_idx

    print(
        f"Producer starting at hour index {cursor}/{total_hours} "
        f"({unique_timestamps[cursor]}), hours_per_batch={args.hours_per_batch}, "
        f"interval={args.interval}s, max_batches={args.max_batches}"
    )

    rename_map = dict(OUTPUT_COLUMNS)
    src_cols = [c for c, _ in OUTPUT_COLUMNS]

    while args.max_batches == 0 or batches_emitted < args.max_batches:
        end_idx = min(cursor + args.hours_per_batch, total_hours)
        batch_ts = unique_timestamps[cursor:end_idx]
        batch_df = df[df["timestamp"].isin(batch_ts)][src_cols].rename(columns=rename_map)

        ts_tag = pd.Timestamp(batch_ts[0]).strftime("%Y%m%d_%H%M")
        run_tag = int(time.time() * 1000)
        final_file = STREAM_INPUT_DIR / f"aq_batch_{ts_tag}_{batches_emitted + 1:04d}_{run_tag}.csv"
        tmp_file = final_file.with_suffix(".tmp")

        # Write atomically so Spark Structured Streaming never reads partial files
        batch_df.to_csv(tmp_file, index=False, na_rep="NA")
        os.replace(tmp_file, final_file)

        batches_emitted += 1
        print(
            f"[Producer Batch {batches_emitted}] Wrote {len(batch_df)} rows "
            f"({batch_ts[0]} -> {batch_ts[-1]}) to {final_file.name}",
            flush=True,
        )

        cursor = end_idx % total_hours
        save_offset(cursor)

        if args.max_batches != 0 and batches_emitted >= args.max_batches:
            break
        if args.max_batches == 0 and end_idx >= total_hours:
            print("Reached end of 2017 hold-out dataset.")
            break
        time.sleep(args.interval)

    print(f"Producer finished: emitted {batches_emitted} batches.")


if __name__ == "__main__":
    main()

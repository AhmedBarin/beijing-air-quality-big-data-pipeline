import argparse
import json
import os
import shutil
import time

import pandas as pd

from src.config import STREAM_IN, STREAM_SRC

COL_MAP = {
    "row_no": "No", "year": "year", "month": "month", "day": "day", "hour": "hour",
    "pm25": "PM2.5", "pm10": "PM10", "so2": "SO2", "no2": "NO2", "co": "CO", "o3": "O3",
    "temp": "TEMP", "pres": "PRES", "dewp": "DEWP", "rain": "RAIN", "wd": "wd",
    "wspm": "WSPM", "station": "station",
}
OFFSET_FILE = STREAM_IN / ".producer_offset.json"


def main():
    p = argparse.ArgumentParser()
    p.add_argument("--hours-per-batch", type=int, default=3)
    p.add_argument("--interval", type=float, default=2.0)
    p.add_argument("--max-batches", type=int, default=20, help="0 = all remaining")
    p.add_argument("--initial-delay", type=float, default=0.0)
    p.add_argument("--reset", action="store_true")
    args = p.parse_args()

    if args.reset and STREAM_IN.exists():
        shutil.rmtree(STREAM_IN)
    STREAM_IN.mkdir(parents=True, exist_ok=True)

    if args.initial_delay > 0:
        time.sleep(args.initial_delay)

    df = pd.read_parquet(STREAM_SRC).sort_values(["timestamp", "station"]).reset_index(drop=True)
    hours = sorted(df["timestamp"].unique())
    idx = json.loads(OFFSET_FILE.read_text()).get("next_hour_index", 0) % len(hours) if OFFSET_FILE.exists() else 0

    sent = 0
    while args.max_batches == 0 or sent < args.max_batches:
        end = min(idx + args.hours_per_batch, len(hours))
        chunk = hours[idx:end]
        batch = df[df["timestamp"].isin(chunk)][list(COL_MAP)].rename(columns=COL_MAP)

        tag = pd.Timestamp(chunk[0]).strftime("%Y%m%d_%H%M")
        out = STREAM_IN / f"aq_batch_{tag}_{sent + 1:04d}_{int(time.time() * 1000)}.csv"
        tmp = out.with_suffix(".tmp")
        # Write .tmp first then rename so Spark never reads a half-written file
        batch.to_csv(tmp, index=False, na_rep="NA")
        os.replace(tmp, out)

        sent += 1
        print(f"[Producer {sent}] {len(batch)} rows ({chunk[0]} -> {chunk[-1]}) -> {out.name}", flush=True)

        idx = end % len(hours)
        tmp_off = OFFSET_FILE.with_suffix(".tmp")
        tmp_off.write_text(json.dumps({"next_hour_index": idx}))
        os.replace(tmp_off, OFFSET_FILE)

        if (args.max_batches and sent >= args.max_batches) or (not args.max_batches and end >= len(hours)):
            break
        time.sleep(args.interval)

    print(f"Producer finished: {sent} batches.")


if __name__ == "__main__":
    main()

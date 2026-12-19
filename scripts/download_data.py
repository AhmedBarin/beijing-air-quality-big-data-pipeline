"""Download and extract the Beijing Multi-Site Air-Quality dataset (UCI #501).

Filters strictly to the 12 PRSA_Data_*.csv station files and ignores any
unrelated stray files bundled inside UCI's outer wrapper archive.
"""

from __future__ import annotations

import shutil
import tempfile
import urllib.request
import zipfile
from pathlib import Path

DATASET_URL = (
    "https://archive.ics.uci.edu/static/public/501/"
    "beijing+multi+site+air+quality+data.zip"
)
PROJECT_ROOT = Path(__file__).resolve().parent.parent
TARGET_DIR = PROJECT_ROOT / "data" / "raw" / "PRSA_Data_20130301-20170228"


def download_and_extract() -> None:
    TARGET_DIR.mkdir(parents=True, exist_ok=True)
    existing = sorted(TARGET_DIR.glob("PRSA_Data_*.csv"))
    if len(existing) == 12:
        print(f"Dataset already present ({len(existing)} CSV files) in {TARGET_DIR}")
        return

    with tempfile.TemporaryDirectory() as tmp:
        tmp_path = Path(tmp)
        outer_zip = tmp_path / "beijing_outer.zip"
        print(f"Downloading {DATASET_URL} ...")
        urllib.request.urlretrieve(DATASET_URL, outer_zip)

        with zipfile.ZipFile(outer_zip, "r") as zf:
            zf.extractall(tmp_path / "outer")

        inner_zips = list((tmp_path / "outer").rglob("PRSA*.zip"))
        if inner_zips:
            with zipfile.ZipFile(inner_zips[0], "r") as zf:
                zf.extractall(tmp_path / "inner")
            search_root = tmp_path / "inner"
        else:
            search_root = tmp_path / "outer"

        station_csvs = sorted(search_root.rglob("PRSA_Data_*.csv"))
        if len(station_csvs) != 12:
            raise RuntimeError(
                f"Expected 12 station CSV files, found {len(station_csvs)}"
            )

        for csv_file in station_csvs:
            shutil.copy2(csv_file, TARGET_DIR / csv_file.name)

    print(f"Extracted {len(station_csvs)} station CSV files to {TARGET_DIR}")


if __name__ == "__main__":
    download_and_extract()

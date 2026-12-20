import shutil
import tempfile
import urllib.request
import zipfile
from pathlib import Path

URL = "https://archive.ics.uci.edu/static/public/501/beijing+multi+site+air+quality+data.zip"
OUT_DIR = Path(__file__).resolve().parent.parent / "data" / "raw" / "PRSA_Data_20130301-20170228"


def main():
    OUT_DIR.mkdir(parents=True, exist_ok=True)
    if len(list(OUT_DIR.glob("PRSA_Data_*.csv"))) == 12:
        print(f"Already downloaded in {OUT_DIR}")
        return

    with tempfile.TemporaryDirectory() as tmp:
        tmp = Path(tmp)
        outer_zip = tmp / "outer.zip"
        print(f"Downloading {URL} ...")
        urllib.request.urlretrieve(URL, outer_zip)

        zipfile.ZipFile(outer_zip).extractall(tmp / "outer")
        inner = list((tmp / "outer").rglob("PRSA*.zip"))
        search_dir = tmp / "inner" if inner else tmp / "outer"
        if inner:
            zipfile.ZipFile(inner[0]).extractall(search_dir)

        csvs = sorted(search_dir.rglob("PRSA_Data_*.csv"))
        assert len(csvs) == 12, f"Expected 12 CSVs, found {len(csvs)}"
        for f in csvs:
            shutil.copy2(f, OUT_DIR / f.name)

    print(f"Saved 12 station CSVs to {OUT_DIR}")


if __name__ == "__main__":
    main()

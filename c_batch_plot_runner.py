"""
Batch plotting of the storm catalogue (entry point).

    python c_batch_plot_runner.py                       # mode / workers from config.py
    python c_batch_plot_runner.py --mode DELTA --workers 6
    python c_batch_plot_runner.py --ids 00998A_LI_1 01002A_GLM_0   # only these storms
    python c_batch_plot_runner.py --limit 20                        # first 20 storms (testing)

Modes
  FULL  : every storm of the catalogue
  DELTA : only storms whose unique_id is not yet an item of the OSC collection on GitHub
          (config.OSC_REPO / OSC_BRANCH / OSC_COLLECTION)

How it runs
  1. the lightning files the storms need are copied from config.DATA_DIR into ./cache,
     sorted by earthcare_id (see a_load_catalogue.py); the cache is deleted at the end of the
     run, also when it fails or is interrupted (keep it with --keep-cache)
  2. storms are grouped by earthcare_id; each group is one task for a worker process
  3. a worker checks the cheap things first (lightning counts, CPR reflectivity window) and only
     then reads MSI/ATLID, plots and saves. Several workers run side by side.
"""

import matplotlib
matplotlib.use("Agg")
import argparse
import csv
import os
import time
from concurrent.futures import ProcessPoolExecutor, as_completed
from pathlib import Path

import matplotlib.pyplot as plt
import pandas as pd
import requests
from a_load_catalogue import load_filtered_storms, prepare_lightning_cache, clear_lightning_cache


from config import (OUTPUT_DIR, MODE, N_WORKERS, MAX_TASKS_PER_CHILD,
                    OSC_REPO, OSC_BRANCH, OSC_COLLECTION,DATA_DIR)

# Counting thresholds
TIME_THRESHOLD = 150
DISTANCE_THRESHOLD = 2.5


# ----------------------------
# Storm selection
# ----------------------------
def catalogued_ids(repo=OSC_REPO, branch=OSC_BRANCH, collection=OSC_COLLECTION) -> set:
    """unique_ids that already have an item in the collection (item file name == item id)."""
    url = f"https://raw.githubusercontent.com/{repo}/{branch}/products/{collection}/collection.json"
    r = requests.get(url, timeout=60)
    r.raise_for_status()
    return {
        Path(link["href"]).stem
        for link in r.json().get("links", [])
        if link.get("rel") == "item"
    }


def select_storms(storm_df: pd.DataFrame, mode: str, ids=None, limit=None) -> pd.DataFrame:
    df = storm_df
    missing = df["peak_datetime"].isna()
    for oid in df.loc[missing, "earthcare_id"]:
        print(f"[WARN] Skipping orbit {oid} due to missing datetime")
    df = df[~missing]

    mode = mode.upper()
    if mode == "DELTA":
        done = catalogued_ids()
        print(f"DELTA: {len(done)} items already in {OSC_COLLECTION}")
        df = df[~df["unique_id"].isin(done)]
    elif mode != "FULL":
        raise ValueError(f"Unknown mode {mode!r} (use FULL or DELTA)")

    if ids:
        df = df[df["unique_id"].isin(ids)]
    if limit:
        df = df.head(limit)
    return df


# ----------------------------
# Worker side
# ----------------------------
_reader = None


def _err(e: Exception) -> str:
    """Short error text. Never includes request headers (they carry the bearer token)."""
    status = getattr(e, "status", None)
    if status is not None:                                   # aiohttp ClientResponseError
        url = str(getattr(getattr(e, "request_info", None), "real_url", "")).split("/")[-1]
        return f"HTTP {status} {getattr(e, 'message', '')} {url}".strip()
    text = str(e).replace("\n", " ")
    if "Bearer" in text:
        text = text.split("Bearer")[0] + "Bearer <hidden>"
    return f"{type(e).__name__}: {text[:300]}"


def _init_worker(cache_paths):
    global _reader
    from a_load_catalogue import EarthCareReader, use_cache
    use_cache(cache_paths)
    _reader = EarthCareReader()


def process_orbit(orbit_frame, rows, save_dir):
    """Download + plot every storm of one EarthCARE frame. Returns [(unique_id, status)]."""
    from a_load_catalogue import fetch_track_datasets, fetch_li_datasets, li_file_for
    from b_plot_storm import plot_storm_subplots
    from utils.lightning_utils import get_lightning_counts
    from utils.cpr_utils import _load_window

    results = []

    # 1) lightning counts: cheap -> decide before any EarthCARE download
    tracks, lis, candidates = {}, {}, []
    for row in rows:
        src = row["source"]
        try:
            if src not in tracks:
                tracks[src] = fetch_track_datasets(orbit_frame, src)
            has_counts = get_lightning_counts(row, tracks[src])[0] is not None
        except Exception as e:
            results.append((row["unique_id"], f"error: {_err(e)}"))
            continue
        if not has_counts:
            results.append((row["unique_id"], "skipped: no lightning counts"))
            continue
        if li_file_for(orbit_frame, src) is None:
            results.append((row["unique_id"], "skipped: no lightning file in mapping"))
            continue
        candidates.append(row)
    if not candidates:
        return results

    # 2) CPR reflectivity window (small files) -> second early exit
    try:
        hrefs = _reader.search(orbit_frame)
        if "fmr" not in hrefs:
            return results + [(r["unique_id"], "skipped: no CPR_FMR product") for r in candidates]
        prod = _reader.open_many(hrefs, ["fmr", "cd"])
    except Exception as e:
        return results + [(r["unique_id"], f"error: {_err(e)}") for r in candidates]

    keep = []
    for row in candidates:
        if _load_window(prod["fmr"], "reflectivity_no_attenuation_correction", row["peak_lat"])[0] is None:
            results.append((row["unique_id"], "skipped: no CPR data in window"))
        else:
            keep.append(row)
    if not keep:
        return results

    # 3) the large products, then plot
    try:
        prod.update(_reader.open_many(hrefs, ["msi", "atl"]))
    except Exception as e:
        return results + [(r["unique_id"], f"error: {_err(e)}") for r in keep]

    for row in keep:
        src = row["source"]
        try:
            if src not in lis:
                lis[src] = fetch_li_datasets(orbit_frame, src)
        except Exception as e:
            results.append((row["unique_id"], f"error: {_err(e)}"))
            continue
        file_lists = {
            "fmr": prod.get("fmr"), "cd": prod.get("cd"), "msi": prod.get("msi"),
            "atl": prod.get("atl"), "ctc": None, "actc": None, "aebd": None,
            "li": lis[src], "track": tracks[src],
        }
        out = Path(save_dir) / f"{row['unique_id']}.png"
        before = out.stat().st_mtime if out.exists() else None
        try:
            plot_storm_subplots(row, file_lists, save_dir=save_dir,
                                time_threshold=TIME_THRESHOLD, distance_threshold=DISTANCE_THRESHOLD)
            saved = out.exists() and out.stat().st_mtime != before
            results.append((row["unique_id"], "saved" if saved else "skipped: missing data"))
        except Exception as e:
            plt.close("all")
            results.append((row["unique_id"], f"error: {_err(e)}"))
    return results


# ----------------------------
# Main
# ----------------------------
def main():
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("--mode", default=MODE, choices=["FULL", "DELTA", "full", "delta"])
    ap.add_argument("--workers", type=int, default=N_WORKERS)
    ap.add_argument("--ids", nargs="+", help="only these unique_ids")
    ap.add_argument("--limit", type=int, help="only the first N selected storms")
    ap.add_argument("--out", default=OUTPUT_DIR, help="output folder (default: config.OUTPUT_DIR)")
    ap.add_argument("--keep-cache", action="store_true",
                    help="keep ./cache after the run (default: it is deleted at the end)")
    a = ap.parse_args()



    t0 = time.time()
    Path(a.out).mkdir(parents=True, exist_ok=True)
    storms = select_storms(load_filtered_storms(), a.mode, a.ids, a.limit)
    groups = list(storms.groupby("earthcare_id", sort=False))
    print(f"{a.mode.upper()}: {len(storms)} storms in {len(groups)} frames, {a.workers} workers, "
          f"data from {DATA_DIR}")
    if storms.empty:
        return

    report, n_done = [], 0
    try:
        cache_paths = prepare_lightning_cache(storms)

        with ProcessPoolExecutor(max_workers=a.workers, initializer=_init_worker, initargs=(cache_paths,),
                                 max_tasks_per_child=MAX_TASKS_PER_CHILD) as pool:
            futures = {}
            for orbit_frame, g in groups:
                rows = [row for _, row in g.iterrows()]
                futures[pool.submit(process_orbit, orbit_frame, rows, a.out)] = (orbit_frame, rows)

            for fut in as_completed(futures):
                orbit_frame, rows = futures[fut]
                try:
                    res = fut.result()
                except Exception as e:      # worker crashed
                    res = [(r["unique_id"], f"error: {_err(e)}") for r in rows]
                for uid, status in res:
                    n_done += 1
                    report.append((uid, orbit_frame, status))
                    print(f"[{n_done}/{len(storms)}] {uid}: {status}", flush=True)
    finally:
        # the cache is only needed during the run
        if a.keep_cache:
            print("[cache] kept (--keep-cache)")
        else:
            print(f"[cache] removed {clear_lightning_cache()} file(s)")

    report_path = Path(a.out) / "run_report.csv"
    with open(report_path, "w", newline="", encoding="utf-8") as f:
        w = csv.writer(f)
        w.writerow(["unique_id", "earthcare_id", "status"])
        w.writerows(sorted(report))

    counts = pd.Series([s.split(":")[0] for _, _, s in report]).value_counts().to_dict()
    print(f"Finished in {(time.time() - t0) / 60:.1f} min: {counts}. Report: {report_path}")


if __name__ == "__main__":
    main()

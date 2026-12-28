"""
Make local, query-friendly copies of the storm-data parquet files.

For every *.parquet under s3://EarthCODE/OSCAssets/storm-data/ :
  1) download it
  2) sort the rows by earthcare_id (STABLE: rows of the same earthcare_id keep their original order)
  3) write it to ./OSCAssets/storm-data/<same name>, with small row groups so that a filter on
     earthcare_id only reads 1-2 row groups (min/max statistics become tight once sorted)

All columns and the file metadata (pandas / GeoParquet "geo") are kept unchanged.
Files without an earthcare_id column are copied as they are.

Low memory: a file is never sorted in memory in one go. Its earthcare_id values are split into
contiguous ranges of ~--max-mem-mb each; for each range the local file is streamed, the rows of
that range are kept, stable-sorted and appended. Concatenating the ranges in order gives exactly
the global stable sort.

    python prepare_local_storm_data.py                 # all files
    python prepare_local_storm_data.py --only EC_track_lightning_GLM.parquet
    python prepare_local_storm_data.py --force         # rebuild files that already exist
"""

import argparse
import math
import shutil
import time
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path

import pyarrow as pa
import pyarrow.compute as pc
import pyarrow.dataset as ds
import pyarrow.parquet as pq
import s3fs

from config import BUCKET, PREFIX, S3_STORAGE_OPTIONS

OUT_DIR = Path("./OSCAssets/storm-data")
TMP_DIR = OUT_DIR / "_download"
SORT_COL = "earthcare_id"
ROW_GROUP_SIZE = 100_000

REMOTE_DIR = f"{BUCKET}{PREFIX}".replace("s3://", "").rstrip("/")   # EarthCODE/OSCAssets/storm-data


def list_remote(fs):
    files = sorted(p for p in fs.find(REMOTE_DIR) if p.endswith(".parquet"))
    return {Path(p).name: p for p in files}


def download(fs, remote: str) -> Path:
    TMP_DIR.mkdir(parents=True, exist_ok=True)
    local = TMP_DIR / Path(remote).name
    part = local.with_suffix(".part")
    fs.get_file(remote, str(part))
    part.replace(local)
    return local


def is_done(out: Path, n_rows: int) -> bool:
    if not out.exists():
        return False
    try:
        return pq.ParquetFile(out).metadata.num_rows == n_rows
    except Exception:
        return False


def id_ranges(local: Path, max_mem_mb: int):
    """Split the sorted distinct earthcare_ids into contiguous ranges of roughly max_mem_mb each."""
    pf = pq.ParquetFile(local)
    md = pf.metadata
    uncompressed = sum(md.row_group(i).total_byte_size for i in range(md.num_row_groups))
    n_parts = max(1, math.ceil(uncompressed / (max_mem_mb * 2**20)))

    ids = pf.read(columns=[SORT_COL]).column(SORT_COL)
    counts = pc.value_counts(ids.drop_null())
    values = counts.field("values")
    order = pc.sort_indices(values)
    values = values.take(order).to_pylist()
    freq = counts.field("counts").take(order).to_pylist()
    has_null = ids.null_count > 0

    target = math.ceil(len(ids) / n_parts)
    ranges, lo, acc = [], None, 0
    for v, c in zip(values, freq):
        if lo is None:
            lo = v
        acc += c
        if acc >= target:
            ranges.append((lo, v))
            lo, acc = None, 0
    if lo is not None:
        ranges.append((lo, values[-1]))
    return ranges, has_null, uncompressed


def sort_file(local: Path, out: Path, max_mem_mb: int):
    pf = pq.ParquetFile(local)
    schema = pf.schema_arrow                      # keeps pandas + geo metadata
    tmp = out.with_suffix(".tmp")

    if SORT_COL not in schema.names:
        shutil.copyfile(local, tmp)
        tmp.replace(out)
        return "copied (no earthcare_id)"

    ranges, has_null, uncompressed = id_ranges(local, max_mem_mb)
    dataset = ds.dataset(local, format="parquet")
    field = ds.field(SORT_COL)
    filters = [(field >= lo) & (field <= hi) for lo, hi in ranges]
    if has_null:
        filters.append(field.is_null())          # nulls go last, as in a normal sort

    writer = pq.ParquetWriter(
        tmp, schema,
        compression="zstd",
        write_page_index=True,
        sorting_columns=[pq.SortingColumn(schema.names.index(SORT_COL))],
    )
    try:
        for flt in filters:
            part = dataset.to_table(filter=flt)          # streamed scan, original row order kept
            part = part.take(pc.sort_indices(part, sort_keys=[(SORT_COL, "ascending")]))  # stable
            writer.write_table(part.replace_schema_metadata(schema.metadata),
                               row_group_size=ROW_GROUP_SIZE)
            del part
    finally:
        writer.close()
    tmp.replace(out)
    return f"sorted in {len(filters)} pass(es), {uncompressed / 1e6:.0f} MB uncompressed"


def verify(local: Path, out: Path):
    a, b = pq.ParquetFile(local).metadata, pq.ParquetFile(out).metadata
    assert a.num_rows == b.num_rows, f"row count differs: {a.num_rows} vs {b.num_rows}"
    if SORT_COL in b.schema.names:
        i = b.schema.names.index(SORT_COL)
        prev = None
        for g in range(b.num_row_groups):
            st = b.row_group(g).column(i).statistics
            if st is None or not st.has_min_max:
                continue
            assert prev is None or st.min >= prev, f"row group {g} not sorted"
            prev = st.max
    return b.num_row_groups


def main():
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("--only", nargs="+", help="only these file names")
    ap.add_argument("--force", action="store_true", help="rebuild files that already exist")
    ap.add_argument("--max-mem-mb", type=int, default=400, help="target size of one sort pass (default 400)")
    a = ap.parse_args()

    fs = s3fs.S3FileSystem(**S3_STORAGE_OPTIONS)
    remote = list_remote(fs)
    if a.only:
        remote = {k: v for k, v in remote.items() if k in a.only}
    OUT_DIR.mkdir(parents=True, exist_ok=True)

    todo = []
    for name, path in remote.items():
        n_rows = pq.ParquetFile(fs.open(path, "rb")).metadata.num_rows
        if not a.force and is_done(OUT_DIR / name, n_rows):
            print(f"[skip] {name} already done")
        else:
            todo.append((name, path))
    print(f"{len(todo)} of {len(remote)} files to process -> {OUT_DIR.resolve()}", flush=True)

    t_all = time.time()
    # download the next file while the current one is being sorted
    with ThreadPoolExecutor(max_workers=1) as pool:
        nxt = pool.submit(download, fs, todo[0][1]) if todo else None
        for k, (name, path) in enumerate(todo):
            t = time.time()
            local = nxt.result()
            nxt = pool.submit(download, fs, todo[k + 1][1]) if k + 1 < len(todo) else None
            t_dl = time.time() - t
            out = OUT_DIR / name
            msg = sort_file(local, out, a.max_mem_mb)
            n_rg = verify(local, out)
            local.unlink()
            print(f"[{k + 1}/{len(todo)}] {name}: {msg}; {n_rg} row groups, "
                  f"{out.stat().st_size / 1e6:.0f} MB (wait download {t_dl:.0f} s, total {time.time() - t:.0f} s)",
                  flush=True)

    shutil.rmtree(TMP_DIR, ignore_errors=True)
    print(f"Done in {(time.time() - t_all) / 60:.1f} min.")


if __name__ == "__main__":
    main()

"""
Data access for the storm plots.

Two sources:
  * lightning parquet files (storm list, along-track counts, LI/GLM groups), read from
    config.DATA_DIR: an s3:// URL (default) or a local folder, same code
  * EarthCARE products (HDF5) from the MAAP catalogue

The lightning files in DATA_DIR are not sorted by earthcare_id, so a per-orbit filter on them
would read the whole file every time. prepare_lightning_cache() therefore copies the files a run
needs into config.CACHE_DIR once: only the columns the plots use, STABLE-sorted by earthcare_id
(rows of one orbit keep their original order, so the plots are identical), small row groups.
Per-orbit reads then hit the local cache and only touch 1-2 row groups.

EarthCARE products are read partially: only the variables the plots use (and, for MSI, only the
two bands) instead of the whole ScienceData group.
"""

import io
import time
from concurrent.futures import ThreadPoolExecutor
from functools import lru_cache
from pathlib import Path

import fsspec
import geopandas as gpd
import pandas as pd
import pyarrow as pa
import pyarrow.compute as pc
import pyarrow.parquet as pq
import xarray as xr
from pystac_client import Client

from config import (
    CATALOG_URL, EC_COLLECTION, IO_PARAMS, PRODUCT_MAP,
    STORM_FILE, EARTHCARE_ID_MAPPING_FILE, TRACK_FILE_MAP, CACHE_DIR,
    data_path, data_storage_options,
)
from token_handling import get_earthcare_token_with_expiry

# Variables actually used by the plotting functions, per product.
# (add names here if you re-enable a panel, e.g. 'spectrum_width_integrated' for plot_doppler_sw)
PRODUCT_VARS = {
    "fmr": ["latitude", "reflectivity_no_attenuation_correction"],
    "cd":  ["latitude", "doppler_velocity_best_estimate"],
    "atl": ["ellipsoid_latitude", "mie_attenuated_backscatter"],
    "msi": ["pixel_values", "latitude", "longitude"],
}
MSI_BANDS = ["VIS", "TIR2"]
SMALL_PRODUCTS = ("fmr", "cd")          # a few MB: downloaded whole, in parallel

# Lightning columns actually used by the plotting functions
TRACK_COLUMNS = ["earthcare_id", "cluster_id", "lightning_count_2p5", "geometry"]
LI_COLUMNS = ["earthcare_id", "cluster_id", "ec_time_diff"]             # + lat/lon columns

CACHE_ROW_GROUP = 100_000
SORT_COL = "earthcare_id"


# ----------------------------
# Parquet files (local or s3)
# ----------------------------
def _source_fs():
    return fsspec.core.url_to_fs(data_path(""), **(data_storage_options() or {}))[0]


def _schema_names(name: str):
    with fsspec.open(data_path(name), "rb", **(data_storage_options() or {})) as f:
        return pq.read_schema(f).names


def load_filtered_storms() -> gpd.GeoDataFrame:
    gdf = gpd.read_parquet(
        data_path(STORM_FILE),
        storage_options=data_storage_options(),
    )

    gdf["peak_datetime"] = pd.to_datetime(gdf["peak_datetime"])

    # gdf = gdf[(gdf["peak_lon"] >= 9) & (gdf["peak_lon"] <= 22) &
    #           (gdf["peak_lat"] >= 47) & (gdf["peak_lat"] <= 52)]
    # gdf = gdf[(gdf['first_lightning_min'] >= -5) & (gdf['first_lightning_min'] <= 0)]

    return gdf


@lru_cache(maxsize=1)
def load_earthcare_mapping() -> pd.DataFrame:
    """EarthCARE ID -> list of lightning files (read once per process)."""
    return pd.read_parquet(
        data_path(EARTHCARE_ID_MAPPING_FILE),
        storage_options=data_storage_options(),
    ).set_index("earthcare_id")


def li_file_for(orbit_frame: str, source: str):
    """Same rule as before: first mapped file containing _<source>_. None if there is none."""
    mapping = load_earthcare_mapping()
    if orbit_frame not in mapping.index:
        return None
    matched = mapping.loc[orbit_frame].values[0]
    selected = [f for f in matched if f"_{source}_" in f]
    return selected[0] if selected else None


@lru_cache(maxsize=None)
def _li_columns(name: str):
    names = _schema_names(name)
    if "parallax_corrected_lat" in names and "parallax_corrected_lon" in names:
        return LI_COLUMNS + ["parallax_corrected_lat", "parallax_corrected_lon"]
    return LI_COLUMNS + ["latitude", "longitude"]


def _columns_for(name: str):
    return TRACK_COLUMNS if name in TRACK_FILE_MAP.values() else _li_columns(name)


# ----------------------------
# Local sorted cache (CACHE_DIR)
# ----------------------------
_cache_paths = {}       # source file name -> cache Path, set by prepare_lightning_cache / use_cache


def use_cache(paths: dict):
    """Tell this process which cache file to read for each source file (used by the workers)."""
    _cache_paths.update(paths)


def cache_path_for(name: str) -> Path:
    """Cache file of a source file. Its name carries the source ETag/size: a changed source gets a new file."""
    info = _source_fs().info(data_path(name))
    tag = info.get("ETag") or f"{info.get('size')}_{int(info.get('mtime', 0) or 0)}"
    tag = str(tag).strip('"').replace("-", "_")[:16]
    return Path(CACHE_DIR) / f"{Path(name).stem}.{tag}.parquet"


def _build_cache(name: str, out: Path):
    columns = _columns_for(name)
    fs, path = fsspec.core.url_to_fs(data_path(name), **(data_storage_options() or {}))
    with fs.open(path, "rb", block_size=32 * 2**20) as f:
        pf = pq.ParquetFile(f)
        # read only the needed columns, one row group at a time (keeps the file metadata:
        # pandas dtypes such as ec_time_diff -> timedelta, GeoParquet "geo")
        table = pa.concat_tables(pf.read_row_group(i, columns=columns) for i in range(pf.num_row_groups))
    # stable sort: rows of the same earthcare_id keep their original order
    table = table.take(pc.sort_indices(table, sort_keys=[(SORT_COL, "ascending")]))
    tmp = out.with_suffix(".tmp")
    pq.write_table(table, tmp, row_group_size=CACHE_ROW_GROUP, compression="zstd",
                   sorting_columns=[pq.SortingColumn(table.schema.names.index(SORT_COL))])
    tmp.replace(out)
    for old in Path(CACHE_DIR).glob(f"{Path(name).stem}.*.parquet"):   # older versions of this file
        if old != out:
            old.unlink(missing_ok=True)


def _ensure_cache(name: str) -> Path:
    out = cache_path_for(name)
    if not out.exists():
        out.parent.mkdir(parents=True, exist_ok=True)
        t = time.time()
        print(f"[cache] building {out.name} ...", flush=True)
        _build_cache(name, out)
        print(f"[cache] {out.name} ready ({time.time() - t:.0f} s, "
              f"{out.stat().st_size / 1e6:.0f} MB)", flush=True)
    return out


def prepare_lightning_cache(storms: pd.DataFrame, workers: int = 2) -> dict:
    """Make sure CACHE_DIR holds a sorted copy of every lightning file the storms need.
    Returns {source file name: cache Path}; pass it to use_cache() in other processes."""
    names = {TRACK_FILE_MAP[s] for s in storms["source"].unique()}
    for o, s in storms[["earthcare_id", "source"]].drop_duplicates().itertuples(index=False):
        n = li_file_for(o, s)
        if n:
            names.add(n)
    names = sorted(names)
    with ThreadPoolExecutor(max_workers=workers) as pool:
        paths = dict(zip(names, pool.map(_ensure_cache, names)))
    use_cache(paths)
    return paths


def clear_lightning_cache(paths: dict = None):
    """Delete cache files (default: all of CACHE_DIR's parquet files) and the folder if it ends up empty."""
    files = [Path(p) for p in paths.values()] if paths else list(Path(CACHE_DIR).glob("*.parquet"))
    files += list(Path(CACHE_DIR).glob("*.tmp"))          # leftovers of an interrupted build
    for f in files:
        f.unlink(missing_ok=True)
    for name in list(_cache_paths):
        if paths is None or name in paths:
            del _cache_paths[name]
    try:
        Path(CACHE_DIR).rmdir()                             # only succeeds if empty
    except OSError:
        pass
    return len(files)


def _lightning_path(name: str):
    """(path, storage_options): the cache file if there is one, else the source file."""
    if name in _cache_paths:
        return str(_cache_paths[name]), None
    return data_path(name), data_storage_options()


def fetch_track_datasets(orbit_frame: str, source: str) -> gpd.GeoDataFrame:
    """Along-track lightning counts of one orbit/frame."""
    path, opts = _lightning_path(TRACK_FILE_MAP[source])
    return gpd.read_parquet(
        path,
        columns=TRACK_COLUMNS,
        filters=[("earthcare_id", "==", orbit_frame)],
        storage_options=opts,
    )


def fetch_li_datasets(orbit_frame: str, source: str):
    """Lightning groups of one orbit/frame and source (None if the mapping has no file)."""
    name = li_file_for(orbit_frame, source)
    if name is None:
        return None
    path, opts = _lightning_path(name)
    # pandas applies the stored metadata (ec_time_diff -> timedelta), as geopandas did
    return pd.read_parquet(
        path,
        columns=_columns_for(name),
        filters=[("earthcare_id", "==", orbit_frame)],
        storage_options=opts,
    )


# ----------------------------
# EarthCARE products
# ----------------------------
def _parse_orbit_frame(orbit_frame: str):
    """'07136A' -> ('07136', 'A')  (string keeps leading zeros!)"""
    return orbit_frame[:-1], orbit_frame[-1]


class EarthCareReader:
    """One per worker process: keeps the catalogue client and a token that is refreshed in time."""

    def __init__(self):
        self._catalog = None
        self._fs = None
        self._token_expiry = 0.0

    @property
    def catalog(self):
        if self._catalog is None:       # opened lazily, with retries (the catalogue sometimes answers 502)
            self._catalog = self._retry(Client.open, CATALOG_URL)
        return self._catalog

    @property
    def fs(self):
        if self._fs is None or time.time() > self._token_expiry:
            self._refresh()
        return self._fs

    def _refresh(self):
        token, lifetime = get_earthcare_token_with_expiry()
        self._token_expiry = time.time() + max(60, lifetime - 300)
        self._fs = fsspec.filesystem(
            "https",
            headers={"Authorization": f"Bearer {token}"},
            skip_instance_cache=True,
        )

    def _retry(self, fn, *args, attempts=4):
        for i in range(attempts):
            try:
                return fn(*args)
            except FileNotFoundError:
                raise
            except Exception as e:
                if i == attempts - 1:
                    raise
                if "401" in str(e) or getattr(e, "status", None) == 401:
                    self._refresh()
                time.sleep(5 * 2 ** i)          # 5, 10, 20 s

    def search(self, orbit_frame: str) -> dict:
        """{short product name: href}. Same query as before; if several match, the last one wins."""
        orbit_num_str, frame = _parse_orbit_frame(orbit_frame)
        filter_str = (
            f"frame = '{frame}' and orbitNumber = {orbit_num_str} and ("
            f"(productType = '{PRODUCT_MAP['fmr']}'  and (productVersion = 'ba' or productVersion = 'bc')) or "
            f"(productType = '{PRODUCT_MAP['cd']}'   and (productVersion = 'ba' or productVersion = 'bc')) or "
            f"(productType = '{PRODUCT_MAP['msi']}'  and (productVersion = 'ba' or productVersion = 'bc')) or "
            f"(productType = '{PRODUCT_MAP['atl']}'  and (productVersion = 'ba' or productVersion = 'bc'))"
            f")"
        )
        def run():
            return list(self.catalog.search(collections=EC_COLLECTION, filter=filter_str,
                                            method="GET", max_items=10).items())
        short = {v: k for k, v in PRODUCT_MAP.items()}
        hrefs = {}
        for item in self._retry(run):
            key = short.get(item.properties.get("product:type", ""))
            asset = item.assets.get("enclosure_h5")
            if key in PRODUCT_VARS and asset is not None:
                hrefs[key] = asset.href
        return hrefs

    @staticmethod
    def _subset(ds: xr.Dataset, key: str) -> xr.Dataset:
        names = [v for v in PRODUCT_VARS[key] if v in ds.variables]
        sub = ds[names]
        if key == "msi":
            sub = sub.sel(band=MSI_BANDS)
        return sub.load()

    def _open_small(self, key: str, href: str) -> xr.Dataset:
        """Download the whole (small) file, decode in memory."""
        data = self.fs.cat_file(href)
        with xr.open_dataset(io.BytesIO(data), engine="h5netcdf", group="ScienceData",
                             **IO_PARAMS["h5py_params"]) as ds:
            return self._subset(ds, key)

    def _open_partial(self, key: str, href: str) -> xr.Dataset:
        """Read only the needed variables/chunks of a large remote file."""
        with self.fs.open(href, "rb", **IO_PARAMS["fsspec_params"]) as fh:
            with xr.open_dataset(fh, engine="h5netcdf", group="ScienceData",
                                 **IO_PARAMS["h5py_params"]) as ds:
                return self._subset(ds, key)

    def open(self, key: str, href: str) -> xr.Dataset:
        fn = self._open_small if key in SMALL_PRODUCTS else self._open_partial
        return self._retry(fn, key, href)

    def open_many(self, hrefs: dict, keys) -> dict:
        """Small products are downloaded in background threads while large ones are read."""
        keys = [k for k in keys if k in hrefs]
        out = {}
        with ThreadPoolExecutor(max_workers=len(SMALL_PRODUCTS)) as pool:
            futures = {k: pool.submit(self.open, k, hrefs[k]) for k in keys if k in SMALL_PRODUCTS}
            for k in keys:
                if k not in SMALL_PRODUCTS:
                    out[k] = self.open(k, hrefs[k])
            for k, f in futures.items():
                out[k] = f.result()
        return out

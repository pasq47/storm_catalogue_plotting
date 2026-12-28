from pathlib import Path

# ----------------------------
# EarthCODE bucket
# ----------------------------
BUCKET = "s3://EarthCODE/"
PREFIX = "OSCAssets/storm-data/"

ENDPOINT_URL = "https://s3.waw4-1.cloudferro.com"
REGION_NAME = "eu-west-2"

S3_STORAGE_OPTIONS = {
    "anon": True,
    "client_kwargs": {
        "endpoint_url": ENDPOINT_URL,
        "region_name": REGION_NAME,
    },
}

# ----------------------------
# Storm / lightning parquet files
# ----------------------------
# Where the parquet files are read from: an s3:// URL or a local folder.
DATA_DIR = f"{BUCKET}{PREFIX}"
#   local copy instead:
# DATA_DIR = str(Path(__file__).parent / "OSCAssets" / "storm-data")

# The source files are not sorted by earthcare_id, so a per-orbit filter would read the whole
# file every time. Before a run, the lightning files the storms need are copied once into
# CACHE_DIR, reduced to the columns the plots use and sorted by earthcare_id; per-orbit reads
# then only touch 1-2 row groups. A cache file is rebuilt when its source file changes.
CACHE_DIR = Path(__file__).parent / "cache"


def data_path(name: str) -> str:
    """Full path/URL of a parquet file inside DATA_DIR."""
    if DATA_DIR.startswith("s3://"):
        return DATA_DIR.rstrip("/") + "/" + name
    return str(Path(DATA_DIR) / name)


def data_storage_options():
    """fsspec storage_options for DATA_DIR (None for a local folder)."""
    return S3_STORAGE_OPTIONS if DATA_DIR.startswith("s3://") else None


STORM_FILE = "EC_lightning_clusters.parquet"
EARTHCARE_ID_MAPPING_FILE = "earthcare_id_mapping.parquet"

TRACK_FILE_MAP = {
    "GLM": "EC_track_lightning_GLM.parquet",
    "LI": "EC_track_lightning_LI.parquet",
}

# ----------------------------
# Output
# ----------------------------
OUTPUT_DIR = './output_test/'
Path(OUTPUT_DIR).mkdir(parents=True, exist_ok=True)

# ----------------------------
# Batch run
# ----------------------------
# FULL : plot every storm in STORM_FILE
# DELTA: plot only storms whose unique_id is not yet an item of the OSC collection
MODE = "FULL"
N_WORKERS = 4                 # parallel worker processes (each: download + plot)
MAX_TASKS_PER_CHILD = 50      # recycle workers now and then to keep memory flat

# Open Science Catalog collection used by DELTA mode
OSC_REPO = "ESA-EarthCODE/open-science-catalog-metadata"
OSC_BRANCH = "main"
OSC_COLLECTION = "earthcare-frame-lightning"

# ----------------------------
# MAAP / STAC catalogue config
# ----------------------------
CATALOG_URL = 'https://catalog.maap.eo.esa.int/catalogue/'
EC_COLLECTION = ['EarthCAREL2Validated_MAAP', 'EarthCAREL1Validated_MAAP']

# I/O tuning for remote reads
IO_PARAMS = {
    "fsspec_params": {
        "cache_type": "blockcache",
        "block_size": 2 * 1024 * 1024,   # small blocks: only the needed HDF5 chunks are read
    },
    "h5py_params": {
        "driver_kwds": {
            "rdcc_nbytes": 8 * 1024 * 1024,
        }
    }
}

# Product short → STAC productType
PRODUCT_MAP = {
    'fmr': 'CPR_FMR_2A',
    'cd':  'CPR_CD__2A',
    'msi': 'MSI_RGR_1C',
    'ctc': 'CPR_TC__2A',
    'actc': 'AC__TC__2B',
    'atl': 'ATL_NOM_1B',
    'aebd': 'ATL_EBD_2A',
}
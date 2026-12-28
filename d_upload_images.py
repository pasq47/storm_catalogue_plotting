"""
Upload the produced storm images (PNG) and their lightning-counts JSON to the EarthCODE bucket on CloudFerro.

Usage examples
--------------
    # upload the PNGs and *_lightning_counts.json files in OUTPUT_DIR to the default prefix
    python d_upload_images.py

    # explicit source folder / destination prefix, 16 parallel uploads
    python d_upload_images.py --src ./output/ --prefix OSCAssets/storm-data/plots/ --workers 16

    # see what would happen without uploading anything
    python d_upload_images.py --dry-run

Credentials
-----------
Write access needs S3 keys, read from environment variables (the .env file is
loaded into the environment by token_handling):
  S3_ACCESS_KEY_ID / S3_SECRET_ACCESS_KEY

Output
------
A manifest (upload_manifest.json, in the source folder) lists every uploaded
file with its bucket key and public https URL. e_catalog_item.py can read it
to build the STAC item.
"""

import argparse
import json
import os
import sys
from concurrent.futures import ThreadPoolExecutor, as_completed
from pathlib import Path

import s3fs

from config import BUCKET, ENDPOINT_URL, REGION_NAME, OUTPUT_DIR
import token_handling  # noqa: F401  (loads .env into the environment)

BUCKET_NAME = BUCKET.replace("s3://", "").strip("/")          # "EarthCODE"
DEFAULT_PREFIX = "OSCAssets/storm-data/plots/"
MANIFEST_NAME = "upload_manifest.json"
# storm images + the lightning-counts (plot2) labels/coordinates written next to them
DEFAULT_PATTERNS = ["*.png", "*_lightning_counts.json"]

CONTENT_TYPES = {
    ".png": "image/png",
    ".jpg": "image/jpeg",
    ".jpeg": "image/jpeg",
    ".webp": "image/webp",
    ".gif": "image/gif",
    ".svg": "image/svg+xml",
    ".json": "application/json",
}


# ----------------------------
# Helpers
# ----------------------------
def get_s3_keys():
    key = os.getenv("S3_ACCESS_KEY_ID")
    secret = os.getenv("S3_SECRET_ACCESS_KEY")
    if not (key and secret):
        sys.exit(
            f"Missing S3 write credentials: add S3_ACCESS_KEY_ID and S3_SECRET_ACCESS_KEY "
            f"to {token_handling.ENV_FILE}"
        )
    return key, secret


def make_fs():
    key, secret = get_s3_keys()
    return s3fs.S3FileSystem(
        key=key,
        secret=secret,
        client_kwargs={"endpoint_url": ENDPOINT_URL, "region_name": REGION_NAME},
    )


def public_url(key: str) -> str:
    return f"{ENDPOINT_URL}/{BUCKET_NAME}/{key}"


def list_existing(fs, prefix: str) -> dict:
    """{key: size} for objects already under prefix (one listing call, not one per file)."""
    root = f"{BUCKET_NAME}/{prefix}"
    try:
        found = fs.find(root, detail=True)
    except FileNotFoundError:
        return {}
    return {
        path[len(BUCKET_NAME) + 1:]: info.get("size")
        for path, info in found.items()
    }


def collect_files(src: Path, patterns):
    if isinstance(patterns, str):
        patterns = [patterns]
    found = {p for pat in patterns for p in src.glob(pat)}
    return sorted(p for p in found if p.is_file() and p.name != MANIFEST_NAME)


def load_manifest(path: Path) -> dict:
    if path.exists():
        with open(path, "r", encoding="utf-8") as f:
            return {e["file"]: e for e in json.load(f)}
    return {}


def save_manifest(path: Path, entries: dict):
    with open(path, "w", encoding="utf-8") as f:
        json.dump(sorted(entries.values(), key=lambda e: e["file"]), f, indent=2)


# ----------------------------
# Upload
# ----------------------------
def upload_one(fs, local: Path, key: str, acl: str | None):
    extra = {"ContentType": CONTENT_TYPES.get(local.suffix.lower(), "application/octet-stream")}
    if acl:
        extra["ACL"] = acl
    fs.put_file(str(local), f"{BUCKET_NAME}/{key}", **extra)
    return local, key


def upload_images(src=OUTPUT_DIR, prefix=DEFAULT_PREFIX, pattern=DEFAULT_PATTERNS, workers=8,
                  overwrite=False, acl=None, dry_run=False):
    src = Path(src)
    prefix = prefix.strip("/") + "/"
    files = collect_files(src, pattern)
    if not files:
        print(f"No files matching {pattern} in {src.resolve()}")
        return []

    fs = make_fs()
    existing = {} if overwrite else list_existing(fs, prefix)

    todo, skipped = [], 0
    for p in files:
        key = prefix + p.name
        if not overwrite and existing.get(key) == p.stat().st_size:
            skipped += 1
            continue
        todo.append((p, key))

    print(f"{len(files)} files found, {skipped} already in bucket, {len(todo)} to upload "
          f"-> s3://{BUCKET_NAME}/{prefix}")

    manifest_path = src / MANIFEST_NAME
    manifest = load_manifest(manifest_path)
    # files that were already present also go in the manifest
    for p in files:
        key = prefix + p.name
        if key in existing and p.name not in manifest:
            manifest[p.name] = {"file": p.name, "key": key, "url": public_url(key),
                                "size": p.stat().st_size}

    if dry_run:
        for p, key in todo[:20]:
            print(f"  [dry-run] {p.name} -> {public_url(key)}")
        if len(todo) > 20:
            print(f"  ... and {len(todo) - 20} more")
        return todo

    failed = []
    with ThreadPoolExecutor(max_workers=workers) as pool:
        futures = {pool.submit(upload_one, fs, p, key, acl): (p, key) for p, key in todo}
        for i, fut in enumerate(as_completed(futures), 1):
            p, key = futures[fut]
            try:
                fut.result()
                manifest[p.name] = {"file": p.name, "key": key, "url": public_url(key),
                                    "size": p.stat().st_size}
                print(f"[{i}/{len(todo)}] {p.name}")
            except Exception as e:  # keep going, report at the end
                failed.append((p, e))
                print(f"[{i}/{len(todo)}] FAILED {p.name}: {e}")
            if i % 100 == 0:
                save_manifest(manifest_path, manifest)   # checkpoint on long runs

    save_manifest(manifest_path, manifest)
    print(f"Done: {len(todo) - len(failed)} uploaded, {len(failed)} failed. "
          f"Manifest: {manifest_path}")
    if failed:
        sys.exit(1)
    return todo


def main():
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("--src", default=OUTPUT_DIR, help="folder with the images (default: config.OUTPUT_DIR)")
    ap.add_argument("--prefix", default=DEFAULT_PREFIX, help=f"key prefix inside the bucket (default: {DEFAULT_PREFIX})")
    ap.add_argument("--pattern", nargs="+", default=DEFAULT_PATTERNS,
                    help=f"glob(s) of files to upload (default: {' '.join(DEFAULT_PATTERNS)})")
    ap.add_argument("--workers", type=int, default=8, help="parallel uploads (default: 8)")
    ap.add_argument("--overwrite", action="store_true", help="re-upload files that already exist")
    ap.add_argument("--acl", default=None, help="optional object ACL, e.g. public-read")
    ap.add_argument("--dry-run", action="store_true", help="only print what would be uploaded")
    a = ap.parse_args()
    upload_images(a.src, a.prefix, a.pattern, a.workers, a.overwrite, a.acl, a.dry_run)


if __name__ == "__main__":
    main()

"""
Add a STAC item to a collection of the Open Science Catalog metadata repo
(https://github.com/ESA-EarthCODE/open-science-catalog-metadata/tree/main/products).

Steps (each is a sub-command, or run them all with `run`):
  branch    4a) clone the repo if needed, update the base branch, create a new branch
  add-item  4b) write products/<collection>/<item-id>.json pointing to the uploaded file(s)
            4c) ...and add the {"rel": "item"} link to collection.json (skip with --no-link)
  link      4c) only add the item link to collection.json (item file must exist)
  commit        git add + commit the two files, optionally push (--push)
  run           branch + add-item + commit in one go

Examples
--------
    # all in one, using the manifest written by d_upload_images.py
    python e_catalog_item.py run --item-id storm-plots --title "Storm overview plots" \\
        --manifest ./output/upload_manifest.json --push

    # step by step, single file
    python e_catalog_item.py branch   --branch add-storm-plots
    python e_catalog_item.py add-item --item-id storm-plots \\
        --href https://s3.waw4-1.cloudferro.com/EarthCODE/OSCAssets/storm-data/plots/00998A_GLM_1.png
    python e_catalog_item.py commit   --item-id storm-plots --push

Notes
-----
* You normally cannot push to ESA-EarthCODE directly: fork the repo on GitHub and
  pass your fork with --clone-url (the upstream is added as remote "upstream" so
  the branch starts from the latest upstream main). Then open the PR on GitHub.
* collection.json is edited as text (the new link is inserted into "links"), so the
  diff contains only the new link and the "updated" timestamp, not a reformatted file.
* bbox / datetime default to the collection extent when not given.
"""

import argparse
import json
import re
import subprocess
import sys
from datetime import datetime, timezone
from pathlib import Path

UPSTREAM_URL = "https://github.com/ESA-EarthCODE/open-science-catalog-metadata.git"
DEFAULT_REPO_DIR = Path(__file__).resolve().parent.parent / "open-science-catalog-metadata"
DEFAULT_COLLECTION = "earthcare-frame-lightning"
STAC_VERSION = "1.1.0"

MEDIA_TYPES = {
    ".png": "image/png",
    ".jpg": "image/jpeg",
    ".jpeg": "image/jpeg",
    ".webp": "image/webp",
    ".gif": "image/gif",
    ".svg": "image/svg+xml",
    ".json": "application/json",
    ".parquet": "application/vnd.apache.parquet",
    ".nc": "application/netcdf",
    ".zarr": "application/vnd+zarr",
    ".tif": "image/tiff; application=geotiff",
    ".tiff": "image/tiff; application=geotiff",
}


# ----------------------------
# git helpers
# ----------------------------
def git(repo: Path, *args, check=True, capture=False):
    print("$ git", *args)
    res = subprocess.run(["git", "-C", str(repo), *args], text=True,
                         capture_output=capture)
    if check and res.returncode != 0:
        sys.exit(f"git {' '.join(args)} failed" + (f":\n{res.stderr}" if capture else ""))
    return res.stdout.strip() if capture else res.returncode


def remotes(repo: Path):
    return git(repo, "remote", capture=True).split()


def ensure_clone(repo: Path, clone_url: str):
    if (repo / ".git").exists():
        return
    print(f"Cloning {clone_url} -> {repo}")
    repo.parent.mkdir(parents=True, exist_ok=True)
    # blob-less clone: full history/tree, file contents fetched on demand -> much faster
    if subprocess.run(["git", "clone", "--filter=blob:none", clone_url, str(repo)]).returncode:
        sys.exit("git clone failed")


def create_branch(repo: Path, branch: str, base: str = "main", clone_url: str = UPSTREAM_URL):
    """4a) clone if needed, fetch latest base from upstream, create & switch to branch."""
    ensure_clone(repo, clone_url)

    if git(repo, "status", "--porcelain", capture=True):
        sys.exit(f"{repo} has uncommitted changes; commit or stash them first.")

    # if origin is a fork, add the ESA repo as "upstream" and branch from its latest main
    def norm(u):
        return u.strip().rstrip("/").removesuffix(".git").lower()
    origin_url = git(repo, "remote", "get-url", "origin", check=False, capture=True)
    if "upstream" not in remotes(repo) and norm(origin_url) != norm(UPSTREAM_URL):
        git(repo, "remote", "add", "upstream", UPSTREAM_URL)
    base_remote = "upstream" if "upstream" in remotes(repo) else "origin"
    git(repo, "fetch", base_remote, base)

    exists = git(repo, "rev-parse", "--verify", "--quiet", f"refs/heads/{branch}",
                 check=False, capture=True)
    if exists:
        print(f"Branch '{branch}' already exists, switching to it.")
        git(repo, "switch", branch)
    else:
        git(repo, "switch", "-c", branch, f"{base_remote}/{base}")
    return branch


def commit(repo: Path, collection: str, item_id: str, message: str | None = None,
           push: bool = False):
    folder = Path("products") / collection
    git(repo, "add", str(folder / f"{item_id}.json"), str(folder / "collection.json"))
    if not git(repo, "diff", "--cached", "--name-only", capture=True):
        print("Nothing to commit.")
    else:
        git(repo, "commit", "-m", message or f"Add item {item_id} to {collection}")
    if push:
        branch = git(repo, "rev-parse", "--abbrev-ref", "HEAD", capture=True)
        git(repo, "push", "-u", "origin", branch)
        print(f"Pushed '{branch}'. Open the pull request on GitHub against "
              f"ESA-EarthCODE/open-science-catalog-metadata:main.")


# ----------------------------
# STAC helpers
# ----------------------------
def now_iso():
    return datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")


def to_iso(s: str) -> str:
    """Accept '2025-03-01', '2025-03-01T12:00', '...Z' etc. -> RFC3339 UTC."""
    dt = datetime.fromisoformat(s.replace("Z", "+00:00"))
    if dt.tzinfo is None:
        dt = dt.replace(tzinfo=timezone.utc)
    return dt.astimezone(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")


def media_type(href: str) -> str:
    suffix = Path(href.rstrip("/").split("?")[0]).suffix.lower()
    return MEDIA_TYPES.get(suffix, "application/octet-stream")


def asset_key(href: str, used: set) -> str:
    stem = Path(href.rstrip("/").split("?")[0]).stem or "data"
    key = re.sub(r"[^A-Za-z0-9_.-]", "_", stem)
    base, n = key, 1
    while key in used:
        n += 1
        key = f"{base}_{n}"
    used.add(key)
    return key


def hrefs_from_manifest(path: Path):
    with open(path, "r", encoding="utf-8") as f:
        return [e["url"] for e in json.load(f)]


def build_item(collection_doc: dict, item_id: str, hrefs: list, title: str | None = None,
               description: str = "", bbox=None, start=None, end=None, dt=None,
               roles=("data",)) -> dict:
    """4b) STAC item in the same shape as the other items in the OSC repo."""
    collection_id = collection_doc["id"]
    collection_title = collection_doc.get("title", collection_id)

    if bbox is None:
        bbox = collection_doc["extent"]["spatial"]["bbox"][0]
    minx, miny, maxx, maxy = map(float, bbox)
    geometry = {
        "type": "Polygon",
        "coordinates": [[[maxx, miny], [maxx, maxy], [minx, maxy], [minx, miny], [maxx, miny]]],
    }

    props = {"license": collection_doc.get("license", "CC-BY-4.0"),
             "description": description,
             "created": now_iso()}
    if title:
        props["title"] = title
    if dt and not (start or end):
        props["datetime"] = to_iso(dt)
    else:
        interval = collection_doc["extent"]["temporal"]["interval"][0]
        start = to_iso(start) if start else interval[0]
        end = to_iso(end) if end else interval[1]
        props["start_datetime"] = start
        props["end_datetime"] = end
        props["datetime"] = to_iso(dt) if dt else start

    used, assets = set(), {}
    for href in hrefs:
        key = asset_key(href, used)
        assets[key] = {
            "href": href,
            "type": media_type(href),
            "title": Path(href.rstrip("/")).name,
            "roles": list(roles),
        }

    link = {"type": "application/json", "title": collection_title}
    return {
        "type": "Feature",
        "stac_version": STAC_VERSION,
        "stac_extensions": [],
        "id": item_id,
        "geometry": geometry,
        "bbox": [minx, miny, maxx, maxy],
        "properties": props,
        "links": [
            {"rel": "collection", "href": "./collection.json", **link},
            {"rel": "parent", "href": "./collection.json", **link},
        ],
        "assets": assets,
        "collection": collection_id,
        **({"title": title} if title else {}),
    }


def _find_links_array(text: str):
    """Return (open_idx, close_idx) of the top-level "links": [ ... ] array in raw JSON text."""
    m = re.search(r'"links"\s*:\s*\[', text)
    if not m:
        raise ValueError('collection.json has no "links" array')
    open_idx = m.end() - 1
    depth, in_str, esc = 0, False, False
    for i in range(open_idx, len(text)):
        c = text[i]
        if in_str:
            if esc:
                esc = False
            elif c == "\\":
                esc = True
            elif c == '"':
                in_str = False
        elif c == '"':
            in_str = True
        elif c in "[{":
            depth += 1
        elif c in "]}":
            depth -= 1
            if depth == 0:
                return open_idx, i
    raise ValueError("unbalanced brackets in collection.json")


def add_item_link(collection_path: Path, item_id: str, title: str | None = None):
    """4c) insert {"rel": "item", "href": "./<id>.json"} into collection.json, keeping formatting."""
    with open(collection_path, "r", encoding="utf-8", newline="") as f:
        raw = f.read()
    nl = "\r\n" if "\r\n" in raw else "\n"      # keep CRLF working copies (Windows autocrlf) intact
    text = raw.replace("\r\n", "\n")
    doc = json.loads(text)
    href = f"./{item_id}.json"
    if any(l.get("rel") == "item" and l.get("href") == href for l in doc.get("links", [])):
        print(f"collection.json already links {href}")
        return False

    link = {"rel": "item", "href": href, "type": "application/json", "title": title or item_id}
    open_idx, close_idx = _find_links_array(text)

    # copy the indentation used by the existing link objects
    m = re.search(r"\n([ \t]*)\{", text[open_idx:close_idx])
    indent = m.group(1) if m else "    "
    step = "  " if len(indent) <= 4 else "    "
    body = json.dumps(link, indent=len(step), ensure_ascii=False)
    body = "\n".join(indent + line for line in body.splitlines())

    before = text[:close_idx].rstrip()
    has_items = not before.endswith("[")
    closing_indent = text[text.rfind("\n", 0, close_idx) + 1:close_idx]
    if not closing_indent.strip() == "":
        closing_indent = indent[:-len(step)] if len(indent) >= len(step) else ""
    new_text = (before + ("," if has_items else "") + "\n" + body + "\n"
                + closing_indent + text[close_idx:])

    # bump "updated" if the collection has one
    new_text = re.sub(r'("updated"\s*:\s*")[^"]*(")', lambda mm: mm.group(1) + now_iso() + mm.group(2),
                      new_text, count=1)

    json.loads(new_text)  # must still be valid JSON
    with open(collection_path, "w", encoding="utf-8", newline="") as f:
        f.write(new_text.replace("\n", nl))
    print(f"Linked {href} in {collection_path}")
    return True


def add_item(repo: Path, collection: str, item_id: str, hrefs: list, link: bool = True,
             overwrite: bool = False, **item_kwargs):
    folder = repo / "products" / collection
    collection_path = folder / "collection.json"
    if not collection_path.exists():
        sys.exit(f"Collection not found: {collection_path}")
    if not hrefs:
        sys.exit("No asset href given (use --href or --manifest).")

    item_path = folder / f"{item_id}.json"
    if item_path.exists() and not overwrite:
        sys.exit(f"{item_path} already exists (use --overwrite to replace it).")

    collection_doc = json.loads(collection_path.read_text(encoding="utf-8"))
    item = build_item(collection_doc, item_id, hrefs, **item_kwargs)
    item_path.write_text(json.dumps(item, indent=2, ensure_ascii=False) + "\n", encoding="utf-8")
    print(f"Wrote {item_path} ({len(item['assets'])} asset(s))")

    if link:
        add_item_link(collection_path, item_id, item_kwargs.get("title"))
    return item_path


# ----------------------------
# CLI
# ----------------------------
def main():
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    common = argparse.ArgumentParser(add_help=False)
    common.add_argument("--repo-dir", type=Path, default=DEFAULT_REPO_DIR,
                        help=f"local clone of the metadata repo (default: {DEFAULT_REPO_DIR})")
    common.add_argument("--collection", default=DEFAULT_COLLECTION,
                        help=f"folder name under products/ (default: {DEFAULT_COLLECTION})")

    branch_args = argparse.ArgumentParser(add_help=False)
    branch_args.add_argument("--branch", help="branch name (default: add-<item-id>)")
    branch_args.add_argument("--base", default="main", help="base branch (default: main)")
    branch_args.add_argument("--clone-url", default=UPSTREAM_URL,
                             help="repo to clone if --repo-dir is missing; use your fork's URL")

    item_args = argparse.ArgumentParser(add_help=False)
    item_args.add_argument("--item-id", required=True, help="item id; also the file name <id>.json")
    item_args.add_argument("--href", action="append", default=[], help="asset URL (repeatable)")
    item_args.add_argument("--manifest", type=Path, help="upload_manifest.json from d_upload_images.py")
    item_args.add_argument("--title")
    item_args.add_argument("--description", default="")
    item_args.add_argument("--bbox", nargs=4, type=float, metavar=("MINX", "MINY", "MAXX", "MAXY"))
    item_args.add_argument("--start", help="start_datetime, e.g. 2025-03-01")
    item_args.add_argument("--end", help="end_datetime")
    item_args.add_argument("--datetime", dest="dt", help="single datetime")
    item_args.add_argument("--role", action="append", help="asset role (repeatable, default: data)")
    item_args.add_argument("--no-link", action="store_true", help="do not touch collection.json")
    item_args.add_argument("--overwrite", action="store_true", help="replace an existing item file")

    commit_args = argparse.ArgumentParser(add_help=False)
    commit_args.add_argument("--message", "-m", help="commit message")
    commit_args.add_argument("--push", action="store_true", help="push the branch to origin")

    sub = ap.add_subparsers(dest="cmd", required=True)
    p_branch = sub.add_parser("branch", parents=[common, branch_args], help="4a) create a branch")
    p_branch.add_argument("--item-id", help="used for the default branch name")
    sub.add_parser("add-item", parents=[common, item_args], help="4b+4c) write item, link it")
    p_link = sub.add_parser("link", parents=[common], help="4c) link an existing item file")
    p_link.add_argument("--item-id", required=True)
    p_link.add_argument("--title")
    p_commit = sub.add_parser("commit", parents=[common, commit_args], help="commit (and push)")
    p_commit.add_argument("--item-id", required=True)
    sub.add_parser("run", parents=[common, branch_args, item_args, commit_args],
                   help="branch + add-item + commit")

    a = ap.parse_args()
    repo = a.repo_dir.resolve()

    def do_branch():
        name = a.branch or (f"add-{a.item_id}" if getattr(a, "item_id", None) else None)
        if not name:
            sys.exit("Give --branch or --item-id.")
        create_branch(repo, name, a.base, a.clone_url)

    def do_add_item():
        hrefs = list(a.href)
        if a.manifest:
            hrefs += hrefs_from_manifest(a.manifest)
        add_item(repo, a.collection, a.item_id, hrefs, link=not a.no_link, overwrite=a.overwrite,
                 title=a.title, description=a.description, bbox=a.bbox, start=a.start,
                 end=a.end, dt=a.dt, roles=tuple(a.role or ["data"]))

    if a.cmd == "branch":
        do_branch()
    elif a.cmd == "add-item":
        do_add_item()
    elif a.cmd == "link":
        add_item_link(repo / "products" / a.collection / "collection.json", a.item_id, a.title)
    elif a.cmd == "commit":
        commit(repo, a.collection, a.item_id, a.message, a.push)
    elif a.cmd == "run":
        do_branch()
        do_add_item()
        commit(repo, a.collection, a.item_id, a.message, a.push)


if __name__ == "__main__":
    main()

# Storm catalogue plotting

## Credentials

Keys and tokens live in a `.env` file next to the scripts (git-ignored). It is loaded into
environment variables with `python-dotenv` (`load_dotenv`) when `token_handling.py` is imported.
Variables already set in your environment take precedence over the file.

### Creating `.env`
1. Copy `.env.example` to `.env`.
2. Replace `your_earthcare_longlasting_token_here` with your token. You can generate a long-lasting token here: https://portal.maap.eo.esa.int/ini/services/auth/token/90dToken.php
3. Only for uploading images to the EarthCODE bucket (`d_upload_images.py`): fill in your CloudFerro S3 write keys
   `S3_ACCESS_KEY_ID` and `S3_SECRET_ACCESS_KEY`.

## Scripts

| Script | What it does |
|---|---|
| `c_batch_plot_runner.py` | Entry point: plots every storm into `OUTPUT_DIR` |
| `d_upload_images.py` | Uploads the images and their `*_lightning_counts.json` files to `s3://EarthCODE/OSCAssets/storm-data/plots/` (skips files already there) and writes `upload_manifest.json` with the public URLs |
| `e_catalog_item.py` | Open Science Catalog repo: create a branch, add an item pointing to the uploaded files, link it in `collection.json`, commit/push. Run `python e_catalog_item.py -h` |

## Running the batch plots

```
python c_batch_plot_runner.py                      # MODE / N_WORKERS from config.py
python c_batch_plot_runner.py --mode DELTA --workers 6
python c_batch_plot_runner.py --ids 00998A_LI_1    # only some storms
```

- **FULL** plots every storm. **DELTA** plots only storms whose `unique_id` is not yet an item
  (`rel: item` link) of the OSC collection on GitHub (`OSC_REPO` / `OSC_BRANCH` / `OSC_COLLECTION` in `config.py`).
- Each worker process handles one EarthCARE frame at a time: it downloads, then plots.
- The lightning parquet files come from `DATA_DIR` in `config.py` (default `s3://EarthCODE/OSCAssets/storm-data/`;
  a local folder works too). They are not sorted by `earthcare_id`, so at the start of a run the files the selected
  storms need are copied once into `./cache` (git-ignored): only the columns the plots use, sorted by `earthcare_id`.
  Per-orbit reads then take milliseconds. The cache is deleted at the end of the run (also on errors or Ctrl+C);
  add `--keep-cache` to keep it for the next run (a file is cached again if it changes in `DATA_DIR`).
  The first full run builds roughly 38 files (a few minutes each over a slow connection).
- A `run_report.csv` with the status of every storm is written to the output folder.

# Technical reference

Back to [README.md](README.md).

## Build and test

```bash
cargo build --release      # binary: target/release/geosparql-etl
cargo test                 # 15 unit tests, no database or network needed
```

- Rust edition 2024. Dependencies are pinned to exact versions in `Cargo.toml`; `Cargo.lock` is committed.
- The tests cover polygon parsing, class selection, the Turtle writer, TIFF size reading, hashing, and the Drupal lookup (against a local stub server). They do not touch MongoDB or real slide images.

## Configuration

The program loads `.env` from the current directory at start-up. Order of precedence: command-line flag, then real environment variable, then `.env`.

| Variable | Used by | Required | Default if unset |
|---|---|---|---|
| `TCGA_IMAGE_DIR` | `seg`, `json`, `merge`, `rehash` | Yes (or `--images` / positional) | none |
| `CVPR_DATA_DIR` | `seg` | Yes (or `--input`) | none |
| `GEOJSON_INPUT_DIR` | `json` | Yes (or `--input`) | none |
| `GEOJSON_OUTPUT_DIR` | `json` | Yes (or `--output`) | none |
| `MONGO_URI` | `mongo` | No | `mongodb://localhost:27017/` |
| `MONGO_DB_NAME` | `mongo`, `build_indexes.sh` | No | `mydb` |
| `DRUPAL_BASE` | `mongo` | Yes | none |
| `DRUPAL_USER`, `DRUPAL_PASS` | `mongo` | Yes | none |
| `CREATOR_ORCID` | all writers (`dc:creator`) | No | placeholder ORCID |
| `PUBLISHER_RORS` | `seg`, `merge` (`dc:publisher`, comma-separated) | No | placeholder ROR |
| `DATASET_DOI` | `seg`, `merge` (`dc:references`) | No | placeholder DOI |

**Set the three metadata variables before a production run.** If they are unset the output contains placeholder identifiers and nothing warns you.

The helper scripts read three more variables:

| Variable | Script | Default |
|---|---|---|
| `MONGO_INDEX_HOST` | `mongo-etl/build_indexes.sh` | `localhost:27017` |
| `MONGO_TTL_DIR` | `mongo-etl/remove_loinc_xargs.sh` | none (required) |
| `RCLONE_REMOTE` | `segmentation-etl/helpers/download_polygons.sh` | none (required) |

## Commands in detail

### How the image is found and hashed

`seg`, `json`, `merge` and `rehash` index every file under the image directory by file name (recursive). If two folders hold the same file name, the first one in sorted order wins.

For each slide the program reads the whole image file to compute its SHA-256, and reads width and height from the first TIFF/BigTIFF directory (SVS is TIFF).

When the image is not found or cannot be read:

- the hash is a placeholder (SHA-256 of the image *name*),
- the `so:ImageObject` is tagged `hal:missing true`,
- the size falls back to an estimate (tile bounding box for `seg`/`merge`, polygon extent for `json`).

### `seg`

Expected input layout:

```
<input>/
  coad_polygon/                  cancer type
    TCGA-*.svs.tar.gz/           slide archive folder (already extracted)
      coad_polygon/
        TCGA-*.svs/              one whole-slide image
          X_Y_WIDTH_HEIGHT_...-features.csv
```

`--input` may be one `*_polygon` directory or a directory holding several.

- Requires a `Polygon` column (`[x1:y1:x2:y2:...]`). `AreaInPixels` and `PhysicalSize` are used when present.
- Rows with a non-numeric coordinate or fewer than 3 points are skipped.
- Every feature is classified as SNOMED `68841002` (nuclear material) with probability fixed at `1.0`: the source has no per-polygon score.
- Output name: `<cancer>_<slide folder name>.ttl.gz`.

### `json`

- Reads every `*.geojson` directly inside the input directory (not recursive).
- The image name is the GeoJSON file stem plus `.svs`.
- Uses only the outer ring of each polygon.
- Classification is the highest `prob_*` measurement. All known class probabilities are written as measurements.

| Class | SNOMED |
|---|---|
| 400p-Acinar tissue | 73681006 |
| 400p-Dysplastic epithelium | 61313004 |
| 400p-Fibrosis | 112674009 |
| 400p-Lymph Aggregates | 267190001 |
| 400p-Necrosis | 6574001 |
| 400p-Nerves | 88545005 |
| 400p-Normal ductal epithelium | 27834005 |
| 400p-Reactive | 11214006 |
| 400p-Stroma | 128752000 |
| 400p-Tumor | 108369006 |

### `mongo`

- Reads every document in the `analysis` collection, then queries `mark` for each (execution id + image id).
- One output file per analysis: `<output>/<execution_id>/<image_id>.ttl.gz`. IDs are sanitised before becoming file names.
- Mark polygons are stored as 0..1 fractions and scaled by `algorithm_params.image_width` / `image_height`. **An analysis without both values fails** rather than guess.
- The image file is located through Drupal: `GET <DRUPAL_BASE>/<slide>?_format=json` with HTTP Basic auth, field `field_iip_path`. That path must be readable **on the machine running the ETL**. Each slide is looked up and hashed once per run. HTTP timeout is 30 seconds.
- If the lookup or hash fails, the file is still written with `hal:missing true` and a warning is printed.
- A mark is classified as nuclear material when `nucleustype` has three or more dot-separated parts (for example `tumor.ep.1`). A human annotation with a `http://snomed.info/id/` code is written as `hal:hasAnnotation`.

Run `mongo-etl/build_indexes.sh` first on a large database; the mark query relies on those indexes.

### `merge` (repair)

Merges old per-tile `.ttl` / `.ttl.gz` files into one file per slide. `--input` is one image folder of tile files, or a folder of such folders. Current `seg` output is already one file per slide and never needs this.

The image name comes from `dc:identifier` in the first tile; the cancer type from the tile file name prefix (`blca_100001_...` gives `blca`).

### `rehash` (repair)

```bash
geosparql-etl rehash [--dry-run] [--backup] <TTL_DIR> [IMAGE_DIR]
```

Walks `TTL_DIR` recursively. For each file it finds the image named by `dc:identifier` and replaces every `<urn:sha256:...>` with the real hash. If the image is found, any `hal:missing true` tag is removed; if not, the tag is added.

Summary lines: `updated`, `unchanged`, `missing`, `skipped`.

- `--backup` keeps the first `<file>.bak` only; later runs do not overwrite it.
- Writes are atomic (temp file, then rename).
- The global `--no-compress` flag is accepted but has no effect here: each file keeps its existing format.

## Output format

Every writer produces the same shape:

- one `so:ImageObject` at `<urn:sha256:HASH>` with `dc:identifier`, `exif:width`, `exif:height`;
- one `geo:FeatureCollection` with `dc:creator`, `dc:date`, `dc:description`, `dc:title`, `prov:wasGeneratedBy`;
- one `rdfs:member` per feature, each a `geo:Feature` with a WKT polygon (`geo:asWKT`), `hal:classification` and `hal:measurement`.

Prefixes used: `dc`, `exif`, `geo`, `hal` (`https://halcyon.is/ns/`), `prov`, `rdfs`, `sno` (`http://snomed.info/id/`), `so`, `xsd`.

Files are streamed to `<name>.tmp` and renamed when complete, so a crash never leaves a half-written file that a later run would treat as finished. A slide with zero features leaves no file.

## Exit codes

| Code | Meaning |
|---|---|
| 0 | Every job succeeded (missing images do not count as failures) |
| 1 | At least one job failed, a fatal error occurred, or `rehash` skipped a file |
| 2 | Invalid command-line arguments |

## Helper scripts

These are shell scripts for a GNU/Linux host. They source `.env` from the repository root.

| Script | Purpose | Needs | Caution |
|---|---|---|---|
| `mongo-etl/build_indexes.sh` | Creates indexes on `mark` and `analysis` | legacy `mongo` shell | Writes a log file in the current directory |
| `mongo-etl/remove_loinc_xargs.sh` | Removes the `loinc` prefix line from `.ttl.gz` files | `zcat`, `xargs` | **Rewrites files in place**, 20 parallel jobs (hard-coded) |
| `segmentation-etl/helpers/download_polygons.sh` | Downloads `*_polygon` folders via rclone into `./cvpr-data` | `rclone`, GNU `parallel` | 32 parallel copies |
| `segmentation-etl/helpers/extract_all.sh` | Extracts every `.tar.gz` under the current directory | GNU `tar`, GNU `parallel` | **Deletes each archive** after a successful extraction |

## Known limitations

- `mongo` holds every `analysis` document in memory at once.
- `rehash` and `merge` read each TTL file fully into memory.
- Image lookup is by file name only; duplicate names in different folders resolve to the first one found.
- No RDF validation is performed on the output.
- Features with invalid geometry are skipped without a per-feature message.

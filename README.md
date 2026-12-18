# GeoSPARQL ETL 🗺️ 

Converts digital pathology results (nuclear segmentation CSVs, wsinfer GeoJSON, MongoDB marks) into [GeoSPARQL](https://www.ogc.org/standards/geosparql) Turtle files, one per whole-slide image, ready to load into Halcyon.

Each output file is tied to its slide by the SHA-256 of the actual image file, computed during the run.

## Quick start

**Prerequisites:** a recent Rust toolchain (`cargo`), and read access to the `.svs` image files.

```bash
cargo build --release
cp .env.example .env        # then edit .env with your paths and credentials
./target/release/geosparql-etl --help
```

Safe first commands (they change nothing):

```bash
./target/release/geosparql-etl hash LICENSE                       # print a file's SHA-256
./target/release/geosparql-etl rehash --dry-run <ttl_dir> <image_dir>   # report only
```

## Commands

Paths come from `.env` or from flags. Run `geosparql-etl <command> --help` for all options.

| Command | Input | Output (default) |
|---|---|---|
| `seg` | Nuclear segmentation CSV patches (`CVPR_DATA_DIR`) | `nuclear_geosparql_slides/<cancer>_<image>.ttl.gz` |
| `json` | wsinfer GeoJSON (`GEOJSON_INPUT_DIR`) | `GEOJSON_OUTPUT_DIR/<image>.ttl.gz` |
| `mongo` | MongoDB `analysis` and `mark` collections | `ttl_output/<execution_id>/<image_id>.ttl.gz` |
| `merge` | Repair: old per-tile TTL files | `<output>/<cancer>_<image>.ttl.gz` |
| `rehash` | Repair: existing TTL files | Same files, edited in place |
| `hash` | Any file | SHA-256 printed to the terminal |

```bash
./target/release/geosparql-etl seg
./target/release/geosparql-etl json
./target/release/geosparql-etl mongo
```

Useful global flags: `--workers N` (default: all cores), `--no-compress` (write `.ttl` instead of `.ttl.gz`).

## What success looks like

One line per slide, then a summary:

```
done    TCGA-XX-0000.svs (48213 features)
exists  TCGA-XX-0001.svs
written: 1, already there: 1, empty: 0, failed: 0
```

- `done`: file written. `exists`: skipped, output already there. `empty`: nothing to write, no file kept.
- `FAILED` lines go to stderr with the reason.
- Exit code is `0` only when `failed` is 0.

Re-running is safe: finished files are skipped, so an interrupted run picks up where it stopped. **Delete an output file to regenerate it.**

## Watch out

- **Missing images do not stop the run.** The file is still written, with a placeholder hash and `hal:missing true`. Look for `warning: image not found` in the log, then fix later with `rehash`.
- **`rehash` overwrites files in place.** Run with `--dry-run` first; add `--backup` to keep `<file>.bak`.
- **Hashing reads every image in full.** Expect long runs on large slide collections.
- **`.env` holds credentials** (Drupal user and password). Never commit it.
- **`--insecure-tls`** (mongo) turns off certificate checking for the Drupal server. Use only on a trusted network.
- **`json` drops features silently** when the top class is not one of the 10 known tissue classes.

## More detail

[TECHNICAL.md](TECHNICAL.md): configuration reference, input layouts, output format, helper scripts, limitations, and testing.

## License

MIT. See [LICENSE](LICENSE).

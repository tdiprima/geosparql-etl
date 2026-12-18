//! Nuclear segmentation CSV patches -> one TTL per whole-slide image.
//!
//! Input layout:
//!     coad_polygon/                 cancer type
//!         TCGA-*.svs.tar.gz/        slide archive folder
//!             coad_polygon/
//!                 TCGA-*.svs/       one whole-slide image
//!                     X_Y_WIDTH_HEIGHT_...-features.csv

use crate::image::{self, Index};
use crate::ttl::{self, Writer};
use crate::{Status, run_all};
use anyhow::{Context, Result, bail};
use std::fs;
use std::path::{Path, PathBuf};

/// Sorted sub-directories of `dir` whose name ends with `suffix`.
fn subdirs(dir: &Path, suffix: &str) -> Result<Vec<PathBuf>> {
    let mut found = Vec::new();
    for entry in fs::read_dir(dir).with_context(|| format!("read {}", dir.display()))? {
        let path = entry?.path();
        if path.is_dir() && name(&path).ends_with(suffix) {
            found.push(path);
        }
    }
    found.sort();
    Ok(found)
}

fn name(path: &Path) -> String {
    path.file_name().unwrap_or_default().to_string_lossy().into_owned()
}

/// `[x1:y1:x2:y2:...]` -> WKT. None when a coordinate is not a number.
fn polygon_wkt(polygon: &str) -> Option<String> {
    let coords: Vec<&str> = polygon.trim().trim_matches(['[', ']']).split(':').collect();
    if coords.iter().any(|c| c.trim().parse::<f64>().is_err()) {
        return None;
    }
    ttl::wkt(coords.as_chunks::<2>().0.iter().map(|[x, y]| format!("{} {}", x.trim(), y.trim())).collect())
}

fn slide(svs_dir: &Path, cancer: &str, output: &Path, images: &Index, compress: bool) -> Result<Status> {
    let image_name = name(svs_dir);
    let dest = ttl::dest(output, &format!("{cancer}_{image_name}"), compress);
    if dest.exists() {
        return Ok(Status::Exists);
    }
    let mut csvs: Vec<PathBuf> = fs::read_dir(svs_dir)?.filter_map(|e| e.ok().map(|e| e.path())).filter(|p| name(p).ends_with("-features.csv")).collect();
    csvs.sort();
    if csvs.is_empty() {
        return Ok(Status::Empty);
    }

    let names: Vec<String> = csvs.iter().map(|p| name(p)).collect();
    let img = image::resolve(&image_name, images.get(&image_name).map(PathBuf::as_path), image::bounding_box(names.iter().map(String::as_str)));
    let mut props = ttl::dataset_props();
    props.push(("hal:cancerType", ttl::lit(cancer)));
    props.push(("hal:patchCount", ttl::typed(csvs.len(), "int")));
    let description = format!("Nuclear segmentation predictions for {image_name} - merged from {} patches", csvs.len());
    let mut out = Writer::create(&dest, &ttl::header(&img, &[], "nuclear-segmentation-predictions", &description, &props))?;

    for csv_path in &csvs {
        let mut reader = csv::ReaderBuilder::new().flexible(true).from_path(csv_path).with_context(|| format!("open {}", csv_path.display()))?;
        let headers = reader.headers()?.clone();
        let column = |wanted: &str| headers.iter().position(|h| h == wanted);
        let Some(polygon_col) = column("Polygon") else {
            bail!("no Polygon column in {}", csv_path.display());
        };
        let (area_col, size_col) = (column("AreaInPixels"), column("PhysicalSize"));

        for record in reader.records() {
            let record = record.with_context(|| format!("read {}", csv_path.display()))?;
            let Some(wkt) = record.get(polygon_col).and_then(polygon_wkt) else {
                continue;
            };
            // Source data has no per-polygon score, so probability is a fixed 1.0.
            let mut feature = vec![("hal:classification", format!("sno:{}", ttl::NUCLEAR)), ("hal:measurement", format!("[ hal:hasProbability  {} ]", ttl::typed("1.0", "float")))];
            let number = |col: Option<usize>| col.and_then(|c| record.get(c)).map(str::trim).filter(|v| v.parse::<f64>().is_ok());
            if let Some(area) = number(area_col) {
                feature.push(("hal:areaInPixels", ttl::typed(area, "int")));
            }
            if let Some(size) = number(size_col) {
                feature.push(("hal:physicalSize", ttl::typed(size, "float")));
            }
            out.feature(&wkt, &feature)?;
        }
    }
    Ok(match out.finish()? {
        0 => Status::Empty,
        n => Status::Done(n),
    })
}

pub fn run(input: &Path, output: &Path, images: &Index, compress: bool) -> Result<usize> {
    let cancer_dirs = if name(input).ends_with("_polygon") { vec![input.to_path_buf()] } else { subdirs(input, "_polygon")? };
    let mut slides = Vec::new();
    for cancer_dir in &cancer_dirs {
        let cancer = name(cancer_dir).trim_end_matches("_polygon").to_string();
        for archive_dir in subdirs(cancer_dir, ".svs.tar.gz")? {
            for inner in subdirs(&archive_dir, "_polygon")? {
                slides.extend(subdirs(&inner, ".svs")?.into_iter().map(|svs| (svs, cancer.clone())));
            }
        }
    }
    if slides.is_empty() {
        bail!("no *_polygon/*.svs.tar.gz/*_polygon/*.svs directories under {}", input.display());
    }
    Ok(run_all(&slides, |(svs, _)| name(svs), |(svs, cancer)| slide(svs, cancer, output, images, compress)))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn polygons() {
        assert_eq!(polygon_wkt("[1:2:3:4:5:6]").unwrap(), "POLYGON ((1 2, 3 4, 5 6, 1 2))");
        assert_eq!(polygon_wkt("1.5:2:3:4:5:6:1.5:2").unwrap(), "POLYGON ((1.5 2, 3 4, 5 6, 1.5 2))");
        assert!(polygon_wkt("").is_none());
        assert!(polygon_wkt("[1:2:x:4:5:6]").is_none());
        assert!(polygon_wkt("[1:2:3:4]").is_none());
    }
}

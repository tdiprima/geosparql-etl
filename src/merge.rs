//! Repair tool for old output: merge per-tile .ttl(.gz) files of one image
//! folder into one TTL per whole-slide image, with the real image hash.
//! New `seg` output is already one file per image and never needs this.

use crate::image::{self, Index};
use crate::ttl::{self, Writer};
use crate::{Status, run_all};
use anyhow::{Context, Result, bail};
use regex::Regex;
use std::fs;
use std::path::{Path, PathBuf};
use std::sync::LazyLock;

static IDENTIFIER: LazyLock<Regex> = LazyLock::new(|| Regex::new(r#"dc:identifier\s+"([^"]+)""#).unwrap());

fn is_ttl(path: &Path) -> bool {
    let name = path.to_string_lossy();
    name.ends_with(".ttl") || name.ends_with(".ttl.gz")
}

fn tiles(dir: &Path) -> Result<Vec<PathBuf>> {
    let mut found: Vec<PathBuf> = fs::read_dir(dir).with_context(|| format!("read {}", dir.display()))?.filter_map(|e| e.ok().map(|e| e.path())).filter(|p| p.is_file() && is_ttl(p)).collect();
    found.sort();
    Ok(found)
}

fn name(path: &Path) -> String {
    path.file_name().unwrap_or_default().to_string_lossy().into_owned()
}

/// Everything from the first `rdfs:member` line up to the closing ` .`:
/// one slice per tile instead of parsing each feature.
fn feature_block(content: &str) -> Option<&str> {
    let first = content.find("rdfs:member")?;
    let line_start = content[..first].rfind('\n').map_or(0, |i| i + 1);
    let end = content.rfind(" .\n").or_else(|| content.rfind(" ."))?;
    (end > first).then(|| &content[line_start..end])
}

/// `blca` from `blca_100001_12001_...`: everything before the first number.
fn cancer_type(file_name: &str) -> String {
    let parts: Vec<&str> = file_name.split('_').take_while(|p| p.parse::<u64>().is_err()).collect();
    if parts.is_empty() { "unknown".to_string() } else { parts.join("_") }
}

fn merge(image_dir: &Path, output: &Path, images: &Index, compress: bool) -> Result<Status> {
    let tile_files = tiles(image_dir)?;
    let Some(first) = tile_files.first() else {
        return Ok(Status::Empty);
    };
    let first_text = String::from_utf8(ttl::read(first)?)?;
    let image_name = IDENTIFIER.captures(&first_text).map_or_else(|| name(image_dir), |c| c[1].to_string());
    let cancer = cancer_type(&name(first));
    let dest = ttl::dest(output, &format!("{cancer}_{image_name}"), compress);
    if dest.exists() {
        return Ok(Status::Exists);
    }

    let names: Vec<String> = tile_files.iter().map(|p| name(p)).collect();
    let img = image::resolve(&image_name, images.get(&image_name).map(PathBuf::as_path), image::bounding_box(names.iter().map(String::as_str)));
    let mut props = ttl::dataset_props();
    props.push(("hal:cancerType", ttl::lit(&cancer)));
    props.push(("hal:patchCount", ttl::typed(tile_files.len(), "int")));
    let description = format!("Nuclear segmentation predictions for {image_name} - merged from {} patches", tile_files.len());
    let mut out = Writer::create(&dest, &ttl::header(&img, &[], "nuclear-segmentation-predictions", &description, &props))?;

    for tile in &tile_files {
        let text = String::from_utf8(ttl::read(tile)?).with_context(|| format!("read {}", tile.display()))?;
        if let Some(block) = feature_block(&text) {
            out.members(block, block.matches("rdfs:member").count() as u64)?;
        }
    }
    Ok(match out.finish()? {
        0 => Status::Empty,
        n => Status::Done(n),
    })
}

/// `input` is one image folder of tiles, or a folder of such folders.
pub fn run(input: &Path, output: &Path, images: &Index, compress: bool) -> Result<usize> {
    let mut dirs = if tiles(input)?.is_empty() { fs::read_dir(input)?.filter_map(|e| e.ok().map(|e| e.path())).filter(|p| p.is_dir()).collect() } else { vec![input.to_path_buf()] };
    dirs.sort();
    if dirs.is_empty() {
        bail!("no tile files or image folders in {}", input.display());
    }
    Ok(run_all(&dirs, |d| name(d), |d| merge(d, output, images, compress)))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn slices_feature_block() {
        let ttl = "<> a geo:FeatureCollection;\n        rdfs:member [ a geo:Feature ];\n        rdfs:member [ a geo:Feature ] .\n";
        let block = feature_block(ttl).unwrap();
        assert!(block.starts_with("        rdfs:member") && block.ends_with("]"));
        assert_eq!(block.matches("rdfs:member").count(), 2);
        assert!(feature_block("<> a geo:FeatureCollection .\n").is_none());
    }

    #[test]
    fn cancer_types() {
        assert_eq!(cancer_type("blca_100001_12001_4000_4000_0.2485_1-features.ttl.gz"), "blca");
        assert_eq!(cancer_type("1_2_3_4.ttl"), "unknown");
    }
}

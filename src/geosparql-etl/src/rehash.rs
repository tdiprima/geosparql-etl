//! Repair tool for existing output: set every `<urn:sha256:...>` in a TTL file
//! to the real SHA-256 of the image named by `dc:identifier`. Tags the
//! ImageObject `hal:missing true` when the image is not found, and removes the
//! tag once it is. The ETLs hash while they run; this is for files written
//! before that, or written while an image was unavailable.

use crate::image::{self, Index, Once};
use crate::ttl;
use anyhow::Result;
use rayon::prelude::*;
use regex::bytes::Regex;
use std::collections::BTreeMap;
use std::fs;
use std::path::{Path, PathBuf};
use std::sync::LazyLock;

static IDENTIFIER: LazyLock<Regex> = LazyLock::new(|| Regex::new(r#"dc:identifier\s+"([^"]+)""#).unwrap());
static HASH: LazyLock<Regex> = LazyLock::new(|| Regex::new(r"<urn:sha256:[0-9a-fA-F]+>").unwrap());
static IMAGE_OBJECT: LazyLock<Regex> = LazyLock::new(|| Regex::new(r"(<urn:sha256:[0-9a-fA-F]+>\s+a\s+so:ImageObject\s*;)").unwrap());
static MISSING: LazyLock<Regex> = LazyLock::new(|| Regex::new(r"\n[ \t]*hal:missing\s+true\s*;").unwrap());
const HAL_PREFIX: &[u8] = b"@prefix hal:  <https://halcyon.is/ns/> .\n";

fn set_hash(content: &[u8], hash: &str) -> Vec<u8> {
    // Image exists now, so drop any hal:missing tag left by an earlier run.
    let content = MISSING.replace_all(content, &b""[..]);
    HASH.replace_all(&content, format!("<urn:sha256:{hash}>").as_bytes()).into_owned()
}

fn mark_missing(content: &[u8]) -> Vec<u8> {
    if MISSING.is_match(content) {
        return content.to_vec();
    }
    let tagged = IMAGE_OBJECT.replace(content, &b"${1}\n        hal:missing      true;"[..]).into_owned();
    if MISSING.is_match(&tagged) && !tagged.windows(12).any(|w| w == b"@prefix hal:") {
        return [HAL_PREFIX, &tagged].concat();
    }
    tagged
}

/// Returns "updated", "unchanged", "missing: ..." or "skipped: ...".
fn process(path: &Path, images: &Index, hashes: &Once<String, Option<String>>, dry_run: bool, backup: bool) -> Result<String> {
    // shortcut: whole file in memory, switch to streaming if TTL files exceed RAM
    let content = ttl::read(path)?;
    let Some(found) = IDENTIFIER.captures(&content) else {
        return Ok("skipped: no dc:identifier".into());
    };
    let name = String::from_utf8_lossy(&found[1]).into_owned();
    if !HASH.is_match(&content) {
        return Ok("skipped: no urn:sha256".into());
    }
    let hash = images.get(&name).and_then(|image| {
        hashes.get(&name, || image::sha256_file(image).inspect_err(|e| eprintln!("warning: cannot hash {name}: {e:#}")).ok())
    });
    let (updated, result) = match hash {
        Some(hash) => (set_hash(&content, &hash), "updated".to_string()),
        None => {
            let tagged = mark_missing(&content);
            if !MISSING.is_match(&tagged) {
                return Ok(format!("skipped: image not found, no ImageObject to tag: {name}"));
            }
            (tagged, format!("missing: image not found, tagged hal:missing: {name}"))
        }
    };
    if updated == content {
        return Ok(if result == "updated" { "unchanged".into() } else { result });
    }
    if !dry_run {
        let backup_path = PathBuf::from(format!("{}.bak", path.display()));
        // Keep the first backup: a re-run must not replace the original with an updated copy.
        if backup && !backup_path.exists() {
            fs::copy(path, &backup_path)?;
        }
        ttl::write_atomic(path, &updated)?;
    }
    Ok(result)
}

fn ttl_files(dir: &Path, found: &mut Vec<PathBuf>) -> Result<()> {
    for entry in fs::read_dir(dir)? {
        let path = entry?.path();
        let name = path.to_string_lossy();
        if path.is_dir() {
            ttl_files(&path, found)?;
        } else if name.ends_with(".ttl") || name.ends_with(".ttl.gz") {
            found.push(path);
        }
    }
    Ok(())
}

pub fn run(ttl_dir: &Path, images: &Index, dry_run: bool, backup: bool) -> Result<usize> {
    let mut files = Vec::new();
    ttl_files(ttl_dir, &mut files)?;
    files.sort();
    eprintln!("found {} TTL files", files.len());

    let hashes = Once::new();
    let results: Vec<String> = files
        .par_iter()
        .map(|path| {
            let result = process(path, images, &hashes, dry_run, backup).unwrap_or_else(|e| format!("skipped: {e:#}"));
            if result.starts_with("skipped") || result.starts_with("missing") {
                eprintln!("{}: {result}", path.display());
            }
            result
        })
        .collect();

    let mut counts = BTreeMap::new();
    for result in &results {
        *counts.entry(result.split(':').next().unwrap_or_default()).or_insert(0usize) += 1;
    }
    for (key, count) in &counts {
        println!("{key}: {count}");
    }
    if dry_run {
        println!("dry run: no files changed");
    }
    Ok(counts.get("skipped").copied().unwrap_or(0))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn sets_hash_and_tags_missing() {
        let zeros = "0".repeat(64);
        let new = "ab".repeat(32);
        let old = format!("dc:identifier \"a.svs\";\n<urn:sha256:{zeros}> x");
        assert_eq!(&IDENTIFIER.captures(old.as_bytes()).unwrap()[1], b"a.svs");
        assert!(set_hash(old.as_bytes(), &new).ends_with(format!("<urn:sha256:{new}> x").as_bytes()));

        let tagged = mark_missing(format!("<urn:sha256:{zeros}>\n        a            so:ImageObject;\n x").as_bytes());
        let text = String::from_utf8(tagged.clone()).unwrap();
        assert!(tagged.starts_with(HAL_PREFIX) && text.contains("so:ImageObject;\n        hal:missing      true;\n x"));
        assert_eq!(mark_missing(&tagged), tagged);
        assert!(!String::from_utf8(set_hash(&tagged, &new)).unwrap().contains("hal:missing"));
    }
}

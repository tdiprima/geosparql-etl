//! Finding the real image file, hashing its bytes, reading its size.

use crate::ttl::Image;
use anyhow::{Context, Result};
use sha2::{Digest, Sha256};
use std::collections::HashMap;
use std::fs::{self, File};
use std::hash::Hash;
use std::io::{Read, Seek, SeekFrom};
use std::path::{Path, PathBuf};
use std::sync::{Arc, Mutex, OnceLock};

/// File name -> full path, for every file under the image directory.
pub type Index = HashMap<String, PathBuf>;

pub fn index(dir: &Path) -> Result<Index> {
    fn walk(dir: &Path, index: &mut Index) -> Result<()> {
        let mut entries: Vec<_> = fs::read_dir(dir).with_context(|| format!("read {}", dir.display()))?.collect::<Result<_, _>>()?;
        entries.sort_by_key(|e| e.file_name());
        for entry in entries {
            let kind = entry.file_type()?;
            if kind.is_dir() {
                walk(&entry.path(), index)?;
            } else if kind.is_file() || entry.path().is_file() {
                // First one wins when two folders hold the same file name.
                index.entry(entry.file_name().to_string_lossy().into_owned()).or_insert(entry.path());
            }
        }
        Ok(())
    }
    let mut found = Index::new();
    walk(dir, &mut found)?;
    eprintln!("indexed {} image files under {}", found.len(), dir.display());
    Ok(found)
}

fn hex(digest: impl AsRef<[u8]>) -> String {
    digest.as_ref().iter().map(|b| format!("{b:02x}")).collect()
}

pub fn sha256_file(path: &Path) -> Result<String> {
    let mut file = File::open(path).with_context(|| format!("open {}", path.display()))?;
    let mut hasher = Sha256::new();
    let mut buf = vec![0u8; 1 << 20];
    loop {
        let n = file.read(&mut buf)?;
        if n == 0 {
            return Ok(hex(hasher.finalize()));
        }
        hasher.update(&buf[..n]);
    }
}

/// Width and height from the first directory of a TIFF or BigTIFF file (SVS is TIFF).
pub fn tiff_dims(path: &Path) -> Option<(u64, u64)> {
    let mut file = File::open(path).ok()?;
    let mut head = [0u8; 16];
    file.read_exact(&mut head).ok()?;
    let little = match &head[..2] {
        b"II" => true,
        b"MM" => false,
        _ => return None,
    };
    let num = |bytes: &[u8]| {
        let mut v = [0u8; 8];
        if little {
            v[..bytes.len()].copy_from_slice(bytes);
            u64::from_le_bytes(v)
        } else {
            v[8 - bytes.len()..].copy_from_slice(bytes);
            u64::from_be_bytes(v)
        }
    };
    // (count field size, entry size, value offset inside entry, directory offset)
    let (count_len, entry_len, value_at, offset) = match num(&head[2..4]) {
        42 => (2, 12, 8, num(&head[4..8])),
        43 => (8, 20, 12, num(&head[8..16])),
        _ => return None,
    };
    file.seek(SeekFrom::Start(offset)).ok()?;
    let mut count = [0u8; 8];
    file.read_exact(&mut count[..count_len]).ok()?;
    let entries = num(&count[..count_len]).min(4096) as usize;
    let mut dir = vec![0u8; entries * entry_len];
    file.read_exact(&mut dir).ok()?;

    let (mut width, mut height) = (0, 0);
    for entry in dir.chunks(entry_len) {
        let size = match num(&entry[2..4]) {
            3 => 2,  // SHORT
            4 => 4,  // LONG
            16 => 8, // LONG8
            _ => continue,
        };
        if value_at + size > entry_len {
            continue;
        }
        let value = num(&entry[value_at..value_at + size]);
        match num(&entry[..2]) {
            256 => width = value,
            257 => height = value,
            _ => {}
        }
    }
    (width > 0 && height > 0).then_some((width, height))
}

/// Build the ImageObject for `name`. With the file: real SHA-256 and real size.
/// Without it: flagged missing, placeholder hash, `fallback_dims` as the size.
pub fn resolve(name: &str, path: Option<&Path>, fallback_dims: (u64, u64)) -> Image {
    let hashed = path.and_then(|p| match sha256_file(p) {
        Ok(hash) => Some((hash, tiff_dims(p))),
        Err(e) => {
            eprintln!("warning: cannot hash image for {name}: {e:#}");
            None
        }
    });
    if path.is_none() {
        eprintln!("warning: image not found, tagging hal:missing: {name}");
    }
    let missing = hashed.is_none();
    let (hash, dims) = hashed.unwrap_or_else(|| (hex(Sha256::digest(name.as_bytes())), None));
    let (width, height) = dims.unwrap_or(fallback_dims);
    Image { name: name.to_string(), hash, missing, width, height }
}

/// Bottom-right corner `(x + width, y + height)` of a tile named
/// `[prefix_]X_Y_WIDTH_HEIGHT_...`, e.g. `blca_100001_12001_4000_4000_0.2485_1-features.ttl.gz`.
pub fn tile_extent(file_name: &str) -> Option<(u64, u64)> {
    let parts: Vec<&str> = file_name.split('_').collect();
    let start = parts.iter().position(|p| p.parse::<u64>().is_ok())?;
    let n: Vec<u64> = parts.get(start..start + 4)?.iter().map(|p| p.parse().ok()).collect::<Option<_>>()?;
    Some((n[0] + n[2], n[1] + n[3]))
}

/// Largest extent over all tiles: the slide size when the image itself is unavailable.
pub fn bounding_box<'a>(file_names: impl Iterator<Item = &'a str>) -> (u64, u64) {
    file_names.filter_map(tile_extent).fold((0, 0), |(w, h), (x, y)| (w.max(x), h.max(y)))
}

/// Runs each key's (slow) lookup once, even when many threads ask at the same time.
pub struct Once<K, V>(Mutex<HashMap<K, Arc<OnceLock<V>>>>);

impl<K: Eq + Hash + Clone, V: Clone> Once<K, V> {
    pub fn new() -> Self {
        Once(Mutex::new(HashMap::new()))
    }

    pub fn get(&self, key: &K, find: impl FnOnce() -> V) -> V {
        let cell = self.0.lock().unwrap().entry(key.clone()).or_default().clone();
        cell.get_or_init(find).clone()
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::io::Write;

    #[test]
    fn tile_names() {
        assert_eq!(tile_extent("blca_100001_12001_4000_4000_0.2485_1-features.ttl.gz"), Some((104001, 16001)));
        assert_eq!(tile_extent("24001_72001_4000_4000_0.2325_1-features.csv"), Some((28001, 76001)));
        assert_eq!(tile_extent("notes.csv"), None);
        assert_eq!(bounding_box(["1_1_10_10_x", "junk", "5_50_10_10_x"].into_iter()), (15, 60));
    }

    #[test]
    fn hashes_and_sizes_a_real_file() {
        let dir = std::env::temp_dir().join(format!("geosparql-img-{}", std::process::id()));
        fs::create_dir_all(dir.join("sub")).unwrap();
        // Classic little-endian TIFF: directory at 8, two entries (width LONG, height SHORT).
        let mut tiff = vec![b'I', b'I', 42, 0, 8, 0, 0, 0, 2, 0];
        tiff.extend([0, 1, 4, 0, 1, 0, 0, 0, 0x40, 0x9c, 0, 0]); // 256 = 40000
        tiff.extend([1, 1, 3, 0, 1, 0, 0, 0, 0x30, 0x75, 0, 0]); // 257 = 30000
        let path = dir.join("sub/a.svs");
        File::create(&path).unwrap().write_all(&tiff).unwrap();

        let found = index(&dir).unwrap();
        let img = resolve("a.svs", found.get("a.svs").map(PathBuf::as_path), (1, 1));
        assert!(!img.missing);
        assert_eq!((img.width, img.height), (40000, 30000));
        assert_eq!(img.hash, hex(Sha256::digest(&tiff)));

        let gone = resolve("b.svs", None, (7, 9));
        assert!(gone.missing);
        assert_eq!((gone.width, gone.height), (7, 9));
        fs::remove_dir_all(&dir).unwrap();
    }

    #[test]
    fn big_tiff_big_endian() {
        let path = std::env::temp_dir().join(format!("geosparql-big-{}.tif", std::process::id()));
        let mut tiff = vec![b'M', b'M', 0, 43, 0, 8, 0, 0, 0, 0, 0, 0, 0, 0, 0, 16];
        tiff.extend([0, 0, 0, 0, 0, 0, 0, 2]);
        tiff.extend([1, 0, 0, 16, 0, 0, 0, 0, 0, 0, 0, 1, 0, 0, 0, 0, 0, 1, 0x86, 0xa0]); // 256 = 100000
        tiff.extend([1, 1, 0, 4, 0, 0, 0, 0, 0, 0, 0, 1, 0, 0, 0x9c, 0x40, 0, 0, 0, 0]); // 257 = 40000
        fs::write(&path, &tiff).unwrap();
        assert_eq!(tiff_dims(&path), Some((100000, 40000)));
        fs::remove_file(&path).unwrap();
    }
}

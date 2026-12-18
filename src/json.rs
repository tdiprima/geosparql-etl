//! wsinfer GeoJSON tissue classification -> one TTL per image.

use crate::image::{self, Index};
use crate::ttl::{self, Writer};
use crate::{Status, run_all};
use anyhow::{Context, Result, bail};
use serde_json::Value;
use std::fs::{self, File};
use std::io::BufReader;
use std::path::{Path, PathBuf};

/// Tissue class -> SNOMED id.
const SNOMED: [(&str, &str); 10] = [
    ("400p-Acinar tissue", "73681006"),
    ("400p-Dysplastic epithelium", "61313004"),
    ("400p-Fibrosis", "112674009"),
    ("400p-Lymph Aggregates", "267190001"),
    ("400p-Necrosis", "6574001"),
    ("400p-Nerves", "88545005"),
    ("400p-Normal ductal epithelium", "27834005"),
    ("400p-Reactive", "11214006"),
    ("400p-Stroma", "128752000"),
    ("400p-Tumor", "108369006"), // Neoplasm
];

fn snomed(class: &str) -> Option<&'static str> {
    SNOMED.iter().find(|(name, _)| *name == class).map(|(_, id)| *id)
}

/// Outer ring of a GeoJSON polygon as `(x, y)` points. None if any point is not two numbers.
fn outer_ring(geometry: &Value) -> Option<Vec<(f64, f64)>> {
    geometry["coordinates"][0].as_array()?.iter().map(|p| Some((p[0].as_f64()?, p[1].as_f64()?))).collect()
}

/// SNOMED id of the most probable class, plus every class probability.
/// None when the winner is not a class we know.
fn classify(measurements: &Value) -> Option<(&'static str, Vec<(&'static str, f64)>)> {
    let (mut best, mut best_prob, mut all) = (None, 0.0, Vec::new());
    for (key, value) in measurements.as_object()? {
        let (Some(class), Some(prob)) = (key.strip_prefix("prob_"), value.as_f64()) else {
            continue;
        };
        if prob > best_prob {
            (best, best_prob) = (Some(class), prob);
        }
        if let Some(id) = snomed(class) {
            all.push((id, prob));
        }
    }
    Some((snomed(best?)?, all))
}

fn convert(path: &Path, output: &Path, images: &Index, compress: bool) -> Result<Status> {
    let stem = path.file_stem().unwrap_or_default().to_string_lossy().into_owned();
    let dest = ttl::dest(output, &stem, compress);
    if dest.exists() {
        return Ok(Status::Exists);
    }
    let data: Value = serde_json::from_reader(BufReader::new(File::open(path)?)).with_context(|| format!("parse {}", path.display()))?;
    let features: Vec<_> = data["features"].as_array().map(Vec::as_slice).unwrap_or_default().iter().filter_map(|f| Some((outer_ring(&f["geometry"])?, classify(&f["properties"]["measurements"])?))).collect();

    // Used only when the image file itself is not there to read the size from.
    let extent = features.iter().flat_map(|(ring, _)| ring).fold((0u64, 0u64), |(w, h), (x, y)| (w.max(x.ceil() as u64), h.max(y.ceil() as u64)));
    let image_name = format!("{stem}.svs");
    let img = image::resolve(&image_name, images.get(&image_name).map(PathBuf::as_path), extent);
    let description = format!("Raj's 10-class classification results produced via wsinfer and Tammy's PyTorch model for {image_name}");
    let mut out = Writer::create(&dest, &ttl::header(&img, &[], "tissue-classification-predictions", &description, &[]))?;

    for (ring, (class, probabilities)) in features {
        let Some(wkt) = ttl::wkt(ring.iter().map(|(x, y)| format!("{x} {y}")).collect()) else {
            continue;
        };
        let measurements: Vec<String> = probabilities.iter().map(|(id, prob)| format!("[ hal:classification  sno:{id}; hal:hasProbability  {} ]", ttl::typed(format!("{prob:.6}"), "float"))).collect();
        let pad = format!(" ,\n{}", " ".repeat(51));
        out.feature(&wkt, &[("hal:classification", format!("sno:{class}")), ("hal:measurement", measurements.join(&pad))])?;
    }
    Ok(match out.finish()? {
        0 => Status::Empty,
        n => Status::Done(n),
    })
}

pub fn run(input: &Path, output: &Path, images: &Index, compress: bool) -> Result<usize> {
    let mut files: Vec<PathBuf> = fs::read_dir(input).with_context(|| format!("read {}", input.display()))?.filter_map(|e| e.ok().map(|e| e.path())).filter(|p| p.extension().is_some_and(|e| e == "geojson")).collect();
    files.sort();
    if files.is_empty() {
        bail!("no .geojson files in {}", input.display());
    }
    Ok(run_all(&files, |p| p.display().to_string(), |p| convert(p, output, images, compress)))
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    #[test]
    fn picks_dominant_known_class() {
        let m = json!({"prob_400p-Tumor": 0.7, "prob_400p-Stroma": 0.2, "prob_other": 0.1, "area": 5});
        let (class, all) = classify(&m).unwrap();
        assert_eq!(class, "108369006");
        assert_eq!(all.len(), 2);
        assert!(classify(&json!({"prob_other": 0.9, "prob_400p-Tumor": 0.1})).is_none());
        assert!(classify(&json!(null)).is_none());
    }

    #[test]
    fn rings() {
        assert_eq!(outer_ring(&json!({"coordinates": [[[0, 0], [4, 0.5]]]})).unwrap(), vec![(0.0, 0.0), (4.0, 0.5)]);
        assert!(outer_ring(&json!({"coordinates": [[[[0, 0]]]]})).is_none());
    }
}

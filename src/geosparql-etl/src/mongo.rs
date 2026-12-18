//! MongoDB marks -> one TTL per analysis (one execution on one image).
//! The image file is found through its Drupal node and hashed while we run.

use crate::image::{self, Once};
use crate::ttl::{self, Props, Writer};
use crate::{Status, run_all};
use anyhow::{Context, Result, anyhow, bail};
use base64::Engine;
use mongodb::bson::{Bson, Document, doc};
use mongodb::sync::{Client, Collection};
use std::env;
use std::path::{Path, PathBuf};
use std::time::Duration;

struct Drupal {
    agent: ureq::Agent,
    base: String,
    authorization: String,
}

impl Drupal {
    fn from_env(insecure_tls: bool) -> Result<Drupal> {
        let var = |key: &str| env::var(key).map_err(|_| anyhow!("set {key} in the environment or .env"));
        let credentials = format!("{}:{}", var("DRUPAL_USER")?, var("DRUPAL_PASS")?);
        let tls = ureq::tls::TlsConfig::builder().disable_verification(insecure_tls).build();
        let agent = ureq::Agent::config_builder().timeout_global(Some(Duration::from_secs(30))).tls_config(tls).build().into();
        Ok(Drupal { agent, base: var("DRUPAL_BASE")?, authorization: format!("Basic {}", base64::engine::general_purpose::STANDARD.encode(credentials)) })
    }

    /// Node -> JSON -> field_iip_path -> path of the image file on this machine.
    fn image_path(&self, node: i64) -> Result<PathBuf> {
        let url = format!("{}/{node}?_format=json", self.base.trim_end_matches('/'));
        let json: serde_json::Value = self.agent.get(&url).header("Authorization", &self.authorization).call()?.body_mut().read_json()?;
        let path = json["field_iip_path"][0]["value"].as_str().context("no field_iip_path in Drupal node")?;
        Ok(PathBuf::from(path))
    }
}

fn number(value: Option<&Bson>) -> Option<f64> {
    match value? {
        Bson::Double(v) => Some(*v),
        Bson::Int32(v) => Some(f64::from(*v)),
        Bson::Int64(v) => Some(*v as f64),
        Bson::String(v) => v.trim().parse().ok(),
        _ => None,
    }
}

fn text(value: Option<&Bson>) -> Option<String> {
    let text = match value? {
        Bson::String(v) => v.clone(),
        Bson::Int32(v) => v.to_string(),
        Bson::Int64(v) => v.to_string(),
        Bson::Double(v) => v.to_string(),
        Bson::ObjectId(v) => v.to_hex(),
        _ => return None,
    };
    (!text.is_empty()).then_some(text)
}

/// IDs come from the database and become file names: keep them inside the output folder.
fn safe_name(id: &str) -> String {
    let name: String = id.chars().map(|c| if c.is_ascii_alphanumeric() || "._-".contains(c) { c } else { '_' }).collect();
    if name.chars().all(|c| c == '.') { format!("_{name}") } else { name }
}

/// Mark polygons are stored 0..1; scale to pixels.
fn mark_wkt(geometry: &Document, width: f64, height: f64) -> Option<String> {
    if geometry.get_str("type").ok()? != "Polygon" {
        return None;
    }
    let ring = geometry.get_array("coordinates").ok()?.first()?.as_array()?;
    let points: Option<Vec<String>> = ring
        .iter()
        .map(|point| {
            let point = point.as_array()?;
            Some(format!("{:.2} {:.2}", number(point.first())? * width, number(point.get(1))? * height))
        })
        .collect();
    ttl::wkt(points?)
}

/// One mark -> (WKT, feature properties). None for marks without a usable polygon.
fn mark_feature(mark: &Document, width: f64, height: f64) -> Option<(String, Props)> {
    let feature = mark.get_document("geometries").ok()?.get_array("features").ok()?.first()?.as_document()?;
    let wkt = mark_wkt(feature.get_document("geometry").ok()?, width, height)?;
    let empty = Document::new();
    let properties = feature.get_document("properties").unwrap_or(&empty);

    let mut props = Props::new();
    let nucleus_type = properties.get_str("nucleustype").unwrap_or_default();
    // e.g. "tumor.ep.1": three or more parts means nuclear material.
    if nucleus_type.split('.').count() >= 3 {
        props.push(("hal:classification", format!("sno:{}", ttl::NUCLEAR)));
        // Source data has no per-polygon score, so probability is a fixed 1.0 (same as `seg`).
        props.push(("hal:measurement", format!("[ hal:hasProbability  {} ]", ttl::typed("1.0", "float"))));
    }
    if let Some(id) = text(mark.get("_id")) {
        props.push(("hal:markId", ttl::lit(&id)));
    }
    if !nucleus_type.is_empty() {
        props.push(("hal:nucleusType", ttl::lit(nucleus_type)));
    }
    // Human-verified SNOMED code, when someone annotated the mark.
    let annotation = (|| mark.get_document("userUpdate").ok()?.get_document("mark").ok()?.get_array("annotation").ok()?.first()?.as_document()?.get_str("annotationID").ok())();
    if let Some(code) = annotation.filter(|c| c.starts_with("http://snomed.info/id/")) {
        props.push(("hal:hasAnnotation", ttl::iri(code)));
    }
    if let Some(footprint) = number(properties.get("footprint")) {
        props.push(("hal:footprint", ttl::typed(footprint, "float")));
    }
    Some((wkt, props))
}

struct Job<'a> {
    marks: &'a Collection<Document>,
    output: &'a Path,
    drupal: &'a Drupal,
    /// Slide node -> SHA-256 of its image file. One lookup and one hash per slide.
    hashes: &'a Once<i64, Option<(String, PathBuf)>>,
    compress: bool,
}

impl Job<'_> {
    fn analysis(&self, doc: &Document) -> Result<Status> {
        let analysis = doc.get_document("analysis")?;
        let image = doc.get_document("image")?;
        let params = analysis.get_document("algorithm_params")?;
        let execution = analysis.get("execution_id").context("no analysis.execution_id")?;
        let exec_id = text(Some(execution)).context("analysis.execution_id is not text")?;
        let image_id = image.get_str("imageid")?;

        let dest = ttl::dest(&self.output.join(safe_name(&exec_id)), &safe_name(image_id), self.compress);
        if dest.exists() {
            return Ok(Status::Exists);
        }
        // Polygons are scaled by these, so a guess would silently put every mark in the wrong place.
        let (Some(width), Some(height)) = (number(params.get("image_width")), number(params.get("image_height"))) else {
            bail!("analysis has no numeric algorithm_params.image_width / image_height");
        };

        let slide = image.get("slide").filter(|s| text(Some(s)).is_some());
        let node = slide.and_then(|s| text(Some(s))?.parse::<i64>().ok());
        let hashed = node.and_then(|node| {
            self.hashes.get(&node, || {
                let found = self.drupal.image_path(node).and_then(|path| Ok((image::sha256_file(&path)?, path)));
                found.inspect_err(|e| eprintln!("warning: no image hash for slide {node}: {e:#}")).ok()
            })
        });
        // Size always comes from the analysis: it is what the polygons were scaled with.
        let mut img = image::resolve(image_id, None, (width as u64, height as u64));
        if let Some((hash, _)) = hashed {
            (img.hash, img.missing) = (hash, false);
        }

        let mut image_props = Props::new();
        let case_id = text(params.get("case_id")).unwrap_or_else(|| image_id.to_string());
        for (pred, value) in [("hal:caseId", Some(case_id)), ("hal:subjectId", text(image.get("subject"))), ("hal:studyId", text(image.get("study"))), ("hal:slideId", text(image.get("slide")))] {
            if let Some(value) = value {
                image_props.push((pred, ttl::lit(&value)));
            }
        }
        let props = [("hal:analysisId", ttl::lit(&text(doc.get("_id")).unwrap_or_default())), ("hal:executionId", ttl::lit(&exec_id))];
        let description = format!("Nuclear segmentation predictions for {image_id} - execution {exec_id}");
        let mut out = Writer::create(&dest, &ttl::header(&img, &image_props, "nuclear-segmentation-predictions", &description, &props))?;

        let mut query = doc! { "provenance.analysis.execution_id": execution.clone(), "provenance.image.imageid": image_id };
        if let Some(slide) = slide {
            query.insert("provenance.image.slide", slide.clone()); // helps index selectivity
        }
        for mark in self.marks.find(query).batch_size(5000).run()? {
            if let Some((wkt, feature)) = mark_feature(&mark?, width, height) {
                out.feature(&wkt, &feature)?;
            }
        }
        Ok(match out.finish()? {
            0 => Status::Empty,
            n => Status::Done(n),
        })
    }
}

pub fn run(output: &Path, compress: bool, insecure_tls: bool) -> Result<usize> {
    let drupal = Drupal::from_env(insecure_tls)?;
    let uri = env::var("MONGO_URI").unwrap_or_else(|_| "mongodb://localhost:27017/".into());
    let db = Client::with_uri_str(&uri).context("connect to MongoDB")?.database(&env::var("MONGO_DB_NAME").unwrap_or_else(|_| "mydb".into()));

    // shortcut: every analysis document held in memory, page through them if that gets too big
    let analyses: Vec<Document> = db.collection::<Document>("analysis").find(doc! {}).run()?.collect::<Result<_, _>>()?;
    eprintln!("found {} analyses", analyses.len());

    let marks = db.collection::<Document>("mark");
    let job = Job { marks: &marks, output, drupal: &drupal, hashes: &Once::new(), compress };
    let label = |doc: &Document| text(doc.get("_id")).unwrap_or_default();
    Ok(run_all(&analyses, label, |doc| job.analysis(doc)))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn marks_become_features() {
        let mark = doc! {
            "_id": "m1",
            "geometries": { "features": [ {
                "geometry": { "type": "Polygon", "coordinates": [[[0.0, 0.0], [0.5, 0.0], [0.5, 0.25]]] },
                "properties": { "footprint": 12, "nucleustype": "tumor.ep.1" },
            } ] },
            "userUpdate": { "mark": { "annotation": [ { "annotationID": "http://snomed.info/id/1" } ] } },
        };
        let (wkt, props) = mark_feature(&mark, 1000.0, 2000.0).unwrap();
        assert_eq!(wkt, "POLYGON ((0.00 0.00, 500.00 0.00, 500.00 500.00, 0.00 0.00))");
        let preds: Vec<&str> = props.iter().map(|(p, _)| *p).collect();
        assert_eq!(preds, ["hal:classification", "hal:measurement", "hal:markId", "hal:nucleusType", "hal:hasAnnotation", "hal:footprint"]);
        assert!(mark_feature(&doc! { "geometries": { "features": [] } }, 1.0, 1.0).is_none());
    }

    #[test]
    fn drupal_lookup_sends_basic_auth_and_reads_path() {
        use std::io::{Read, Write};
        let server = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
        let base = format!("http://{}/node", server.local_addr().unwrap());
        let handle = std::thread::spawn(move || {
            let (mut stream, _) = server.accept().unwrap();
            let mut request = [0u8; 2048];
            let n = stream.read(&mut request).unwrap();
            let body = r#"{"field_iip_path":[{"value":"/data/a.svs"}]}"#;
            write!(stream, "HTTP/1.1 200 OK\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{body}", body.len()).unwrap();
            String::from_utf8_lossy(&request[..n]).into_owned()
        });
        let drupal = Drupal { agent: ureq::Agent::new_with_defaults(), base, authorization: "Basic dTpw".into() };
        assert_eq!(drupal.image_path(7).unwrap(), PathBuf::from("/data/a.svs"));
        let request = handle.join().unwrap();
        assert!(request.starts_with("GET /node/7?_format=json "));
        assert!(request.to_lowercase().contains("authorization: basic dtpw"));
    }

    #[test]
    fn ids_cannot_leave_the_output_folder() {
        assert_eq!(safe_name("../../etc/passwd"), ".._.._etc_passwd");
        assert_eq!(safe_name(".."), "_..");
        assert_eq!(safe_name("TCGA-A1.svs"), "TCGA-A1.svs");
    }
}

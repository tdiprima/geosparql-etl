//! The one Turtle writer. Every ETL goes through here, so every output file
//! has the same shape: one ImageObject, one FeatureCollection, rdfs:member features.

use anyhow::{Context, Result};
use flate2::{Compression, read::MultiGzDecoder, write::GzEncoder};
use std::fmt::Display;
use std::fs::{self, File};
use std::io::{self, BufWriter, Read, Write};
use std::path::{Path, PathBuf};

/// SNOMED code for nuclear material (nucleoplasm).
pub const NUCLEAR: &str = "68841002";

const PREFIXES: &str = "\
@prefix dc:   <http://purl.org/dc/terms/> .
@prefix exif: <http://www.w3.org/2003/12/exif/ns#> .
@prefix geo:  <http://www.opengis.net/ont/geosparql#> .
@prefix hal:  <https://halcyon.is/ns/> .
@prefix prov: <http://www.w3.org/ns/prov#> .
@prefix rdfs: <http://www.w3.org/2000/01/rdf-schema#> .
@prefix sno:  <http://snomed.info/id/> .
@prefix so:   <https://schema.org/> .
@prefix xsd:  <http://www.w3.org/2001/XMLSchema#> .
";

pub type Props = Vec<(&'static str, String)>;

/// The whole-slide image a file describes. `hash` is the SHA-256 of the image
/// file's bytes; when the image could not be read, `missing` is set and `hash`
/// is only a placeholder that `rehash` can replace later.
pub struct Image {
    pub name: String,
    pub hash: String,
    pub missing: bool,
    pub width: u64,
    pub height: u64,
}

/// Quoted Turtle string literal.
pub fn lit(s: &str) -> String {
    let mut out = String::with_capacity(s.len() + 2);
    out.push('"');
    for c in s.chars() {
        match c {
            '"' => out.push_str("\\\""),
            '\\' => out.push_str("\\\\"),
            '\n' => out.push_str("\\n"),
            '\r' => out.push_str("\\r"),
            c => out.push(c),
        }
    }
    out.push('"');
    out
}

/// Typed literal, e.g. `typed(5, "int")` gives `"5"^^xsd:int`.
pub fn typed(value: impl Display, xsd: &str) -> String {
    format!("{}^^xsd:{xsd}", lit(&value.to_string()))
}

/// `<iri>` with the characters Turtle forbids inside an IRI removed.
pub fn iri(s: &str) -> String {
    let clean: String = s
        .chars()
        .filter(|c| !c.is_whitespace() && !c.is_control() && !"<>\"{}|^`\\".contains(*c))
        .collect();
    format!("<{clean}>")
}

fn env_or(key: &str, default: &str) -> String {
    std::env::var(key).unwrap_or_else(|_| default.to_string())
}

/// dc:publisher and dc:references for the nuclear segmentation dataset.
pub fn dataset_props() -> Props {
    let rors = env_or("PUBLISHER_RORS", "https://ror.org/00000000a");
    let publishers: Vec<String> = rors.split(',').map(str::trim).filter(|r| !r.is_empty()).map(iri).collect();
    vec![
        ("dc:publisher", publishers.join(" , ")),
        ("dc:references", lit(&env_or("DATASET_DOI", "https://doi.org/10.0000/example"))),
    ]
}

pub fn now() -> String {
    mongodb::bson::DateTime::now().try_to_rfc3339_string().unwrap_or_default()
}

/// Everything before the first rdfs:member. Ends with ";\n".
pub fn header(img: &Image, image_props: &[(&str, String)], title: &str, description: &str, props: &[(&str, String)]) -> String {
    let mut image_lines = vec!["a            so:ImageObject".to_string()];
    if img.missing {
        // Same wording `rehash` adds and removes.
        image_lines.push("hal:missing      true".to_string());
    }
    image_lines.push(format!("dc:identifier {}", lit(&img.name)));
    let sized = img.width > 0 && img.height > 0;
    if sized {
        image_lines.push(format!("exif:width   {}", typed(img.width, "int")));
        image_lines.push(format!("exif:height  {}", typed(img.height, "int")));
    }
    for (pred, obj) in image_props {
        image_lines.push(format!("{pred} {obj}"));
    }

    let mut lines = vec![
        ("dc:creator", lit(&env_or("CREATOR_ORCID", "http://orcid.org/0000-0000-0000-0000"))),
        ("dc:date", typed(now(), "dateTime")),
        ("dc:description", lit(description)),
        ("dc:title", lit(title)),
    ];
    if sized {
        lines.push(("hal:imageWidth", typed(img.width, "int")));
        lines.push(("hal:imageHeight", typed(img.height, "int")));
    }
    lines.extend(props.iter().map(|(p, o)| (*p, o.clone())));

    let mut out = format!("{PREFIXES}\n<urn:sha256:{}>\n        {} .\n\n", img.hash, image_lines.join(";\n        "));
    out.push_str("<>      a                    geo:FeatureCollection;\n");
    for (pred, obj) in lines {
        out.push_str(&format!("        {pred:<21}{obj};\n"));
    }
    out.push_str(&format!(
        "        prov:wasGeneratedBy  [ a                       prov:Activity;\n                               prov:used               <urn:sha256:{}>;\n                             ];\n",
        img.hash
    ));
    out
}

/// `POLYGON ((x y, ...))`, ring closed. None for fewer than 3 points.
pub fn wkt(mut points: Vec<String>) -> Option<String> {
    if points.len() < 3 {
        return None;
    }
    if points.first() != points.last() {
        points.push(points[0].clone());
    }
    Some(format!("POLYGON (({}))", points.join(", ")))
}

/// `[dir]/[stem].ttl` or `.ttl.gz`.
pub fn dest(dir: &Path, stem: &str, compress: bool) -> PathBuf {
    dir.join(format!("{stem}.ttl{}", if compress { ".gz" } else { "" }))
}

fn tmp_path(dest: &Path) -> PathBuf {
    let mut name = dest.file_name().unwrap_or_default().to_os_string();
    name.push(".tmp");
    dest.with_file_name(name)
}

enum Out {
    Gz(GzEncoder<BufWriter<File>>),
    Plain(BufWriter<File>),
}

impl Out {
    fn create(path: &Path, gz: bool) -> io::Result<Out> {
        let file = BufWriter::with_capacity(1 << 20, File::create(path)?);
        Ok(if gz { Out::Gz(GzEncoder::new(file, Compression::default())) } else { Out::Plain(file) })
    }

    fn close(self) -> io::Result<()> {
        match self {
            Out::Gz(w) => w.finish()?.flush(),
            Out::Plain(mut w) => w.flush(),
        }
    }
}

impl Write for Out {
    fn write(&mut self, buf: &[u8]) -> io::Result<usize> {
        match self {
            Out::Gz(w) => w.write(buf),
            Out::Plain(w) => w.write(buf),
        }
    }

    fn flush(&mut self) -> io::Result<()> {
        Ok(())
    }
}

fn is_gz(path: &Path) -> bool {
    path.extension().is_some_and(|e| e == "gz")
}

/// Read a .ttl or .ttl.gz file whole.
pub fn read(path: &Path) -> Result<Vec<u8>> {
    let file = File::open(path).with_context(|| format!("open {}", path.display()))?;
    let mut bytes = Vec::new();
    if is_gz(path) {
        MultiGzDecoder::new(file).read_to_end(&mut bytes)?;
    } else {
        io::BufReader::new(file).read_to_end(&mut bytes)?;
    }
    Ok(bytes)
}

/// Write to a temp file, then rename: a crash never leaves a half-written TTL
/// that a later run would take for a finished one.
pub fn write_atomic(dest: &Path, bytes: &[u8]) -> Result<()> {
    let tmp = tmp_path(dest);
    let result = (|| {
        let mut out = Out::create(&tmp, is_gz(dest))?;
        out.write_all(bytes)?;
        out.close()?;
        fs::rename(&tmp, dest)
    })();
    if result.is_err() {
        let _ = fs::remove_file(&tmp);
    }
    result.with_context(|| format!("write {}", dest.display()))
}

/// Streams one FeatureCollection to disk. Memory stays flat however many
/// features a slide has.
pub struct Writer {
    out: Option<Out>,
    tmp: PathBuf,
    dest: PathBuf,
    count: u64,
}

impl Writer {
    pub fn create(dest: &Path, header: &str) -> Result<Writer> {
        if let Some(parent) = dest.parent() {
            fs::create_dir_all(parent)?;
        }
        let tmp = tmp_path(dest);
        let mut out = Out::create(&tmp, is_gz(dest)).with_context(|| format!("create {}", tmp.display()))?;
        out.write_all(header.as_bytes())?;
        Ok(Writer { out: Some(out), tmp, dest: dest.to_path_buf(), count: 0 })
    }

    /// Append ready-made `rdfs:member ...` text holding `n` features.
    pub fn members(&mut self, text: &str, n: u64) -> Result<()> {
        let out = self.out.as_mut().expect("writer open");
        if self.count > 0 {
            out.write_all(b";\n")?;
        }
        out.write_all(text.as_bytes())?;
        self.count += n;
        Ok(())
    }

    pub fn feature(&mut self, wkt: &str, props: &[(&str, String)]) -> Result<()> {
        let mut lines = vec![
            "a                   geo:Feature".to_string(),
            format!("geo:hasGeometry     [ geo:asWKT  {}^^geo:wktLiteral ]", lit(wkt)),
        ];
        lines.extend(props.iter().map(|(pred, obj)| format!("{pred:<20}{obj}")));
        let pad = " ".repeat(31);
        let text = format!("        rdfs:member          [ {}\n{}]", lines.join(&format!(";\n{pad}")), " ".repeat(29));
        self.members(&text, 1)
    }

    /// Close the file. Returns the feature count; with zero features no file is kept.
    pub fn finish(mut self) -> Result<u64> {
        let mut out = self.out.take().expect("writer open");
        if self.count == 0 {
            return Ok(0); // Drop removes the temp file.
        }
        out.write_all(b" .\n")?;
        out.close()?;
        fs::rename(&self.tmp, &self.dest)?;
        Ok(self.count)
    }
}

impl Drop for Writer {
    fn drop(&mut self) {
        // Still here means finish() did not rename it: error or empty.
        self.out.take();
        let _ = fs::remove_file(&self.tmp);
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn literals_are_escaped() {
        assert_eq!(lit("a\"b\\c\n"), r#""a\"b\\c\n""#);
        assert_eq!(typed(5, "int"), r#""5"^^xsd:int"#);
        assert_eq!(iri("http://x/a> <b"), "<http://x/ab>");
    }

    #[test]
    fn wkt_closes_ring() {
        let p = |v: &[&str]| v.iter().map(|s| s.to_string()).collect::<Vec<_>>();
        assert_eq!(wkt(p(&["0 0", "1 0", "1 1"])).unwrap(), "POLYGON ((0 0, 1 0, 1 1, 0 0))");
        assert_eq!(wkt(p(&["0 0", "1 0", "1 1", "0 0"])).unwrap(), "POLYGON ((0 0, 1 0, 1 1, 0 0))");
        assert!(wkt(p(&["0 0", "1 0"])).is_none());
    }

    #[test]
    fn writes_one_collection_and_drops_empty_files() {
        let dir = std::env::temp_dir().join(format!("geosparql-ttl-{}", std::process::id()));
        let img = Image { name: "a.svs".into(), hash: "ab".repeat(32), missing: true, width: 10, height: 20 };
        let head = header(&img, &[], "t", "d", &[("hal:cancerType", lit("blca"))]);
        assert!(head.contains("so:ImageObject;\n        hal:missing      true;\n        dc:identifier \"a.svs\";"));

        let path = dest(&dir, "x", true);
        let mut w = Writer::create(&path, &head).unwrap();
        w.feature("POLYGON ((0 0, 1 0, 1 1, 0 0))", &[("hal:classification", "sno:1".into())]).unwrap();
        w.feature("POLYGON ((0 0, 2 0, 2 2, 0 0))", &[]).unwrap();
        assert_eq!(w.finish().unwrap(), 2);
        let text = String::from_utf8(read(&path).unwrap()).unwrap();
        assert_eq!(text.matches("rdfs:member").count(), 2);
        assert!(text.ends_with("]\n                             ] .\n") || text.ends_with("] .\n"));

        let empty = dest(&dir, "empty", false);
        assert_eq!(Writer::create(&empty, &head).unwrap().finish().unwrap(), 0);
        assert!(!empty.exists() && !tmp_path(&empty).exists());
        fs::remove_dir_all(&dir).unwrap();
    }
}

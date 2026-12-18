//! GeoSPARQL ETL: pathology results -> one Turtle file per whole-slide image,
//! with the image's real SHA-256 computed while the ETL runs.

mod image;
mod json;
mod merge;
mod mongo;
mod rehash;
mod seg;
mod ttl;

use anyhow::Result;
use clap::{Parser, Subcommand};
use rayon::prelude::*;
use std::path::PathBuf;
use std::process::ExitCode;

#[derive(Parser)]
#[command(version, about)]
struct Cli {
    /// Parallel workers (default: all cores)
    #[arg(short, long, global = true)]
    workers: Option<usize>,
    /// Write plain .ttl instead of .ttl.gz
    #[arg(long, global = true)]
    no_compress: bool,
    #[command(subcommand)]
    command: Command,
}

#[derive(Subcommand)]
enum Command {
    /// Nuclear segmentation CSV patches -> one TTL per slide
    Seg {
        /// One *_polygon directory, or a directory holding several
        #[arg(short, long, env = "CVPR_DATA_DIR")]
        input: PathBuf,
        #[arg(short, long, default_value = "nuclear_geosparql_slides")]
        output: PathBuf,
        /// Directory tree holding the .svs image files
        #[arg(long, env = "TCGA_IMAGE_DIR")]
        images: PathBuf,
    },
    /// wsinfer GeoJSON -> one TTL per image
    Json {
        #[arg(short, long, env = "GEOJSON_INPUT_DIR")]
        input: PathBuf,
        #[arg(short, long, env = "GEOJSON_OUTPUT_DIR")]
        output: PathBuf,
        /// Directory tree holding the .svs image files
        #[arg(long, env = "TCGA_IMAGE_DIR")]
        images: PathBuf,
    },
    /// MongoDB marks -> one TTL per analysis. Reads MONGO_URI, MONGO_DB_NAME,
    /// DRUPAL_BASE, DRUPAL_USER and DRUPAL_PASS from the environment or .env
    Mongo {
        #[arg(short, long, default_value = "ttl_output")]
        output: PathBuf,
        /// Do not verify the Drupal server's TLS certificate
        #[arg(long)]
        insecure_tls: bool,
    },
    /// Repair: merge old per-tile TTL files into one TTL per slide
    Merge {
        /// One image folder of tile files, or a folder of image folders
        #[arg(short, long)]
        input: PathBuf,
        #[arg(short, long)]
        output: PathBuf,
        #[arg(long, env = "TCGA_IMAGE_DIR")]
        images: PathBuf,
    },
    /// Repair: put the real image SHA-256 into existing TTL files, in place
    Rehash {
        ttl_dir: PathBuf,
        #[arg(env = "TCGA_IMAGE_DIR")]
        image_dir: PathBuf,
        /// Report only, change no files
        #[arg(long)]
        dry_run: bool,
        /// Copy each file to <file>.bak before overwriting
        #[arg(long)]
        backup: bool,
    },
    /// Print the SHA-256 of one file
    Hash { file: PathBuf },
}

pub enum Status {
    /// Wrote a file with this many features.
    Done(u64),
    /// Output already there from an earlier run.
    Exists,
    /// Nothing to write.
    Empty,
}

/// Run `work` on every job in parallel, print one line each, return the failure count.
pub fn run_all<T: Sync>(jobs: &[T], label: impl Fn(&T) -> String + Sync, work: impl Fn(&T) -> Result<Status> + Sync) -> usize {
    eprintln!("{} to process", jobs.len());
    let results: Vec<Option<Status>> = jobs
        .par_iter()
        .map(|job| {
            let result = work(job);
            match &result {
                Ok(Status::Done(n)) => println!("done    {} ({n} features)", label(job)),
                Ok(Status::Exists) => println!("exists  {}", label(job)),
                Ok(Status::Empty) => println!("empty   {}", label(job)),
                Err(e) => eprintln!("FAILED  {}: {e:#}", label(job)),
            }
            result.ok()
        })
        .collect();
    let count = |want: fn(&Option<Status>) -> bool| results.iter().filter(|r| want(r)).count();
    let failed = count(|r| r.is_none());
    println!(
        "written: {}, already there: {}, empty: {}, failed: {failed}",
        count(|r| matches!(r, Some(Status::Done(_)))),
        count(|r| matches!(r, Some(Status::Exists))),
        count(|r| matches!(r, Some(Status::Empty))),
    );
    failed
}

fn run(cli: Cli) -> Result<usize> {
    if let Some(workers) = cli.workers {
        rayon::ThreadPoolBuilder::new().num_threads(workers.max(1)).build_global()?;
    }
    let compress = !cli.no_compress;
    match cli.command {
        Command::Seg { input, output, images } => seg::run(&input, &output, &image::index(&images)?, compress),
        Command::Json { input, output, images } => json::run(&input, &output, &image::index(&images)?, compress),
        Command::Mongo { output, insecure_tls } => mongo::run(&output, compress, insecure_tls),
        Command::Merge { input, output, images } => merge::run(&input, &output, &image::index(&images)?, compress),
        Command::Rehash { ttl_dir, image_dir, dry_run, backup } => rehash::run(&ttl_dir, &image::index(&image_dir)?, dry_run, backup),
        Command::Hash { file } => {
            println!("{}", image::sha256_file(&file)?);
            Ok(0)
        }
    }
}

fn main() -> ExitCode {
    dotenvy::dotenv().ok();
    match run(Cli::parse()) {
        Ok(0) => ExitCode::SUCCESS,
        Ok(_) => ExitCode::FAILURE,
        Err(e) => {
            eprintln!("error: {e:#}");
            ExitCode::FAILURE
        }
    }
}

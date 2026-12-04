use crate::output::OUT;
use anyhow::{Context, anyhow, bail};
use crossbeam_channel::{Receiver, Sender, unbounded};
use dropbox_sdk::default_client::UserAuthDefaultClient;
use dropbox_sdk::files::{self, DownloadArg};
use std::fs::{self, File};
use std::io::{Read, Write};
use std::sync::Arc;
use std::thread::{self, JoinHandle};
use std::time::SystemTime;
use time::Duration;

pub struct Downloader {
    threads: Vec<JoinHandle<()>>,
}

pub struct DownloadRequest {
    pub paths_mtimes: Vec<(String, i64)>,
    pub rev: String,
    pub size: u64,
    pub content_hash: String,
}

pub struct DownloadResult {
    pub paths_mtimes: Vec<(String, i64)>,
    pub content_hash: String,
    pub result: anyhow::Result<()>,
}

impl Downloader {
    pub fn new(
        client: Arc<UserAuthDefaultClient>,
        parallel_downloads: usize,
    ) -> (Self, Sender<DownloadRequest>, Receiver<DownloadResult>) {
        let (jobs_tx, jobs_rx) = unbounded::<DownloadRequest>();
        let (results_tx, results_rx) = unbounded::<DownloadResult>();
        let mut threads = vec![];

        for _ in 0..parallel_downloads {
            let jobs_rx = jobs_rx.clone();
            let results_tx = results_tx.clone();
            let client = client.clone();
            threads.push(thread::spawn(move || {
                while let Ok(job) = jobs_rx.recv() {
                    let mut result = DownloadResult {
                        paths_mtimes: job.paths_mtimes.clone(),
                        content_hash: job.content_hash.clone(),
                        result: Ok(()),
                    };

                    if let Err(e) = download(
                        job.paths_mtimes.clone(),
                        job.rev.clone(),
                        job.size,
                        client.as_ref(),
                    ) {
                        result.result = Err(e).context(format!("failed to download {}", job.paths_mtimes[0].0));
                    }

                    results_tx.send(result).unwrap();
                }
            }));
        }

        (Self { threads }, jobs_tx, results_rx)
    }
}

fn download(
    paths_mtimes: Vec<(String, i64)>,
    rev: String,
    size: u64,
    client: &UserAuthDefaultClient,
) -> anyhow::Result<()> {
    let first_path = paths_mtimes[0].0.clone();
    OUT.get().unwrap().download_progress(&first_path, 0, size);

    let result = files::download(client, &DownloadArg::new(format!("rev:{rev}")), None, None)?;

    let mut src = result
        .body
        .ok_or_else(|| anyhow!("missing body in API download result"))?;
    let mut dest = crate::create_file(&first_path)?;

    // copy in chunks so we can update progress
    let mut written = 0u64;
    let mut buf = vec![0u8; 65536];
    loop {
        let r = src.read(&mut buf).context("failed to read")?;
        if r == 0 {
            break;
        }
        dest.write_all(&buf[0..r]).context("failed to write")?;
        written += r as u64;
        OUT.get().unwrap().download_progress(&first_path, written, size);
    }

    if written != size {
        bail!("written size ({written}) doesn't match expected size ({size})");
    }

    for (i, (path, mtime)) in paths_mtimes.into_iter().enumerate() {
        if i == 0 {
            dest.flush()?;
        } else {
            let local_path = crate::new_local_file_path(&path)?;
            debug!("copying {first_path:?} to {local_path:?}");
            dest = fs::copy(&first_path, &local_path)
                .and_then(|_size| File::open(&local_path))
                .with_context(|| format!("failed to copy {first_path:?} to {local_path:?}"))?;
        };

        dest.set_modified(SystemTime::UNIX_EPOCH + Duration::seconds(mtime))
            .with_context(|| format!("failed to set mtime on {path:?}"))?;
    }

    Ok(())
}

impl Drop for Downloader {
    fn drop(&mut self) {
        for handle in self.threads.drain(..) {
            handle.join().expect("downloader thread panicked");
        }
    }
}

//! Implements the interface to have `ginput` update its O2 global mean DMF file
use anyhow::Context;

use crate::{config::Config, downloading::ReqwestDownloader, jobs::GinputHandle};

/// Spawn a thread to run a `ginput` job to update the O2 global mean mole fraction file.
pub fn start_o2_update_job(config: Config) -> GinputHandle {
    tokio::spawn(async move { run_o2_update_job(config).await })
}

/// Execute the job to update the O2 global DMF file.
async fn run_o2_update_job(config: Config) -> anyhow::Result<()> {
    let url = url::Url::parse(&config.data.o2_file_source_url).with_context(|| {
        anyhow::anyhow!(
            "Could not parse configured O2 file URL ({})",
            config.data.o2_file_source_url
        )
    })?;
    let host = url.host_str().ok_or_else(|| {
        anyhow::anyhow!(
            "Could not find host in configured O2 file URL ({})",
            config.data.o2_file_source_url
        )
    })?;
    let downloader = ReqwestDownloader::new_netrc(host)?;
    downloader
        .download_one_file_to(&config.data.o2_file_source_url, &config.data.o2_file_path)
        .await
        .with_context(|| {
            anyhow::anyhow!(
                "Error occurrec while downloading O2 file from {} to {}",
                config.data.o2_file_source_url,
                config.data.o2_file_path.display()
            )
        })?;
    Ok(())
}

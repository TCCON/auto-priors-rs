//! Implements the interface to regenerate the `ginput` lookup tables
use crate::{
    config::{Config, GinputCfgKey},
    jobs::{get_runner_for_ginput, GinputHandle},
};

/// Spawn a thread to run a `ginput` job to regenerate its lookup tables.
pub fn start_lut_regen_job(ginput_key: GinputCfgKey, config: Config) -> GinputHandle {
    tokio::spawn(async move { run_lut_regen_job(ginput_key, config).await })
}

/// Execute the lookup table regeneration.
async fn run_lut_regen_job(ginput_key: GinputCfgKey, config: Config) -> anyhow::Result<()> {
    let ginput = config.execution.ginput.get(&ginput_key)
        .ok_or_else(|| anyhow::anyhow!("Ginput key '{ginput_key}', passed to regenerate LUTs, is not defined in the configuration"))?;
    let runner = get_runner_for_ginput(ginput);
    runner.run_lut_regen().await?;
    Ok(())
}

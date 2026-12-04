use std::path::PathBuf;

use clap::{Args, Subcommand};
use orm::{
    config::Config, jobs::JobProcKey, siteinfo::StdOutputStructure,
    stdsitejobs::swap_tarball_layout::update_tarball,
};

/// Repackage specific tarballs.
/// If looking to repack all tarballs for a standard site,
/// that command is under the std. sites CLI
#[derive(Debug, Args)]
pub struct RepackTarballsCli {
    #[clap(subcommand)]
    pub command: RepackTarballsActions,
}

#[derive(Debug, Subcommand)]
pub enum RepackTarballsActions {
    /// Repackage one or more existing tarballs, outputting to a new directory
    Repack(RepackCli),
}

#[derive(Debug, Args)]
pub struct RepackCli {
    /// The paths to the .tgz files to repackage
    tarballs: Vec<PathBuf>,

    /// Where to write the new .tgz files (required)
    #[clap(long, short = 'o')]
    output_dir: PathBuf,

    /// What structure to give the tarball (required)
    #[clap(long, short = 'n', value_enum)]
    new_layout: StdOutputStructure,
    // processing_key: JobProcKey,
}

/// CLI entry point to change the layout of specific tarball files to a new layout.
///
/// Note: changing a standard site's tarballs is done in [`crate::stdsites::change_tar_layout_cli`].
pub async fn repack_tarballs_cli(config: &Config, cli: RepackCli) -> anyhow::Result<()> {
    repack_tarballs(config, cli.tarballs, cli.output_dir, cli.new_layout).await
}

/// Change the layout of specific tarball files to a new layout.
///
/// Note: changing a standard site's tarballs is done in [`crate::stdsites::change_tar_layout_cli`].
async fn repack_tarballs(
    config: &Config,
    tarballs: Vec<PathBuf>,
    output_dir: PathBuf,
    new_layout: StdOutputStructure,
) -> anyhow::Result<()> {
    let mut nskipped = 0;
    let n = tarballs.len();
    for (ifile, tgz_in) in tarballs.into_iter().enumerate() {
        log::info!("Repacking {}/{n}", ifile + 1);
        let Some(name) = tgz_in.file_name() else {
            log::error!(
                "Could not get file name of input file {}, skipping repack",
                tgz_in.display()
            );
            nskipped += 1;
            continue;
        };
        let tgz_out = output_dir.join(name);

        if let Err(e) =
            update_tarball(config, &tgz_in, &tgz_out, new_layout, JobProcKey::Default).await
        {
            log::error!("Error occurred while repacking {}: {e}", tgz_in.display());
            nskipped += 1;
            continue;
        };
    }
    if nskipped > 0 {
        log::warn!("{nskipped}/{n} files were not processed, likely due to errors (see above)");
    }
    Ok(())
}

//! Implements the interface to call the `add-map` subcommand to `ginput`'s automation CLI.
use std::{
    collections::BTreeMap,
    path::{Path, PathBuf},
};

use anyhow::{Context, Ok};
use chrono::NaiveDate;
use itertools::Itertools;

use crate::{
    config::Config,
    jobs::{
        get_runner_for_date,
        ginput_output::{file_sets_under_dir, mod_file_in_tree, FileSet, PriorFileKind},
        GinputHandle, JobProcKey, MapFmt,
    },
};

/// The arguments to serialize to JSON when calling `ginput` to add MAP files.
pub(crate) type GinputAddMapsArgs = Vec<GinputAddMapsArgDict>;

/// The inner arguments for adding MAP files.
///
/// Since the `add-map` subcommand takes a list of dicts as its JSON,
/// this represent the inner dictionary.
#[derive(Debug, serde::Serialize)]
pub(crate) struct GinputAddMapsArgDict {
    /// Pairs of `.mod` and `.vmr` files to add `.map` or `.map.nc` files for
    mod_vmr_files: Vec<ModVmrPair>,

    /// Directory to write the `.map` and/or `.map.nc` files into.
    output_dir: PathBuf,

    /// Two-character abbreviation for the site for which the `.map`/`.map.nc`
    /// files are being added.
    site_abbrev: String,

    /// Which format(s) of MAP files to produce.
    map_file_format: MapFmt,

    /// Whether `ginput` should create the output directory (and its parents)
    /// if they are missing.
    mkdirs: bool,
}

/// Represents a single pair of `.mod` and `.vmr` files to which MAP files are added.
#[derive(Debug, serde::Serialize)]
struct ModVmrPair {
    #[serde(rename = "mod")]
    mod_file: PathBuf,
    #[serde(rename = "vmr")]
    vmr_file: PathBuf,
}

/// Spawn a thread to run `ginput` to create the MAP files.
pub fn start_add_map_job(
    data_path: PathBuf,
    expected_file_kinds: Vec<PriorFileKind>,
    site_abbrev: String,
    processing_key: JobProcKey,
    date: Option<NaiveDate>,
    config: Config,
) -> GinputHandle {
    tokio::spawn(async move {
        run_add_map_job(
            data_path,
            expected_file_kinds,
            site_abbrev,
            processing_key,
            date,
            config,
        )
        .await
    })
}

/// Execute the work to add MAP files.
async fn run_add_map_job(
    data_path: PathBuf,
    expected_file_kinds: Vec<PriorFileKind>,
    site_abbrev: String,
    processing_key: JobProcKey,
    date: Option<NaiveDate>,
    config: Config,
) -> anyhow::Result<()> {
    let opt_args = make_args_from_data_path(&data_path, &expected_file_kinds, site_abbrev)?;
    let Some(ginput_args) = opt_args else {
        log::info!(
            "No .map or .map.nc files need to be added under {}",
            data_path.display()
        );
        return Ok(());
    };

    let runner = get_runner_for_date(date, &processing_key, &config).with_context(|| {
        format!(
            "error getting runner for add-map job acting on {}",
            data_path.display()
        )
    })?;
    runner.run_add_maps(&ginput_args, &data_path).await?;

    Ok(())
}

/// Given `data_path` which contains `.mod` and `.vmr` files, generate the arguments
/// to make `.map` and/or `.map.nc` files.
fn make_args_from_data_path(
    data_path: &Path,
    expected_file_kinds: &[PriorFileKind],
    site_abbrev: String,
) -> anyhow::Result<Option<GinputAddMapsArgs>> {
    let file_sets = file_sets_under_dir(data_path).with_context(|| {
        format!(
            "error while gathering existing data file under {} for an add-map job",
            data_path.display()
        )
    })?;
    make_args_from_file_sets(file_sets.into_iter(), expected_file_kinds, site_abbrev)
}

/// Given an iterator of [`FileSet`]s, generate the arguments
/// to make `.map` and/or `.map.nc` files.
fn make_args_from_file_sets(
    file_sets: impl Iterator<Item = FileSet>,
    expected_file_kinds: &[PriorFileKind],
    site_abbrev: String,
) -> anyhow::Result<Option<GinputAddMapsArgs>> {
    let need_txt_map = expected_file_kinds.contains(&PriorFileKind::MapTxt);
    let need_nc_map = expected_file_kinds.contains(&PriorFileKind::MapNc);

    let mut args_by_output_dir: BTreeMap<PathBuf, GinputAddMapsArgDict> = BTreeMap::new();

    for set in file_sets {
        let mut add_set = false;
        let mut missing_txt_map = false;
        let mut missing_nc_map = false;

        if need_txt_map && set.map_txt_file.is_none() {
            missing_txt_map = true;
            add_set = true;
        }
        if need_nc_map && set.map_nc_file.is_none() {
            missing_nc_map = true;
            add_set = true;
        }

        if add_set {
            let output_dir = infer_map_output_dir(&set.mod_file)?;
            let entry = args_by_output_dir
                .entry(output_dir.clone())
                .or_insert_with(|| GinputAddMapsArgDict {
                    mod_vmr_files: vec![],
                    output_dir,
                    site_abbrev: site_abbrev.clone(),
                    map_file_format: MapFmt::None,
                    mkdirs: true,
                });
            entry.mod_vmr_files.push(ModVmrPair {
                mod_file: set.mod_file,
                vmr_file: set.vmr_file,
            });
            entry.map_file_format =
                update_map_fmt(entry.map_file_format, missing_txt_map, missing_nc_map);
        }
    }

    if args_by_output_dir.is_empty() {
        Ok(None)
    } else {
        Ok(Some(args_by_output_dir.into_values().collect_vec()))
    }
}

/// Figure out what directory a `.map`/`.map.nc` file should be written to
/// given the `.mod` file it will be produced from.
fn infer_map_output_dir(mod_file: &Path) -> anyhow::Result<PathBuf> {
    if mod_file_in_tree(mod_file) {
        // .mod file is under $met/$site/vertical, map files should go in $met/$site/maps-vertical
        let mod_file = mod_file.canonicalize()?;
        let site_dir = mod_file.ancestors().nth(2)
        .ok_or_else(|| anyhow::anyhow!(".mod file at {} looked like it was in a tree output, but did not have a parent two levels up", mod_file.display()))?;
        // Both the MapNc and MapTxt types use the same subdir
        Ok(site_dir.join(PriorFileKind::MapTxt.tree_subdir()))
    } else {
        // .mod file is not under $met/$site/vertical, assume we can just put .map/.map.nc files in
        // the same directory
        let map_dir = mod_file.parent().ok_or_else(|| {
            anyhow::anyhow!(
                ".mod file at {} did not have a parent directory",
                mod_file.display()
            )
        })?;
        Ok(map_dir.to_path_buf())
    }
}

/// Set the [`MapFmt`] to pass to `ginput` based on the current argument
/// and whether we are missing a `.map` or `.map.nc` file.
fn update_map_fmt(curr_fmt: MapFmt, missing_txt_map: bool, missing_nc_map: bool) -> MapFmt {
    match (curr_fmt, missing_txt_map, missing_nc_map) {
        // If we're missing both formats, we need to produce both
        (_, true, true) => MapFmt::TextAndNetCDF,

        // If we weren't producing any .maps yet, set to whatever's missing.
        (MapFmt::None, true, false) => MapFmt::Text,
        (MapFmt::None, false, true) => MapFmt::NetCDF,
        (MapFmt::None, false, false) => MapFmt::None,

        // If we're only producing one format, see if we need to add the other
        (MapFmt::Text, _, false) => MapFmt::Text,
        (MapFmt::Text, _, true) => MapFmt::TextAndNetCDF,
        (MapFmt::NetCDF, true, _) => MapFmt::TextAndNetCDF,
        (MapFmt::NetCDF, false, _) => MapFmt::NetCDF,

        // If we're already producing both formats, there's nothing to add.
        (MapFmt::TextAndNetCDF, _, _) => MapFmt::TextAndNetCDF,
    }
}

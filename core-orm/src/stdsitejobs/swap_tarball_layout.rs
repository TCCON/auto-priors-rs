//! Convert existing standard site tarballs between the two tarball structures, flat and tree.
use std::path::{Path, PathBuf};

use anyhow::Context;

use crate::{
    config::Config,
    jobs::{call_ginput_add_map::start_add_map_job, ginput_output::ExtractedTarball, JobProcKey},
    siteinfo::{self, StdOutputStructure},
    stdsitejobs::StdSiteJob,
    utils::path_to_archive_relative,
    PoolWrapper,
};

/// Convert `tgz_in` to `new_layout` and write the updated file at `tgz_out`.
/// `tgz_in` and `tgz_out` can be the same path. `processing_key` determines
/// which `ginput` instance is used to add `.map` or `.map.nc` files (if needed);
/// if it is [`JobProcKey::Default`], the the default ginput instance for the file's
/// date is used.
pub async fn update_tarball(
    config: &Config,
    tgz_in: &Path,
    tgz_out: &Path,
    new_layout: StdOutputStructure,
    processing_key: JobProcKey,
) -> anyhow::Result<()> {
    let work_dir = tempfile::TempDir::with_prefix("auto-mod-rs-repack")?;
    let work_path = work_dir.path();
    let extracted_tree = ExtractedTarball::extract(tgz_in, work_path.to_path_buf())?;

    // This will figure out if any map files need added and only execute ginput if so
    start_add_map_job(
        work_path.to_path_buf(),
        new_layout.included_files().to_vec(),
        extracted_tree.site_id.clone(),
        processing_key,
        Some(extracted_tree.date),
        config.to_owned(),
    )
    .await
    .with_context(|| format!("error starting add-map job for {}", tgz_in.display()))?
    .with_context(|| format!("error executing add-map job for {}", tgz_in.display()))?;

    new_layout
        .make_std_site_tarball_from_tree(tgz_out, &extracted_tree.site_id, &extracted_tree)
        .with_context(|| {
            format!(
                "error occurred writing updated tarball {}",
                tgz_out.display()
            )
        })?;

    Ok(())
}

/// Update all tarballs for the given standard site to the new layout, and change the
/// target layout in the database.
///
/// This allows us to update the tarballs for a given standard site without needing
/// to rerun `ginput` from scratch for the full record. Since `.map` and `.map.nc`
/// files are quick to produce compared to the `.mod` and `.vmr` files, this is
/// much more efficient.
///
/// Note that:
///
/// - If `new_layout` matches the existing layout defined in the database for
///   that site, this function returns without doing any work.
/// - This does all the work to switch the tarballs in a temporary working
///   directory and only overwrites the existing files once all the files
///   converted successfully. Updating the database is the last step, only
///   done if everything else completed successfully.
/// - If something goes wrong or if `keep_work_dir = true`, this working directory
///   is not deleted so you can investigate the issue.
/// - If `processing_key = JobProcKey::Default`, the default `ginput` instance
///   for each files' date is used to add `.map`/`.map.nc` files. Otherwise,
///   the specified `ginput` instance is used.
pub async fn change_std_site_tar_layout(
    pool: &PoolWrapper,
    config: &Config,
    site_id: &str,
    new_layout: StdOutputStructure,
    backup_in: Option<&Path>,
    processing_key: JobProcKey,
    keep_work_dir: bool,
    force_conversion: bool,
) -> anyhow::Result<()> {
    // Order of operations:
    //  0. make sure that we actually need to do something,
    //  1. find all tarballs for the given site from the DB,
    //  2. update all tarballs to the new layout,
    //  3. backup existing tarballs if requested,
    //  4. replace current tarballs, and
    //  5. update the layout in the StdSiteList table.
    //
    // Note that the v_StdSiteJob view contains the layout, but only as a view into StdSiteList - it is not actually
    // defined per file.
    let mut conn = pool
        .get_connection()
        .await
        .with_context(|| "failed to get DB connection to look up standard site tarballs")?;
    let mut site = siteinfo::StdSite::get_by_site_id(&mut conn, site_id)
        .await
        .with_context(|| {
            format!("error occurred getting the standard site information for site '{site_id}'")
        })?
        .ok_or_else(|| {
            anyhow::anyhow!("Could not find standard site entry for site ID '{site_id}'")
        })?;

    if site.output_structure == new_layout {
        if force_conversion {
            log::info!("Site '{site_id}' is already in layout {new_layout}, but proceeding because force_conversion = {force_conversion}");
        } else {
            log::info!("Site '{site_id}' is already in layout {new_layout}, nothing to do");
            return Ok(());
        }
    }

    let site_jobs = StdSiteJob::get_std_jobs_for_site(&mut conn, site_id)
        .await
        .with_context(|| {
            format!("error while getting existing std. site job rows for '{site_id}'")
        })?;

    // The next part might take awhile; free the DB connection and get a new one later.
    // This way we don't have to worry about the connection becoming stale.
    drop(conn);

    let mut working_dir = tempfile::Builder::new()
        .prefix(&format!("auto-mod-rs-{site_id}-repack"))
        .disable_cleanup(true) // reenabled later if everything succeeds
        .tempdir()
        .with_context(|| format!("error creating working directory for {site_id} repacking"))?;

    let orig_to_new = update_std_site_tarballs(
        config,
        &site_jobs,
        working_dir.path(),
        new_layout,
        processing_key,
    )
    .await
    .with_context(|| format!("error occurred while updating {site_id} tarballs"))?;

    if let Some(backup_path) = backup_in {
        backup_tarballs(&site_jobs, backup_path)
            .with_context(|| format!("error occurred while backing up {site_id} tarballs"))?;
    }

    let mut n_error = 0;
    for (orig_path, updated_path) in orig_to_new {
        if let Err(e) = std::fs::copy(&updated_path, orig_path) {
            log::error!(
                "Failed to overwrite {} with the updated file!!! (Error was: {e})",
                orig_path.display()
            );
            n_error += 1;
        }
    }
    if n_error > 0 {
        log::error!("{n_error} files failed to copy !!!")
    }

    if keep_work_dir {
        log::info!(
            "Left working directory ({}) in place as keep_work_dir = {keep_work_dir}",
            working_dir.path().display()
        );
    } else if n_error > 0 {
        log::warn!("Left working directory ({}) in place as there were errors copying tarballs back into the production directory", working_dir.path().display());
    } else {
        working_dir.disable_cleanup(false);
    }

    let mut conn = pool
        .get_connection()
        .await
        .context("error getting DB connection to update standard site tarball type")?;
    site.set_output_structure(&mut conn, new_layout)
        .await
        .with_context(|| {
            format!("error occurred updating the standard site database entry for {site_id}")
        })?;

    log::info!("Finished conversion of {site_id} into {new_layout} format");

    Ok(())
}

/// Helper function that converts all tarballs associated with the `site_jobs` to
/// `new_layout` under `working_path`. The files will have their whole path
/// appended under `working_path` (not just the file name). Thus, if the tarballs
/// give absolute paths, the entire absolute path is appended to `working_path`.
async fn update_std_site_tarballs<'j>(
    config: &Config,
    site_jobs: &'j [StdSiteJob],
    working_path: &Path,
    new_layout: StdOutputStructure,
    processing_key: JobProcKey,
) -> anyhow::Result<Vec<(&'j Path, PathBuf)>> {
    let n_total = site_jobs.len();
    let mut n_no_tgz = 0;
    let mut orig_to_new = vec![];
    for (ijob, job) in site_jobs.iter().enumerate() {
        let Some(orig_tgz) = job.tarfile.as_deref() else {
            n_no_tgz += 1;
            continue;
        };

        let rel_path = path_to_archive_relative(orig_tgz).with_context(|| {
            format!(
                "error occurred making {} into a relative path",
                orig_tgz.display()
            )
        })?;
        let new_tgz = working_path.join(&rel_path);
        let parent = new_tgz.parent().ok_or_else(|| {
            anyhow::anyhow!(
                "could not get parent of new .tgz file, {}",
                new_tgz.display()
            )
        })?;
        if !parent.exists() {
            std::fs::create_dir_all(parent).with_context(|| {
                format!(
                    "error occurred creating {} to write new .tgz into",
                    parent.display()
                )
            })?;
        }
        update_tarball(
            config,
            &orig_tgz,
            &new_tgz,
            new_layout,
            processing_key.clone(),
        )
        .await
        .with_context(|| format!("error occurred updating {}", orig_tgz.display()))?;

        orig_to_new.push((orig_tgz, new_tgz));
        log::info!("Updated {} ({}/{n_total})", orig_tgz.display(), ijob + 1);
    }

    if n_no_tgz > 0 {
        log::warn!("{n_no_tgz} jobs did not have a tarball to convert; this likely means that these jobs just have not been packaged yet");
    }

    Ok(orig_to_new)
}

/// Create a backup of the tarballs for `site_jobs` under `backup_path`.
/// The backups will have their whole path appended under `working_path`
/// (not just the file name). Thus, if the tarballs give absolute paths,
/// the entire absolute path is appended to `backup_path`.
fn backup_tarballs(site_jobs: &[StdSiteJob], backup_path: &Path) -> anyhow::Result<()> {
    let mut n_backed_up = 0;
    for job in site_jobs.iter() {
        let Some(orig_tgz) = job.tarfile.as_deref() else {
            continue;
        };

        let rel_path = path_to_archive_relative(orig_tgz)
            .with_context(|| format!("unable to make path {} relative", orig_tgz.display()))?;
        let bckp_tgz = backup_path.join(rel_path);
        let parent = bckp_tgz.parent().ok_or_else(|| {
            anyhow::anyhow!(
                "could not get parent directory of intended backup file, {}",
                bckp_tgz.display()
            )
        })?;
        if !parent.exists() {
            std::fs::create_dir_all(parent).with_context(|| {
                format!(
                    "error occurred creating parent directory {} during .tgz backup",
                    parent.display()
                )
            })?;
        }
        std::fs::copy(orig_tgz, &bckp_tgz)
            .with_context(|| format!("error making a backup of {}", orig_tgz.display()))?;
        n_backed_up += 1;
    }
    log::info!(
        "{n_backed_up} tgz files backed up under {}",
        backup_path.display()
    );
    Ok(())
}

#[cfg(test)]
mod tests {
    use std::{
        collections::{BTreeMap, BTreeSet},
        path::PathBuf,
    };

    use itertools::Itertools;

    use chrono::NaiveDate;

    use super::*;
    use crate::{
        config::{GinputConfig, ProcCfgKey},
        siteinfo::SiteType,
        stdsitejobs::StdSiteJobState,
        test_utils::{
            get_workspace_testing_dir, init_logging, make_dummy_config, open_test_database,
            test_data_orm_tarball_path, TestDb, TestRootDir,
        },
        MySqlConn, PoolWrapper,
    };

    // Tests for repacking between flat and tree layouts. The first group covers conversions where
    // the target layout's map files (if any) are already in the source tarball, so ginput is not
    // needed. The second group (at the end, ignored by default) covers conversions that need
    // ginput to generate .map or .map.nc files that are not in the source.

    /// Read all regular files in a tarball into a map of path (with any leading "./" removed)
    /// to file contents.
    fn read_tarball_files(tarball: &Path) -> FilesByPath {
        let file = std::fs::File::open(tarball).unwrap();
        let mut archive = tar::Archive::new(flate2::read::GzDecoder::new(file));
        archive
            .entries()
            .unwrap()
            .map(|e| e.unwrap())
            .filter(|e| e.header().entry_type().is_file())
            .map(|mut e| {
                let path = e.path().unwrap().into_owned();
                let path = path.strip_prefix(".").unwrap_or(&path).to_path_buf();
                let mut data = Vec::new();
                std::io::Read::read_to_end(&mut e, &mut data).unwrap();
                (path, data)
            })
            .collect()
    }

    fn file_name(p: &Path) -> &str {
        p.file_name().unwrap().to_str().unwrap()
    }

    type FilesByName = BTreeMap<String, Vec<u8>>;
    type FilesByPath = BTreeMap<PathBuf, Vec<u8>>;

    /// Whether a file with this name should be in a tarball with the `layout` structure.
    /// Files that are not maps (.mod, .vmr) are always kept.
    fn layout_keeps_file(layout: StdOutputStructure, name: &str) -> bool {
        if name.ends_with(".map.nc") {
            match layout {
                StdOutputStructure::FlatModVmr
                | StdOutputStructure::FlatAll
                | StdOutputStructure::TreeModVmr
                | StdOutputStructure::TreeAll => false,
                StdOutputStructure::FlatAllMapNc | StdOutputStructure::TreeAllMapNc => true,
            }
        } else if name.ends_with(".map") {
            match layout {
                StdOutputStructure::FlatModVmr
                | StdOutputStructure::FlatAllMapNc
                | StdOutputStructure::TreeModVmr
                | StdOutputStructure::TreeAllMapNc => false,
                StdOutputStructure::FlatAll | StdOutputStructure::TreeAll => true,
            }
        } else {
            true
        }
    }

    /// Copy the test tarball `src_name` to a temporary directory as
    /// `{site_id}_ggg_inputs_20250724.tgz` (since flat -> tree takes the site ID from the
    /// file name), repack it to `new_layout`, and return the temporary directory (to keep it
    /// alive), the source tarball's files keyed by file name, and the output tarball's files
    /// keyed by path.
    async fn repack_test_tarball(
        src_name: &str,
        site_id: &str,
        new_layout: StdOutputStructure,
    ) -> (tempfile::TempDir, FilesByName, FilesByPath) {
        let config =
            make_dummy_config(PathBuf::from(".")).expect("Failed to make test configuration");

        let tmp = tempfile::TempDir::with_prefix("test-repack").unwrap();
        let tgz_in = tmp
            .path()
            .join(format!("{site_id}_ggg_inputs_20250724.tgz"));
        let tgz_out = tmp
            .path()
            .join("out")
            .join(format!("{site_id}_ggg_inputs_20250724.tgz"));
        std::fs::create_dir(tgz_out.parent().unwrap()).unwrap();
        std::fs::copy(test_data_orm_tarball_path(src_name), &tgz_in).unwrap();

        let processing_key = JobProcKey::Default;
        update_tarball(&config, &tgz_in, &tgz_out, new_layout, processing_key)
            .await
            .unwrap();
        assert!(
            tgz_out.exists(),
            "{src_name}: output tarball was not created"
        );

        let src_files = read_tarball_files(&tgz_in)
            .into_iter()
            .map(|(p, data)| (file_name(&p).to_string(), data))
            .collect();
        let out_files = read_tarball_files(&tgz_out);

        assert_eq!(
            StdOutputStructure::from_tarball(&tgz_out).unwrap(),
            new_layout,
            "{src_name}: output tarball does not have the requested layout"
        );
        (tmp, src_files, out_files)
    }

    /// Check that the output tarball has exactly the source files that `new_layout` keeps,
    /// with unchanged contents.
    fn check_repacked_files(
        src_name: &str,
        new_layout: StdOutputStructure,
        src_files: &FilesByName,
        out_files: &FilesByPath,
    ) {
        let expected_names: BTreeSet<&str> = src_files
            .keys()
            .map(|n| n.as_str())
            .filter(|n| layout_keeps_file(new_layout, n))
            .collect();
        let out_names: BTreeSet<&str> = out_files.keys().map(|p| file_name(p)).collect();
        assert_eq!(
            out_names.len(),
            out_files.len(),
            "{src_name} -> {new_layout}: output has duplicate file names"
        );
        assert_eq!(
            out_names, expected_names,
            "{src_name} -> {new_layout}: wrong set of files in output"
        );

        for (path, data) in out_files {
            assert!(
                src_files.get(file_name(path)) == Some(data),
                "{src_name} -> {new_layout}: contents of {} changed",
                path.display()
            );
        }
    }

    async fn check_tree_to_flat(src_name: &str, new_layout: StdOutputStructure) {
        let (_tmp, src_files, out_files) = repack_test_tarball(src_name, "xx", new_layout).await;
        check_repacked_files(src_name, new_layout, &src_files, &out_files);
        check_flat_paths(&format!("{src_name} -> {new_layout}"), &out_files);
    }

    /// The test .mod files do not have the "GEOS source : Met3d : ..." header lines that the met
    /// type is inferred from, so flat -> tree should fall back on "fpit". If the test tarballs are
    /// updated to include those lines, this will need to change.
    const EXPECTED_TREE_MET: &str = "fpit";

    async fn check_flat_to_tree(src_name: &str, new_layout: StdOutputStructure) {
        let site_id = "ci";
        let (_tmp, src_files, out_files) = repack_test_tarball(src_name, site_id, new_layout).await;
        check_repacked_files(src_name, new_layout, &src_files, &out_files);
        check_no_met_header_lines(src_name, &src_files);
        check_tree_paths(
            &format!("{src_name} -> {new_layout}"),
            &out_files,
            site_id,
            EXPECTED_TREE_MET,
        );
    }

    /// Check that `EXPECTED_TREE_MET` is still the right fallback for the .mod files in a source
    /// tarball (see its docs).
    fn check_no_met_header_lines(src_name: &str, src_files: &FilesByName) {
        for (name, data) in src_files.iter().filter(|(n, _)| n.ends_with(".mod")) {
            assert!(
                !String::from_utf8_lossy(data).contains(" : Met3d : "),
                "{src_name}: {name} has a met header line; update EXPECTED_TREE_MET"
            );
        }
    }

    /// Check that every file in a flat tarball is at the top level.
    fn check_flat_paths(context: &str, out_files: &FilesByPath) {
        for path in out_files.keys() {
            assert_eq!(
                path.components().count(),
                1,
                "{context}: {} is not at the top level",
                path.display()
            );
        }
    }

    /// Check that every file in a tree tarball is at `job*/{met}/{site_id}/{subdir}/{file name}`,
    /// with the subdirectory matching the file type and a single job directory.
    fn check_tree_paths(context: &str, out_files: &FilesByPath, site_id: &str, met: &str) {
        let mut job_dirs = BTreeSet::new();
        for path in out_files.keys() {
            let parts: Vec<&str> = path.iter().map(|c| c.to_str().unwrap()).collect();
            let [job, this_met, site, subdir, name] = parts[..] else {
                panic!(
                    "{context}: {} does not have the job/met/site/subdir/file structure",
                    path.display()
                );
            };
            assert!(job.starts_with("job"), "{context}: {}", path.display());
            job_dirs.insert(job);
            assert_eq!(this_met, met, "{context}: {}", path.display());
            assert_eq!(site, site_id, "{context}: {}", path.display());
            let expected_subdir = if name.ends_with(".mod") {
                "vertical"
            } else if name.ends_with(".vmr") {
                "vmrs-vertical"
            } else {
                "maps-vertical"
            };
            assert_eq!(
                subdir,
                expected_subdir,
                "{context}: {} is in the wrong subdirectory",
                path.display()
            );
        }
        assert_eq!(
            job_dirs.len(),
            1,
            "{context}: expected one job directory, got {job_dirs:?}"
        );
    }

    #[tokio::test]
    async fn test_repack_tree_no_map_to_flat_mod_vmr() {
        check_tree_to_flat("tree_no_map.tgz", StdOutputStructure::FlatModVmr).await;
    }

    #[tokio::test]
    async fn test_repack_tree_txt_map_to_flat_all() {
        check_tree_to_flat("ua_ggg_inputs_20250724.tgz", StdOutputStructure::FlatAll).await;
    }

    #[tokio::test]
    async fn test_repack_tree_txt_map_to_flat_mod_vmr_drops_map() {
        check_tree_to_flat("ua_ggg_inputs_20250724.tgz", StdOutputStructure::FlatModVmr).await;
    }

    #[tokio::test]
    async fn test_repack_tree_nc_map_to_flat_nc_map() {
        check_tree_to_flat("tree_nc_map.tgz", StdOutputStructure::FlatAllMapNc).await;
    }

    #[tokio::test]
    async fn test_repack_tree_nc_map_to_flat_mod_vmr_drops_map() {
        check_tree_to_flat("tree_nc_map.tgz", StdOutputStructure::FlatModVmr).await;
    }

    #[tokio::test]
    async fn test_repack_flat_no_map_to_tree_mod_vmr() {
        check_flat_to_tree("ci_ggg_inputs_20250724.tgz", StdOutputStructure::TreeModVmr).await;
    }

    #[tokio::test]
    async fn test_repack_flat_txt_map_to_tree_all() {
        check_flat_to_tree("flat_txt_map.tgz", StdOutputStructure::TreeAll).await;
    }

    #[tokio::test]
    async fn test_repack_flat_txt_map_to_tree_mod_vmr_drops_map() {
        check_flat_to_tree("flat_txt_map.tgz", StdOutputStructure::TreeModVmr).await;
    }

    #[tokio::test]
    async fn test_repack_flat_nc_map_to_tree_nc_map() {
        check_flat_to_tree("flat_nc_map.tgz", StdOutputStructure::TreeAllMapNc).await;
    }

    #[tokio::test]
    async fn test_repack_flat_nc_map_to_tree_mod_vmr_drops_map() {
        check_flat_to_tree("flat_nc_map.tgz", StdOutputStructure::TreeModVmr).await;
    }

    // ---------------------------------------------------------------------------------------
    // Conversions that need ginput to generate .map or .map.nc files missing from the source.
    // These use the ginput installation set up for the service's ginput tests (see
    // testing/ginput-tests/setup.md), so they are ignored unless the `ginput-tests` feature is
    // enabled. Run them with:
    //
    //   cargo test -p tccon_priors_orm --features ginput-tests --lib swap_tarball_layout
    //
    // Set PRIORS_TEST_FILE_ROOT to keep the input and output tarballs for inspection.
    // ---------------------------------------------------------------------------------------

    /// Make a test configuration whose ginput entries all call the ginput installation in
    /// `testing/ginput-tests/py-ginput`.
    fn make_ginput_test_config(scratch_root: PathBuf) -> Config {
        let run_ginput = get_workspace_testing_dir()
            .join("ginput-tests")
            .join("py-ginput")
            .join("run_ginput.py");
        assert!(
            run_ginput.is_file(),
            "{} does not exist; see testing/ginput-tests/setup.md",
            run_ginput.display()
        );

        let mut config =
            make_dummy_config(scratch_root).expect("Failed to make test configuration");
        for ginput in config.execution.ginput.values_mut() {
            match ginput {
                GinputConfig::Script { entry_point_path } => {
                    *entry_point_path = run_ginput.clone();
                }
            }
        }
        config
    }

    /// The map file extensions a tarball with the `layout` structure should contain. Written out
    /// here rather than using `StdOutputStructure::included_files` so the tests do not depend on it.
    fn expected_map_exts(layout: StdOutputStructure) -> &'static [&'static str] {
        match layout {
            StdOutputStructure::FlatModVmr | StdOutputStructure::TreeModVmr => &[],
            StdOutputStructure::FlatAll | StdOutputStructure::TreeAll => &["map"],
            StdOutputStructure::FlatAllMapNc | StdOutputStructure::TreeAllMapNc => &["map.nc"],
        }
    }

    /// The name ginput gives a map file with extension `ext` generated for `mod_name`, e.g.
    /// `FPIT_2025072400Z_34N_118W.mod` -> `ci_34N_118W_2025072400Z.map`.
    fn expected_map_name(mod_name: &str, site_id: &str, ext: &str) -> String {
        let stem = mod_name.strip_suffix(".mod").unwrap();
        let (lon, lat, datetime, _) = stem.rsplitn(4, '_').collect_tuple().unwrap();
        format!("{site_id}_{lat}_{lon}_{datetime}.{ext}")
    }

    /// Check that a map file generated by ginput looks like a real one: netCDF (HDF5) for
    /// .map.nc, and text starting with the GGG "number of header lines, number of columns" line
    /// for .map.
    fn check_generated_map(context: &str, name: &str, data: &[u8]) {
        assert!(!data.is_empty(), "{context}: generated {name} is empty");
        if name.ends_with(".map.nc") {
            assert!(
                data.starts_with(b"\x89HDF\r\n\x1a\n"),
                "{context}: generated {name} is not a netCDF4/HDF5 file"
            );
        } else {
            let text = std::str::from_utf8(data)
                .unwrap_or_else(|e| panic!("{context}: generated {name} is not text: {e}"));
            let first_line = text.lines().next().unwrap_or("");
            let counts: Vec<_> = first_line
                .split_whitespace()
                .map(|v| v.parse::<usize>())
                .collect();
            assert!(
                counts.len() == 2 && counts.iter().all(|c| c.is_ok()),
                "{context}: generated {name} does not start with a header/column count line \
                 (first line = {first_line:?})"
            );
        }
    }

    /// Repack `src_name` (renamed to `{site_id}_ggg_inputs_20250724.tgz`) to `new_layout`, which
    /// needs map files that are not all in the source, and check that:
    ///
    /// - the output has the requested layout,
    /// - every source file the layout keeps is in the output, unchanged,
    /// - a map file of each kind the layout needs was generated for every .mod file that did not
    ///   already have one, and looks like a real map file,
    /// - map files the layout does not keep are not in the output, and
    /// - the files are laid out correctly for the layout.
    ///
    /// `site_id` must match the site ID in the source tarball's map file names (if any), since
    /// ginput uses it to name the generated map files.
    ///
    /// The source tarball is copied to `input/` and the repacked one written to `output/` under a
    /// [`TestRootDir`], so setting `PRIORS_TEST_FILE_ROOT` keeps both for inspection.
    async fn check_repack_with_ginput(
        src_name: &str,
        site_id: &str,
        new_layout: StdOutputStructure,
    ) {
        init_logging();
        let context = format!("{src_name} -> {new_layout}");
        let test_dir = TestRootDir::new(&format!(
            "repack-ginput-{}-to-{new_layout}",
            src_name.trim_end_matches(".tgz")
        ))
        .expect("Should be able to create the test directory");
        let config = make_ginput_test_config(test_dir.path().join("scratch"));

        let tgz_name = format!("{site_id}_ggg_inputs_20250724.tgz");
        let in_dir = test_dir.path().join("input");
        let out_dir = test_dir.path().join("output");
        std::fs::create_dir_all(&in_dir).unwrap();
        std::fs::create_dir_all(&out_dir).unwrap();
        let tgz_in = in_dir.join(&tgz_name);
        let tgz_out = out_dir.join(&tgz_name);
        std::fs::copy(test_data_orm_tarball_path(src_name), &tgz_in).unwrap();
        // With a persistent test directory, don't let output from a previous run pass the test.
        if tgz_out.exists() {
            std::fs::remove_file(&tgz_out).unwrap();
        }

        update_tarball(&config, &tgz_in, &tgz_out, new_layout, JobProcKey::Default)
            .await
            .unwrap_or_else(|e| panic!("{context}: repacking failed: {e:?}"));
        assert!(
            tgz_out.exists(),
            "{context}: output tarball was not created"
        );
        assert_eq!(
            StdOutputStructure::from_tarball(&tgz_out).unwrap(),
            new_layout,
            "{context}: output tarball does not have the requested layout"
        );

        let src_by_path = read_tarball_files(&tgz_in);
        // A tree source keeps its met directory; a flat one falls back on EXPECTED_TREE_MET.
        let met = tree_met_from_source(&src_by_path).unwrap_or_else(|| {
            check_no_met_header_lines(src_name, &files_by_name(&src_by_path));
            EXPECTED_TREE_MET.to_string()
        });
        check_converted_tarball(
            &context,
            &src_by_path,
            &read_tarball_files(&tgz_out),
            site_id,
            new_layout,
            &met,
        );
    }

    fn files_by_name(files: &FilesByPath) -> FilesByName {
        files
            .iter()
            .map(|(p, data)| (file_name(p).to_string(), data.clone()))
            .collect()
    }

    /// The met directory of a tree tarball's .mod files (`job*/{met}/{site}/vertical/*.mod`), or
    /// `None` if the tarball is flat.
    fn tree_met_from_source(src_by_path: &FilesByPath) -> Option<String> {
        src_by_path
            .keys()
            .find(|p| file_name(p).ends_with(".mod"))
            .and_then(|p| {
                let parts: Vec<_> = p.iter().collect();
                (parts.len() >= 4).then(|| parts[parts.len() - 4].to_str().unwrap().to_string())
            })
    }

    /// Check a tarball converted to `new_layout`, which needs map files that are not all in the
    /// source (`src_by_path`), against the source:
    ///
    /// - every source file the layout keeps is in the output, unchanged,
    /// - a map file of each kind the layout needs was generated for every .mod file that did not
    ///   already have one, and looks like a real map file,
    /// - map files the layout does not keep are not in the output, and
    /// - the files are laid out correctly for the layout, with `tree_met` as the met directory
    ///   for tree layouts.
    ///
    /// `site_id` must match the site ID ginput was given, since it uses it to name the generated
    /// map files.
    fn check_converted_tarball(
        context: &str,
        src_by_path: &FilesByPath,
        out_files: &FilesByPath,
        site_id: &str,
        new_layout: StdOutputStructure,
        tree_met: &str,
    ) {
        let src_files = files_by_name(src_by_path);
        let mut out_by_name = FilesByName::new();
        for (path, data) in out_files {
            let prev = out_by_name.insert(file_name(path).to_string(), data.clone());
            assert!(
                prev.is_none(),
                "{context}: output has more than one {}",
                file_name(path)
            );
        }

        // Every source file the layout keeps should be in the output, unchanged...
        let mut expected_names: BTreeSet<String> = src_files
            .keys()
            .filter(|n| layout_keeps_file(new_layout, n))
            .cloned()
            .collect();
        for name in &expected_names {
            assert!(
                out_by_name.get(name) == src_files.get(name),
                "{context}: {name} is missing from the output or its contents changed"
            );
        }

        // ...plus a generated map file of each needed kind for each .mod file without one.
        let mod_names: Vec<&String> = src_files.keys().filter(|n| n.ends_with(".mod")).collect();
        assert!(!mod_names.is_empty(), "{context}: source has no .mod files");
        let generated: Vec<String> = expected_map_exts(new_layout)
            .iter()
            .flat_map(|ext| {
                mod_names
                    .iter()
                    .map(move |m| expected_map_name(m, site_id, ext))
            })
            .filter(|name| !src_files.contains_key(name))
            .collect();
        assert!(
            !generated.is_empty(),
            "{context}: test setup error, this conversion should need ginput to add map files"
        );
        expected_names.extend(generated.iter().cloned());

        let out_names: BTreeSet<String> = out_by_name.keys().cloned().collect();
        assert_eq!(
            out_names, expected_names,
            "{context}: wrong set of files in output"
        );
        for name in &generated {
            check_generated_map(context, name, &out_by_name[name]);
        }

        if new_layout.is_flat() {
            check_flat_paths(context, out_files);
        } else {
            check_tree_paths(context, out_files, site_id, tree_met);
        }
    }

    // Adding map files to tarballs that have none

    #[tokio::test]
    #[cfg_attr(
        not(feature = "ginput-tests"),
        ignore = "runs ginput - requires testing/ginput-tests/py-ginput; enable with --features ginput-tests"
    )]
    async fn test_repack_ginput_flat_no_map_to_flat_all() {
        check_repack_with_ginput(
            "ci_ggg_inputs_20250724.tgz",
            "ci",
            StdOutputStructure::FlatAll,
        )
        .await;
    }

    #[tokio::test]
    #[cfg_attr(
        not(feature = "ginput-tests"),
        ignore = "runs ginput - requires testing/ginput-tests/py-ginput; enable with --features ginput-tests"
    )]
    async fn test_repack_ginput_flat_no_map_to_flat_all_map_nc() {
        check_repack_with_ginput(
            "ci_ggg_inputs_20250724.tgz",
            "ci",
            StdOutputStructure::FlatAllMapNc,
        )
        .await;
    }

    #[tokio::test]
    #[cfg_attr(
        not(feature = "ginput-tests"),
        ignore = "runs ginput - requires testing/ginput-tests/py-ginput; enable with --features ginput-tests"
    )]
    async fn test_repack_ginput_tree_no_map_to_tree_all() {
        check_repack_with_ginput("tree_no_map.tgz", "ua", StdOutputStructure::TreeAll).await;
    }

    #[tokio::test]
    #[cfg_attr(
        not(feature = "ginput-tests"),
        ignore = "runs ginput - requires testing/ginput-tests/py-ginput; enable with --features ginput-tests"
    )]
    async fn test_repack_ginput_tree_no_map_to_tree_all_map_nc() {
        check_repack_with_ginput("tree_no_map.tgz", "ua", StdOutputStructure::TreeAllMapNc).await;
    }

    #[tokio::test]
    #[cfg_attr(
        not(feature = "ginput-tests"),
        ignore = "runs ginput - requires testing/ginput-tests/py-ginput; enable with --features ginput-tests"
    )]
    async fn test_repack_ginput_flat_no_map_to_tree_all_map_nc() {
        check_repack_with_ginput(
            "ci_ggg_inputs_20250724.tgz",
            "ci",
            StdOutputStructure::TreeAllMapNc,
        )
        .await;
    }

    #[tokio::test]
    #[cfg_attr(
        not(feature = "ginput-tests"),
        ignore = "runs ginput - requires testing/ginput-tests/py-ginput; enable with --features ginput-tests"
    )]
    async fn test_repack_ginput_tree_no_map_to_flat_all() {
        check_repack_with_ginput("tree_no_map.tgz", "ua", StdOutputStructure::FlatAll).await;
    }

    // Switching between .map and .map.nc files

    #[tokio::test]
    #[cfg_attr(
        not(feature = "ginput-tests"),
        ignore = "runs ginput - requires testing/ginput-tests/py-ginput; enable with --features ginput-tests"
    )]
    async fn test_repack_ginput_flat_txt_map_to_flat_nc_map() {
        check_repack_with_ginput("flat_txt_map.tgz", "ci", StdOutputStructure::FlatAllMapNc).await;
    }

    #[tokio::test]
    #[cfg_attr(
        not(feature = "ginput-tests"),
        ignore = "runs ginput - requires testing/ginput-tests/py-ginput; enable with --features ginput-tests"
    )]
    async fn test_repack_ginput_flat_nc_map_to_flat_txt_map() {
        check_repack_with_ginput("flat_nc_map.tgz", "ci", StdOutputStructure::FlatAll).await;
    }

    #[tokio::test]
    #[cfg_attr(
        not(feature = "ginput-tests"),
        ignore = "runs ginput - requires testing/ginput-tests/py-ginput; enable with --features ginput-tests"
    )]
    async fn test_repack_ginput_tree_txt_map_to_tree_nc_map() {
        check_repack_with_ginput(
            "ua_ggg_inputs_20250724.tgz",
            "ua",
            StdOutputStructure::TreeAllMapNc,
        )
        .await;
    }

    #[tokio::test]
    #[cfg_attr(
        not(feature = "ginput-tests"),
        ignore = "runs ginput - requires testing/ginput-tests/py-ginput; enable with --features ginput-tests"
    )]
    async fn test_repack_ginput_tree_nc_map_to_tree_txt_map() {
        check_repack_with_ginput("tree_nc_map.tgz", "ua", StdOutputStructure::TreeAll).await;
    }

    #[tokio::test]
    #[cfg_attr(
        not(feature = "ginput-tests"),
        ignore = "runs ginput - requires testing/ginput-tests/py-ginput; enable with --features ginput-tests"
    )]
    async fn test_repack_ginput_flat_txt_map_to_tree_nc_map() {
        check_repack_with_ginput("flat_txt_map.tgz", "ci", StdOutputStructure::TreeAllMapNc).await;
    }

    #[tokio::test]
    #[cfg_attr(
        not(feature = "ginput-tests"),
        ignore = "runs ginput - requires testing/ginput-tests/py-ginput; enable with --features ginput-tests"
    )]
    async fn test_repack_ginput_tree_nc_map_to_flat_txt_map() {
        check_repack_with_ginput("tree_nc_map.tgz", "ua", StdOutputStructure::FlatAll).await;
    }

    // ---------------------------------------------------------------------------------------
    // Tests of `change_std_site_tar_layout`, which converts all of one standard site's tarballs
    // listed in the database. These need a test database, so must be compiled with
    // `--features container-tests`. The tests that convert successfully call ginput to add map
    // files, so are ignored unless the `ginput-tests` feature is enabled; the tests that check
    // that errors abort the conversion do not call the real ginput. Run them all with:
    //
    //   cargo test -p tccon_priors_orm --features container-tests,ginput-tests --lib \
    //       swap_tarball_layout::tests::test_change_site
    //
    // Set PRIORS_TEST_FILE_ROOT to keep the tarballs (and backups) for inspection.
    // ---------------------------------------------------------------------------------------

    /// The site whose layout the tests change.
    const CHANGED_SITE: &str = "ci";
    /// A site that must not be affected by changing `CHANGED_SITE`.
    const OTHER_SITE: &str = "oc";
    /// New TCCON sites get this layout, which is what most tests start both sites with.
    const INITIAL_LAYOUT: StdOutputStructure = StdOutputStructure::FlatModVmr;

    /// The test sites: site ID, location, latitude, and longitude. These match the ginput output
    /// in `testing/ginput-tests/comparisons/expected-structure`.
    const TEST_SITES: [(&str, &str, f32, f32); 2] = [
        (CHANGED_SITE, "California, USA", 34.136, -118.49),
        (OTHER_SITE, "Oklahoma, USA", 36.604, -97.486),
    ];

    /// One date of saved ginput output: the date, the job directory under `expected-structure`
    /// holding it, the met subdirectory (also the met in the .mod file headers), and the
    /// processing configuration that produced it.
    struct TestDate {
        date: NaiveDate,
        job_dir: &'static str,
        met: &'static str,
        processing_key: &'static str,
    }

    fn test_dates() -> [TestDate; 2] {
        [
            TestDate {
                date: NaiveDate::from_ymd_opt(2023, 5, 31).unwrap(),
                job_dir: "job000000002",
                met: "fpit",
                processing_key: "std-geosfpit",
            },
            TestDate {
                date: NaiveDate::from_ymd_opt(2023, 6, 1).unwrap(),
                job_dir: "job000000003",
                met: "it",
                processing_key: "std-geosit",
            },
        ]
    }

    /// A tarball made for the test and listed in the StdSiteJobs table.
    struct SiteTarball {
        site_id: &'static str,
        met: &'static str,
        path: PathBuf,
    }

    /// A test database with the test sites, their site information, and StdSiteJobs rows
    /// pointing to tarballs made under a [`TestRootDir`].
    struct SiteTestEnv {
        test_dir: TestRootDir,
        /// The layout both sites and all their tarballs start with.
        initial_layout: StdOutputStructure,
        tarballs: Vec<SiteTarball>,
        pool: PoolWrapper,
        _test_db: TestDb,
    }

    impl SiteTestEnv {
        fn tarballs_for<'a>(&'a self, site_id: &'a str) -> impl Iterator<Item = &'a SiteTarball> {
            self.tarballs.iter().filter(move |t| t.site_id == site_id)
        }
    }

    /// Make a tarball at `tgz` with the flat `layout` from the files for `site_id` in one job's
    /// saved ginput output: the .mod and .vmr files, plus the map files `layout` includes.
    fn make_flat_tarball(
        tgz: &Path,
        test_date: &TestDate,
        site_id: &str,
        layout: StdOutputStructure,
    ) {
        assert!(
            layout.is_flat(),
            "test setup error: can only make flat starting tarballs, not {layout}"
        );
        let site_dir = get_workspace_testing_dir()
            .join("ginput-tests")
            .join("comparisons")
            .join("expected-structure")
            .join(test_date.job_dir)
            .join(test_date.met)
            .join(site_id);
        let read_subdir = |subdir: &str| {
            std::fs::read_dir(site_dir.join(subdir))
                .unwrap_or_else(|e| {
                    panic!(
                        "could not read saved ginput output in {}: {e}",
                        site_dir.display()
                    )
                })
                .map(|entry| entry.unwrap().path())
                .collect_vec()
        };
        let mut paths = read_subdir("vertical");
        paths.extend(read_subdir("vmrs-vertical"));
        for ext in expected_map_exts(layout) {
            let suffix = format!(".{ext}");
            let maps = read_subdir("maps-vertical")
                .into_iter()
                .filter(|p| file_name(p).ends_with(&suffix))
                .collect_vec();
            assert!(
                !maps.is_empty(),
                "no saved {suffix} files for {site_id} in {}",
                site_dir.display()
            );
            paths.extend(maps);
        }
        assert!(
            paths.len() > 2,
            "too few saved ginput files for {site_id} in {}",
            site_dir.display()
        );

        let files = paths
            .into_iter()
            .map(|p| (p.clone(), PathBuf::from(p.file_name().unwrap())))
            .collect_vec();
        std::fs::create_dir_all(tgz.parent().unwrap()).unwrap();
        crate::utils::write_tgz(tgz, files).unwrap();
        assert_eq!(
            StdOutputStructure::from_tarball(tgz).unwrap(),
            layout,
            "test setup error: {} does not have the intended layout",
            tgz.display()
        );
    }

    /// Set up a test database and tarballs for the `change_std_site_tar_layout` tests.
    ///
    /// For each test site, this adds a StdSiteList row with the flat `initial_layout`, a
    /// StdSiteInfo row, and a complete StdSiteJobs row for each test date pointing to a tarball
    /// with that layout under `tarballs/` in the test directory. It also adds a StdSiteJobs row
    /// with no tarball yet for `CHANGED_SITE`, which the conversion should skip.
    async fn setup_site_test_env(prefix: &str, initial_layout: StdOutputStructure) -> SiteTestEnv {
        init_logging();
        let test_dir =
            TestRootDir::new(prefix).expect("Should be able to create the test directory");
        // With a persistent test directory, start from fresh tarballs and backups.
        for subdir in ["tarballs", "backup"] {
            let d = test_dir.path().join(subdir);
            if d.exists() {
                std::fs::remove_dir_all(&d).unwrap();
            }
        }

        let (pool, test_db) = open_test_database(true)
            .await
            .expect("Should be able to open the test database");
        let mut conn = pool
            .get_connection()
            .await
            .expect("Should be able to get a database connection");

        let mut tarballs = vec![];
        for (site_id, location, lat, lon) in TEST_SITES {
            let mut site = siteinfo::StdSite::create(&mut conn, site_id, location, SiteType::TCCON)
                .await
                .expect("Should be able to create the test site");
            assert_eq!(
                site.output_structure, INITIAL_LAYOUT,
                "test setup error: new TCCON sites no longer default to {INITIAL_LAYOUT}"
            );
            if initial_layout != site.output_structure {
                site.set_output_structure(&mut conn, initial_layout)
                    .await
                    .expect("Should be able to set the test site's initial layout");
            }
            sqlx::query!(
                "INSERT INTO StdSiteInfo (site, location, latitude, longitude, start_date) VALUES (?, ?, ?, ?, ?)",
                site.id,
                location,
                lat,
                lon,
                NaiveDate::from_ymd_opt(2008, 7, 1).unwrap()
            )
            .execute(&mut *conn)
            .await
            .expect("Should be able to add the test site information");

            for test_date in test_dates() {
                let tgz = test_dir.path().join("tarballs").join(site_id).join(format!(
                    "{site_id}_ggg_inputs_{}.tgz",
                    test_date.date.format("%Y%m%d")
                ));
                make_flat_tarball(&tgz, &test_date, site_id, initial_layout);

                let row_id = StdSiteJob::add_std_site_job_row_from_args(
                    &mut conn,
                    site_id,
                    test_date.date,
                    &ProcCfgKey(test_date.processing_key.to_string()),
                    StdSiteJobState::InProgress,
                    None,
                )
                .await
                .expect("Should be able to add a standard site job row");
                StdSiteJob::get_std_job_by_id(&mut conn, row_id)
                    .await
                    .unwrap()
                    .expect("Should be able to get the row just added")
                    .set_complete(&mut conn, tgz.clone(), None)
                    .await
                    .expect("Should be able to set the tarball for the row");
                tarballs.push(SiteTarball {
                    site_id,
                    met: test_date.met,
                    path: tgz,
                });
            }
        }

        StdSiteJob::add_std_site_job_row_from_args(
            &mut conn,
            CHANGED_SITE,
            NaiveDate::from_ymd_opt(2023, 6, 2).unwrap(),
            &ProcCfgKey("std-geosit".to_string()),
            StdSiteJobState::JobNeeded,
            None,
        )
        .await
        .expect("Should be able to add a standard site job row without a tarball");

        SiteTestEnv {
            test_dir,
            initial_layout,
            tarballs,
            pool,
            _test_db: test_db,
        }
    }

    /// The parts of a site's StdSiteJobs rows that changing its layout must not alter, sorted by
    /// row ID.
    type JobRowSnapshot = Vec<(
        i32,
        NaiveDate,
        ProcCfgKey,
        StdSiteJobState,
        Option<i32>,
        Option<PathBuf>,
    )>;

    async fn job_rows_snapshot(conn: &mut MySqlConn, site_id: &str) -> JobRowSnapshot {
        let mut rows = StdSiteJob::get_std_jobs_for_site(conn, site_id)
            .await
            .expect("Should be able to get the standard site job rows")
            .into_iter()
            .map(|j| (j.id, j.date, j.processing_key, j.state, j.job, j.tarfile))
            .collect_vec();
        rows.sort_by_key(|r| r.0);
        rows
    }

    /// Get the layout of a site in the StdSiteList table, and check that its StdSiteJobs rows
    /// (which get the layout from StdSiteList through a view) agree.
    async fn site_layout(conn: &mut MySqlConn, site_id: &str) -> StdOutputStructure {
        let layout = siteinfo::StdSite::get_by_site_id(conn, site_id)
            .await
            .unwrap()
            .unwrap_or_else(|| panic!("site {site_id} missing from StdSiteList"))
            .output_structure;
        for row in StdSiteJob::get_std_jobs_for_site(conn, site_id)
            .await
            .unwrap()
        {
            assert_eq!(
                row.output_structure, layout,
                "standard site job row {} for {site_id} does not have the site's layout",
                row.id
            );
        }
        layout
    }

    /// Everything that changing a site's layout could change, for checking that a site was
    /// unaffected: the tarballs' bytes, the StdSiteJobs rows, and the layout.
    struct SiteState {
        tarballs: BTreeMap<PathBuf, Vec<u8>>,
        rows: JobRowSnapshot,
        layout: StdOutputStructure,
    }

    async fn site_state(env: &SiteTestEnv, conn: &mut MySqlConn, site_id: &str) -> SiteState {
        let tarballs = env
            .tarballs_for(site_id)
            .map(|t| (t.path.clone(), std::fs::read(&t.path).unwrap()))
            .collect();
        SiteState {
            tarballs,
            rows: job_rows_snapshot(conn, site_id).await,
            layout: site_layout(conn, site_id).await,
        }
    }

    fn assert_site_unchanged(context: &str, site_id: &str, before: &SiteState, after: &SiteState) {
        for (path, data) in &before.tarballs {
            assert!(
                after.tarballs.get(path) == Some(data),
                "{context}: {site_id} tarball {} changed",
                path.display()
            );
        }
        assert_eq!(
            after.rows, before.rows,
            "{context}: {site_id} standard site job rows changed"
        );
        assert_eq!(
            after.layout, before.layout,
            "{context}: {site_id} layout changed"
        );
    }

    /// Change `CHANGED_SITE` from the flat `initial_layout` to `new_layout` (which needs ginput to
    /// add map files), optionally backing up the tarballs, and check that:
    ///
    /// - each of its tarballs was replaced, at the path in its StdSiteJobs row, by one with the
    ///   new layout and the expected contents (see [`check_converted_tarball`]),
    /// - its StdSiteJobs rows are otherwise unchanged,
    /// - its StdSiteList row has the new layout,
    /// - backups (if requested) match the original tarballs, and
    /// - nothing about `OTHER_SITE` changed.
    async fn check_change_site_layout(
        initial_layout: StdOutputStructure,
        new_layout: StdOutputStructure,
        with_backup: bool,
    ) {
        let context = format!("{CHANGED_SITE}: {initial_layout} -> {new_layout}");
        let env = setup_site_test_env(
            &format!("change-site-layout-{CHANGED_SITE}-{initial_layout}-to-{new_layout}"),
            initial_layout,
        )
        .await;
        let config = make_ginput_test_config(env.test_dir.path().join("scratch"));
        let mut conn = env.pool.get_connection().await.unwrap();

        let before_changed = site_state(&env, &mut conn, CHANGED_SITE).await;
        let before_other = site_state(&env, &mut conn, OTHER_SITE).await;
        let src_files: BTreeMap<PathBuf, FilesByPath> = env
            .tarballs_for(CHANGED_SITE)
            .map(|t| (t.path.clone(), read_tarball_files(&t.path)))
            .collect();

        let backup_dir = with_backup.then(|| env.test_dir.path().join("backup"));
        if let Some(d) = &backup_dir {
            std::fs::create_dir_all(d).unwrap();
        }

        change_std_site_tar_layout(
            &env.pool,
            &config,
            CHANGED_SITE,
            new_layout,
            backup_dir.as_deref(),
            JobProcKey::Default,
            false,
            false,
        )
        .await
        .unwrap_or_else(|e| panic!("{context}: changing the layout failed: {e:?}"));

        for tarball in env.tarballs_for(CHANGED_SITE) {
            let tgz_context = format!("{context} ({})", tarball.path.display());
            assert!(
                tarball.path.is_file(),
                "{tgz_context}: tarball is missing after the conversion"
            );
            assert_eq!(
                StdOutputStructure::from_tarball(&tarball.path).unwrap(),
                new_layout,
                "{tgz_context}: tarball does not have the requested layout"
            );
            check_converted_tarball(
                &tgz_context,
                &src_files[&tarball.path],
                &read_tarball_files(&tarball.path),
                CHANGED_SITE,
                new_layout,
                tarball.met,
            );

            if let Some(d) = &backup_dir {
                let backup = d.join(path_to_archive_relative(&tarball.path).unwrap());
                assert!(
                    std::fs::read(&backup).ok().as_ref()
                        == before_changed.tarballs.get(&tarball.path),
                    "{tgz_context}: backup at {} is missing or does not match the original",
                    backup.display()
                );
            }
        }

        let after_changed = site_state(&env, &mut conn, CHANGED_SITE).await;
        assert_eq!(
            after_changed.layout, new_layout,
            "{context}: StdSiteList does not have the new layout"
        );
        assert_eq!(
            after_changed.rows, before_changed.rows,
            "{context}: standard site job rows changed (other than the layout)"
        );

        let after_other = site_state(&env, &mut conn, OTHER_SITE).await;
        assert_site_unchanged(&context, OTHER_SITE, &before_other, &after_other);
    }

    /// Try to change `CHANGED_SITE` to `new_layout` with `config` set up so that creating the
    /// updated tarballs fails, and check that the error is the one expected (its debug output
    /// contains `expected_error`) and that no tarballs or database rows changed for either site.
    async fn check_change_site_layout_aborts(
        env: &SiteTestEnv,
        config: &Config,
        new_layout: StdOutputStructure,
        expected_error: &str,
    ) {
        let context = format!(
            "{CHANGED_SITE}: {} -> {new_layout} (should abort)",
            env.initial_layout
        );
        let mut conn = env.pool.get_connection().await.unwrap();
        let before_changed = site_state(env, &mut conn, CHANGED_SITE).await;
        let before_other = site_state(env, &mut conn, OTHER_SITE).await;
        let backup_dir = env.test_dir.path().join("backup");
        std::fs::create_dir_all(&backup_dir).unwrap();

        let err = change_std_site_tar_layout(
            &env.pool,
            config,
            CHANGED_SITE,
            new_layout,
            Some(&backup_dir),
            JobProcKey::Default,
            false,
            false,
        )
        .await
        .expect_err("changing the layout should fail");
        let err = format!("{err:?}");
        assert!(
            err.contains(expected_error),
            "{context}: failed with an unexpected error: {err}"
        );

        let after_changed = site_state(env, &mut conn, CHANGED_SITE).await;
        let after_other = site_state(env, &mut conn, OTHER_SITE).await;
        assert_site_unchanged(&context, CHANGED_SITE, &before_changed, &after_changed);
        assert_site_unchanged(&context, OTHER_SITE, &before_other, &after_other);
        let n_backups = std::fs::read_dir(&backup_dir).unwrap().count();
        assert_eq!(
            n_backups, 0,
            "{context}: tarballs were backed up even though the conversion failed"
        );
    }

    #[tokio::test]
    #[cfg_attr(
        not(feature = "ginput-tests"),
        ignore = "runs ginput - requires testing/ginput-tests/py-ginput and a test database; enable with --features ginput-tests,container-tests"
    )]
    async fn test_change_site_layout_flat_mod_vmr_to_flat_all_with_backup() {
        check_change_site_layout(INITIAL_LAYOUT, StdOutputStructure::FlatAll, true).await;
    }

    #[tokio::test]
    #[cfg_attr(
        not(feature = "ginput-tests"),
        ignore = "runs ginput - requires testing/ginput-tests/py-ginput and a test database; enable with --features ginput-tests,container-tests"
    )]
    async fn test_change_site_layout_flat_mod_vmr_to_tree_all_map_nc() {
        check_change_site_layout(INITIAL_LAYOUT, StdOutputStructure::TreeAllMapNc, false).await;
    }

    /// Replacing .map files with .map.nc files: ginput must generate the .map.nc files, and the
    /// .map files must be dropped.
    #[tokio::test]
    #[cfg_attr(
        not(feature = "ginput-tests"),
        ignore = "runs ginput - requires testing/ginput-tests/py-ginput and a test database; enable with --features ginput-tests,container-tests"
    )]
    async fn test_change_site_layout_flat_all_to_flat_all_map_nc() {
        check_change_site_layout(
            StdOutputStructure::FlatAll,
            StdOutputStructure::FlatAllMapNc,
            false,
        )
        .await;
    }

    /// Replacing .map.nc files with .map files: ginput must generate the .map files, and the
    /// .map.nc files must be dropped.
    #[tokio::test]
    #[cfg_attr(
        not(feature = "ginput-tests"),
        ignore = "runs ginput - requires testing/ginput-tests/py-ginput and a test database; enable with --features ginput-tests,container-tests"
    )]
    async fn test_change_site_layout_flat_all_map_nc_to_flat_all() {
        check_change_site_layout(
            StdOutputStructure::FlatAllMapNc,
            StdOutputStructure::FlatAll,
            false,
        )
        .await;
    }

    /// If ginput fails while adding map files, nothing should change.
    #[tokio::test]
    async fn test_change_site_layout_aborts_on_ginput_failure() {
        let env =
            setup_site_test_env("change-site-layout-abort-ginput-failure", INITIAL_LAYOUT).await;

        // Point every ginput entry at a script that always fails.
        let fake_ginput = env.test_dir.path().join("failing-ginput.sh");
        std::fs::write(
            &fake_ginput,
            "#!/bin/sh\necho 'simulated ginput failure' >&2\nexit 1\n",
        )
        .unwrap();
        std::fs::set_permissions(
            &fake_ginput,
            std::os::unix::fs::PermissionsExt::from_mode(0o755),
        )
        .unwrap();
        let mut config = make_dummy_config(env.test_dir.path().join("scratch")).unwrap();
        for ginput in config.execution.ginput.values_mut() {
            match ginput {
                GinputConfig::Script { entry_point_path } => {
                    *entry_point_path = fake_ginput.clone();
                }
            }
        }

        check_change_site_layout_aborts(
            &env,
            &config,
            StdOutputStructure::FlatAll,
            "ginput exited with error code 1",
        )
        .await;
    }

    /// If one of the site's tarballs can't be converted after another has been, nothing should
    /// change. The conversion here doesn't need map files, so ginput is not called.
    #[tokio::test]
    async fn test_change_site_layout_aborts_on_bad_tarball() {
        let env = setup_site_test_env("change-site-layout-abort-bad-tarball", INITIAL_LAYOUT).await;
        let config = make_dummy_config(env.test_dir.path().join("scratch")).unwrap();

        // Corrupt the last tarball the conversion will process, so that it converts the others
        // into its working directory before failing.
        let mut conn = env.pool.get_connection().await.unwrap();
        let rows = StdSiteJob::get_std_jobs_for_site(&mut conn, CHANGED_SITE)
            .await
            .unwrap();
        let with_tarball: Vec<&PathBuf> = rows.iter().filter_map(|r| r.tarfile.as_ref()).collect();
        assert!(
            with_tarball.len() >= 2,
            "test setup error: need at least two tarballs so one converts before the failure"
        );
        let bad_tarball = with_tarball.last().unwrap();
        std::fs::write(bad_tarball, b"this is not a tarball").unwrap();
        drop(conn);

        check_change_site_layout_aborts(
            &env,
            &config,
            StdOutputStructure::TreeModVmr,
            &format!("error occurred updating {}", bad_tarball.display()),
        )
        .await;
    }
}

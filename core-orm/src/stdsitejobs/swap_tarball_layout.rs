//! Convert existing standard site tarballs between the two tarball structures, flat and tree.
use std::path::{Path, PathBuf};

use anyhow::Context;

use crate::{
    config::Config,
    jobs::{call_ginput_add_map::start_add_map_job, ginput_output::ExtractedTarball, JobProcKey},
    siteinfo::{self, StdOutputStructure},
    stdsitejobs::StdSiteJob,
    utils::path_to_archive_relative,
    MySqlConn,
};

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

    new_layout.make_std_site_tarball_from_tree(
        tgz_out,
        &extracted_tree.site_id,
        &extracted_tree,
    )?;

    Ok(())
}

pub async fn change_std_site_tar_layout(
    conn: &mut MySqlConn,
    config: &Config,
    site_id: &str,
    new_layout: StdOutputStructure,
    backup_in: Option<&Path>,
    processing_key: JobProcKey,
    keep_work_dir: bool,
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
    let mut site = siteinfo::StdSite::get_by_site_id(conn, site_id)
        .await
        .with_context(|| {
            format!("error occurred getting the standard site information for site '{site_id}'")
        })?
        .ok_or_else(|| {
            anyhow::anyhow!("Could not find standard site entry for site ID '{site_id}'")
        })?;

    if site.output_structure == new_layout {
        log::info!("Site '{site_id}' is already in layout {new_layout}, nothing to do");
        return Ok(());
    }

    let site_jobs = StdSiteJob::get_std_jobs_for_site(conn, site_id)
        .await
        .with_context(|| {
            format!("error while getting existing std. site job rows for '{site_id}'")
        })?;

    let mut working_dir = tempfile::Builder::new()
        .prefix(&format!("auto-mod-rs-{site_id}-repack"))
        .disable_cleanup(true) // reenabled later if everything succeeds
        .tempdir()
        .with_context(|| format!("error creating working directory for {site_id} repacking"))?;

    let orig_to_new = update_all_site_tarballs(
        config,
        &site_jobs,
        working_dir.path(),
        new_layout,
        processing_key,
    )
    .await?;

    if let Some(backup_path) = backup_in {
        backup_tarballs(&site_jobs, backup_path)?;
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

    site.set_output_structure(conn, new_layout)
        .await
        .with_context(|| {
            format!("error occurred updating the standard site database entry for {site_id}")
        })?;

    log::info!("Finished conversion of {site_id} into {new_layout} format");

    Ok(())
}

async fn update_all_site_tarballs<'j>(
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

fn backup_tarballs(site_jobs: &[StdSiteJob], backup_path: &Path) -> anyhow::Result<()> {
    let mut n_backed_up = 0;
    for job in site_jobs.iter() {
        let Some(orig_tgz) = job.tarfile.as_deref() else {
            continue;
        };

        let rel_path = path_to_archive_relative(orig_tgz)
            .with_context(|| format!("unable to make path {} relative", orig_tgz.display()))?;
        let bckp_tgz = backup_path.join(rel_path);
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

    use super::*;
    use crate::{
        config::GinputConfig,
        test_utils::{
            get_workspace_testing_dir, init_logging, make_dummy_config, test_data_orm_tarball_path,
            TestRootDir,
        },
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
    // testing/ginput-tests/setup.md), so they are ignored by default. Run them with:
    //
    //   cargo test -p tccon_priors_orm --lib swap_tarball_layout -- --ignored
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
        let src_files: FilesByName = src_by_path
            .iter()
            .map(|(p, data)| (file_name(p).to_string(), data.clone()))
            .collect();
        let out_files = read_tarball_files(&tgz_out);
        let mut out_by_name = FilesByName::new();
        for (path, data) in &out_files {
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
            check_generated_map(&context, name, &out_by_name[name]);
        }

        if new_layout.is_flat() {
            check_flat_paths(&context, &out_files);
        } else {
            // A tree source keeps its met directory; a flat one falls back on EXPECTED_TREE_MET.
            let src_met = src_by_path
                .keys()
                .find(|p| file_name(p).ends_with(".mod"))
                .and_then(|p| {
                    let parts: Vec<_> = p.iter().collect();
                    (parts.len() >= 4).then(|| parts[parts.len() - 4].to_str().unwrap().to_string())
                });
            let met = match src_met {
                Some(m) => m,
                None => {
                    check_no_met_header_lines(src_name, &src_files);
                    EXPECTED_TREE_MET.to_string()
                }
            };
            check_tree_paths(&context, &out_files, site_id, &met);
        }
    }

    // Adding map files to tarballs that have none

    #[tokio::test]
    #[ignore = "runs ginput - requires testing/ginput-tests/py-ginput"]
    async fn test_repack_ginput_flat_no_map_to_flat_all() {
        check_repack_with_ginput(
            "ci_ggg_inputs_20250724.tgz",
            "ci",
            StdOutputStructure::FlatAll,
        )
        .await;
    }

    #[tokio::test]
    #[ignore = "runs ginput - requires testing/ginput-tests/py-ginput"]
    async fn test_repack_ginput_flat_no_map_to_flat_all_map_nc() {
        check_repack_with_ginput(
            "ci_ggg_inputs_20250724.tgz",
            "ci",
            StdOutputStructure::FlatAllMapNc,
        )
        .await;
    }

    #[tokio::test]
    #[ignore = "runs ginput - requires testing/ginput-tests/py-ginput"]
    async fn test_repack_ginput_tree_no_map_to_tree_all() {
        check_repack_with_ginput("tree_no_map.tgz", "ua", StdOutputStructure::TreeAll).await;
    }

    #[tokio::test]
    #[ignore = "runs ginput - requires testing/ginput-tests/py-ginput"]
    async fn test_repack_ginput_tree_no_map_to_tree_all_map_nc() {
        check_repack_with_ginput("tree_no_map.tgz", "ua", StdOutputStructure::TreeAllMapNc).await;
    }

    #[tokio::test]
    #[ignore = "runs ginput - requires testing/ginput-tests/py-ginput"]
    async fn test_repack_ginput_flat_no_map_to_tree_all_map_nc() {
        check_repack_with_ginput(
            "ci_ggg_inputs_20250724.tgz",
            "ci",
            StdOutputStructure::TreeAllMapNc,
        )
        .await;
    }

    #[tokio::test]
    #[ignore = "runs ginput - requires testing/ginput-tests/py-ginput"]
    async fn test_repack_ginput_tree_no_map_to_flat_all() {
        check_repack_with_ginput("tree_no_map.tgz", "ua", StdOutputStructure::FlatAll).await;
    }

    // Switching between .map and .map.nc files

    #[tokio::test]
    #[ignore = "runs ginput - requires testing/ginput-tests/py-ginput"]
    async fn test_repack_ginput_flat_txt_map_to_flat_nc_map() {
        check_repack_with_ginput("flat_txt_map.tgz", "ci", StdOutputStructure::FlatAllMapNc).await;
    }

    #[tokio::test]
    #[ignore = "runs ginput - requires testing/ginput-tests/py-ginput"]
    async fn test_repack_ginput_flat_nc_map_to_flat_txt_map() {
        check_repack_with_ginput("flat_nc_map.tgz", "ci", StdOutputStructure::FlatAll).await;
    }

    #[tokio::test]
    #[ignore = "runs ginput - requires testing/ginput-tests/py-ginput"]
    async fn test_repack_ginput_tree_txt_map_to_tree_nc_map() {
        check_repack_with_ginput(
            "ua_ggg_inputs_20250724.tgz",
            "ua",
            StdOutputStructure::TreeAllMapNc,
        )
        .await;
    }

    #[tokio::test]
    #[ignore = "runs ginput - requires testing/ginput-tests/py-ginput"]
    async fn test_repack_ginput_tree_nc_map_to_tree_txt_map() {
        check_repack_with_ginput("tree_nc_map.tgz", "ua", StdOutputStructure::TreeAll).await;
    }

    #[tokio::test]
    #[ignore = "runs ginput - requires testing/ginput-tests/py-ginput"]
    async fn test_repack_ginput_flat_txt_map_to_tree_nc_map() {
        check_repack_with_ginput("flat_txt_map.tgz", "ci", StdOutputStructure::TreeAllMapNc).await;
    }

    #[tokio::test]
    #[ignore = "runs ginput - requires testing/ginput-tests/py-ginput"]
    async fn test_repack_ginput_tree_nc_map_to_flat_txt_map() {
        check_repack_with_ginput("tree_nc_map.tgz", "ua", StdOutputStructure::FlatAll).await;
    }
}

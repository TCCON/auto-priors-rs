//! Convert existing standard site tarballs between the two tarball structures, flat and tree.
use std::path::Path;

use anyhow::Context;

use crate::{
    config::Config,
    jobs::{call_ginput_add_map::start_add_map_job, ginput_output::ExtractedTarball, JobProcKey},
    siteinfo::StdOutputStructure,
};

pub async fn update_tarball(
    config: &Config,
    tgz_in: &Path,
    tgz_out: &Path,
    new_layout: StdOutputStructure,
    processing_key: JobProcKey,
) -> anyhow::Result<()> {
    let work_dir = tempdir::TempDir::new("auto-mod-rs-repack")?;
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

// fn needs_map_files(curr_layout: StdOutputStructure, new_layout: StdOutputStructure) -> bool {
//     let old_file_kinds = curr_layout.included_files();
//     let new_file_kinds = new_layout.included_files();
//     for kind in PriorFileKind::map_file_kinds() {
//         if new_file_kinds.contains(kind) && !old_file_kinds.contains(kind) {
//             return true;
//         }
//     }
//     return false;
// }

#[cfg(test)]
mod tests {
    use std::{
        collections::{BTreeMap, BTreeSet},
        path::PathBuf,
    };

    use super::*;
    use crate::test_utils::{make_dummy_config, test_data_orm_tarball_path};

    // Tests for repacking between flat and tree layouts. These only cover conversions where the
    // target layout's map files (if any) are already in the source tarball; generating .map or
    // .map.nc files that are not in the source is not tested.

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
    ) -> (tempdir::TempDir, FilesByName, FilesByPath) {
        let config =
            make_dummy_config(PathBuf::from(".")).expect("Failed to make test configuration");

        let tmp = tempdir::TempDir::new("test-repack").unwrap();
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
        for path in out_files.keys() {
            assert_eq!(
                path.components().count(),
                1,
                "{src_name} -> {new_layout}: {} is not at the top level",
                path.display()
            );
        }
    }

    /// The test .mod files do not have the "GEOS source : Met3d : ..." header lines that the met
    /// type is inferred from, so flat -> tree should fall back on "fpit". If the test tarballs are
    /// updated to include those lines, this will need to change.
    const EXPECTED_TREE_MET: &str = "fpit";

    async fn check_flat_to_tree(src_name: &str, new_layout: StdOutputStructure) {
        let site_id = "ci";
        let (_tmp, src_files, out_files) = repack_test_tarball(src_name, site_id, new_layout).await;
        check_repacked_files(src_name, new_layout, &src_files, &out_files);

        for (name, data) in src_files.iter().filter(|(n, _)| n.ends_with(".mod")) {
            assert!(
                !String::from_utf8_lossy(data).contains(" : Met3d : "),
                "{src_name}: {name} has a met header line; update EXPECTED_TREE_MET"
            );
        }

        // Expect job*/{met}/{site_id}/{subdir}/{file name}
        let mut job_dirs = BTreeSet::new();
        for path in out_files.keys() {
            let parts: Vec<&str> = path.iter().map(|c| c.to_str().unwrap()).collect();
            let [job, met, site, subdir, name] = parts[..] else {
                panic!(
                    "{src_name} -> {new_layout}: {} does not have the job/met/site/subdir/file structure",
                    path.display()
                );
            };
            assert!(
                job.starts_with("job"),
                "{src_name} -> {new_layout}: {}",
                path.display()
            );
            job_dirs.insert(job);
            assert_eq!(
                met,
                EXPECTED_TREE_MET,
                "{src_name} -> {new_layout}: {}",
                path.display()
            );
            assert_eq!(
                site,
                site_id,
                "{src_name} -> {new_layout}: {}",
                path.display()
            );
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
                "{src_name} -> {new_layout}: {} is in the wrong subdirectory",
                path.display()
            );
        }
        assert_eq!(
            job_dirs.len(),
            1,
            "{src_name} -> {new_layout}: expected one job directory, got {job_dirs:?}"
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
}

//! Convert existing standard site tarballs between the two tarball structures, flat and tree.
use std::{
    collections::BTreeMap,
    io::{BufRead, BufReader},
    path::{Path, PathBuf},
};

use anyhow::Context;
use itertools::Itertools;

use crate::{siteinfo::StdOutputStructure, utils};

pub fn repack_tarball(
    tgz_in: &Path,
    tgz_out: &Path,
    new_layout: StdOutputStructure,
) -> anyhow::Result<()> {
    let curr_layout = StdOutputStructure::from_tarball(tgz_in)?;

    // If the layouts only differ in the prescence of MAP files, this module has little to do.
    // We just ensure the output file exists.
    if curr_layout.is_flat() && new_layout.is_flat() {
        return utils::copy_if_needed(tgz_in, tgz_out);
    }
    if curr_layout.is_tree() && new_layout.is_tree() {
        return utils::copy_if_needed(tgz_in, tgz_out);
    }

    // Tree -> flat is straightforward; unpack it, find the .mod, .vmr, .map, and .map.nc files,
    // and move them to the top.
    if curr_layout.is_tree() && new_layout.is_flat() {
        tree_to_flat(tgz_in, tgz_out, curr_layout, new_layout)?;
    }

    // Flat -> tree is more annoying, we need to know what met subdirectory to use plus the site ID.
    // The ID we can assume is in the tarball name (e.g., "ci_ggg_inputs_20250724.tgz"). For the
    // met, we need to parse the .mod file headers and look for lines starting with content like:
    //
    //   GEOS source : Met3d : fpit (GEOS v5.12.4) :
    if curr_layout.is_flat() && new_layout.is_tree() {
        flat_to_tree(tgz_in, tgz_out, curr_layout, new_layout)?;
    }

    Ok(())
}

fn tree_to_flat(
    tgz_in: &Path,
    tgz_out: &Path,
    curr_layout: StdOutputStructure,
    new_layout: StdOutputStructure,
) -> anyhow::Result<()> {
    let work_dir = tempdir::TempDir::new("auto-mod-rs-repack")?;
    let in_dir = work_dir.path().join("input");
    let out_dir = work_dir.path().join("output");
    std::fs::create_dir_all(&out_dir)?;
    let contents = unpack_tarball(tgz_in, &in_dir)?;

    for set in contents.0 {
        utils::copy_to_dir(&set.mod_file, &out_dir)?;
        utils::copy_to_dir(&set.vmr_file, &out_dir)?;
        if let (true, Some(map_txt)) = (new_layout.include_txt_map(), set.map_txt_file) {
            utils::copy_to_dir(&map_txt, &out_dir)?;
        }
        if let (true, Some(map_nc)) = (new_layout.include_nc_map(), set.map_nc_file) {
            utils::copy_to_dir(&map_nc, &out_dir)?;
        }
    }

    Ok(())
}

fn flat_to_tree(
    tgz_in: &Path,
    tgz_out: &Path,
    curr_layout: StdOutputStructure,
    new_layout: StdOutputStructure,
) -> anyhow::Result<()> {
    let work_dir = tempdir::TempDir::new("auto-mod-rs-repack")?;
    let in_dir = work_dir.path().join("input");
    let out_dir = work_dir.path().join("output");
    let contents = unpack_tarball(tgz_in, &in_dir)?;

    let job_dir = out_dir.join("job000000000");
    let tgz_name = tgz_in
        .file_name()
        .ok_or_else(|| anyhow::anyhow!("Could not get tgz file name from {}", tgz_in.display()))?
        .to_string_lossy();
    let site_id = tgz_name
        .split_once('_')
        .map(|(sid, _)| sid)
        .ok_or_else(|| {
            anyhow::anyhow!(
                "Could not split {} file name on first underscore to get site ID",
                tgz_in.display()
            )
        })?;
    for set in contents.0 {
        let met_id = infer_met_from_mod_file(&set.mod_file)?.unwrap_or_else(|| {
            log::warn!(
                "Could not infer met type from {}, using 'fpit' in the tarball structure",
                set.mod_file.display()
            );
            "fpit".to_string()
        });

        let site_dir = job_dir.join(met_id).join(site_id);
        let mod_dir = site_dir.join("vertical");
        if !mod_dir.exists() {
            std::fs::create_dir_all(&mod_dir)?;
        }
        utils::copy_to_dir(&set.mod_file, &mod_dir)?;

        let vmr_dir = site_dir.join("vmrs-vertical");
        if !vmr_dir.exists() {
            std::fs::create_dir_all(&vmr_dir)?;
        }
        utils::copy_to_dir(&set.vmr_file, &vmr_dir)?;

        let map_dir = site_dir.join("maps-vertical");
        if new_layout.include_txt_map() || new_layout.include_nc_map() {
            if !map_dir.exists() {
                std::fs::create_dir_all(&map_dir)?;
            }
        }

        if new_layout.include_txt_map() {
            if let Some(map_txt) = set.map_txt_file.as_deref() {
                utils::copy_to_dir(map_txt, &map_dir)?;
            }
        }
        if new_layout.include_nc_map() {
            if let Some(map_nc) = set.map_nc_file.as_deref() {
                utils::copy_to_dir(map_nc, &map_dir)?;
            }
        }
    }
    Ok(())
}

/// All of the sets of prior files found in an extracted tarball, sorted by date/time then location.
#[derive(Debug)]
struct TarballContents(Vec<FileSet>);

impl TarballContents {
    /// Recursively search `p` for .mod, .vmr, .map, and .map.nc files and group them into
    /// [`FileSet`]s by their date/time, latitude, and longitude. Every group must have exactly
    /// one .mod and one .vmr file; the .map and .map.nc files are optional, but at most one of
    /// each is allowed. Files with other extensions are ignored.
    fn from_extracted_dir(p: &Path) -> anyhow::Result<Self> {
        let mut files = Vec::new();
        list_files_recursive(p, &mut files)?;

        let mut partial_sets: BTreeMap<FileSetKey, PartialFileSet> = BTreeMap::new();
        for file in files {
            let Some((kind, key)) = classify_prior_file(&file)? else {
                continue;
            };
            let entry = partial_sets.entry(key).or_default();
            let slot = match kind {
                PriorFileKind::Mod => &mut entry.mod_file,
                PriorFileKind::Vmr => &mut entry.vmr_file,
                PriorFileKind::MapTxt => &mut entry.map_txt_file,
                PriorFileKind::MapNc => &mut entry.map_nc_file,
            };
            if let Some(prev) = slot {
                anyhow::bail!(
                    "found multiple {kind} files for the same time and location: {} and {}",
                    prev.display(),
                    file.display()
                );
            }
            *slot = Some(file);
        }

        let sets = partial_sets
            .into_iter()
            .map(|(key, partial)| partial.finalize(&key))
            .try_collect()?;
        Ok(Self(sets))
    }
}

/// The date/time, latitude, and longitude strings from a prior file name,
/// e.g. ("2025072400Z", "65N", "148W").
#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord)]
struct FileSetKey {
    datetime: String,
    lat: String,
    lon: String,
}

impl std::fmt::Display for FileSetKey {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "{} at {} {}", self.datetime, self.lat, self.lon)
    }
}

#[derive(Debug, Clone, Copy, strum::Display)]
enum PriorFileKind {
    #[strum(to_string = ".mod")]
    Mod,
    #[strum(to_string = ".vmr")]
    Vmr,
    #[strum(to_string = ".map")]
    MapTxt,
    #[strum(to_string = ".map.nc")]
    MapNc,
}

/// The files for a single date/time and location.
#[derive(Debug, PartialEq)]
struct FileSet {
    mod_file: PathBuf,
    vmr_file: PathBuf,
    map_txt_file: Option<PathBuf>,
    map_nc_file: Option<PathBuf>,
}

#[derive(Debug, Default)]
struct PartialFileSet {
    mod_file: Option<PathBuf>,
    vmr_file: Option<PathBuf>,
    map_txt_file: Option<PathBuf>,
    map_nc_file: Option<PathBuf>,
}

impl PartialFileSet {
    fn finalize(self, key: &FileSetKey) -> anyhow::Result<FileSet> {
        let mod_file = self
            .mod_file
            .ok_or_else(|| anyhow::anyhow!("missing .mod file for {key}"))?;
        let vmr_file = self
            .vmr_file
            .ok_or_else(|| anyhow::anyhow!("missing .vmr file for {key}"))?;
        Ok(FileSet {
            mod_file,
            vmr_file,
            map_txt_file: self.map_txt_file,
            map_nc_file: self.map_nc_file,
        })
    }
}

/// Determine what kind of prior file `file` is and the time/location it is for. Returns
/// `Ok(None)` if the file is not a .mod, .vmr, .map, or .map.nc file, and an error if it
/// has one of those extensions but the name does not follow the expected pattern:
///
/// - `{prefix}_{datetime}_{lat}_{lon}.mod`, e.g. `FPIT_2025072400Z_65N_148W.mod`
/// - `{prefix}_{datetime}_{lat}_{lon}.vmr`, e.g. `JL1_2025072400Z_65N_148W.vmr`
/// - `{prefix}_{lat}_{lon}_{datetime}.map`, e.g. `ua_65N_148W_2025072400Z.map`
/// - `{prefix}_{lat}_{lon}_{datetime}.map.nc`, e.g. `ua_65N_148W_2025072400Z.map.nc`
fn classify_prior_file(file: &Path) -> anyhow::Result<Option<(PriorFileKind, FileSetKey)>> {
    let Some(name) = file.file_name().and_then(|n| n.to_str()) else {
        return Ok(None);
    };

    let (kind, stem) = if let Some(stem) = name.strip_suffix(".map.nc") {
        (PriorFileKind::MapNc, stem)
    } else if let Some(stem) = name.strip_suffix(".map") {
        (PriorFileKind::MapTxt, stem)
    } else if let Some(stem) = name.strip_suffix(".mod") {
        (PriorFileKind::Mod, stem)
    } else if let Some(stem) = name.strip_suffix(".vmr") {
        (PriorFileKind::Vmr, stem)
    } else {
        return Ok(None);
    };

    // Split from the right so that the prefix may contain underscores.
    let parts: Option<(&str, &str, &str, &str)> = stem.rsplitn(4, '_').collect_tuple();
    let key = match (kind, parts) {
        (PriorFileKind::Mod | PriorFileKind::Vmr, Some((lon, lat, datetime, _prefix))) => {
            FileSetKey {
                datetime: datetime.to_string(),
                lat: lat.to_string(),
                lon: lon.to_string(),
            }
        }
        (PriorFileKind::MapTxt | PriorFileKind::MapNc, Some((datetime, lon, lat, _prefix))) => {
            FileSetKey {
                datetime: datetime.to_string(),
                lat: lat.to_string(),
                lon: lon.to_string(),
            }
        }
        (_, None) => anyhow::bail!("could not parse {kind} file name {}", file.display()),
    };

    let datetime_ok = key
        .datetime
        .strip_suffix('Z')
        .is_some_and(|d| d.len() == 10 && d.chars().all(|c| c.is_ascii_digit()));
    let lat_ok = key.lat.ends_with(['N', 'S']);
    let lon_ok = key.lon.ends_with(['E', 'W']);
    if !(datetime_ok && lat_ok && lon_ok) {
        anyhow::bail!(
            "could not parse date/time and location from {kind} file name {}",
            file.display()
        );
    }

    Ok(Some((kind, key)))
}

fn list_files_recursive(dir: &Path, files: &mut Vec<PathBuf>) -> anyhow::Result<()> {
    let entries = std::fs::read_dir(dir)
        .with_context(|| format!("error reading directory {}", dir.display()))?;
    for entry in entries {
        let entry = entry.with_context(|| format!("error reading entry in {}", dir.display()))?;
        let file_type = entry.file_type()?;
        if file_type.is_dir() {
            list_files_recursive(&entry.path(), files)?;
        } else if file_type.is_file() {
            files.push(entry.path());
        }
    }
    Ok(())
}

fn unpack_tarball(tarball: &Path, working_dir: &Path) -> anyhow::Result<TarballContents> {
    let file = std::fs::File::open(tarball)
        .with_context(|| format!("error opening tarball {}", tarball.display()))?;
    let decoder = flate2::read::GzDecoder::new(file);
    let mut archive = tar::Archive::new(decoder);
    archive.unpack(working_dir).with_context(|| {
        format!(
            "unpacking tarball {} into {} failed",
            tarball.display(),
            working_dir.display()
        )
    })?;

    TarballContents::from_extracted_dir(working_dir)
}

fn infer_met_from_mod_file(mod_file: &Path) -> anyhow::Result<Option<String>> {
    let f = std::fs::File::open(mod_file)?;
    let rdr = BufReader::new(f);
    let mut met = None;
    for (iline, line_res) in rdr.lines().enumerate() {
        let line = line_res.with_context(|| {
            format!("Error reading line {} of {}", iline + 1, mod_file.display())
        })?;

        // We're looking for lines like this:
        //  GEOS source : Met3d : fpit (GEOS v5.12.4) : GEOS.fpit.asm.inst3_3d_asm_Nv.GEOS5124.20050101_0000.V01.nc4 : ed301adce8cf534d1b4aa4983bc6e168
        // Match on the number of elements after splitting on colons to avoid making
        // assumptions about the text.
        if let Some((_, _, model_info, _, _)) = line.split(" : ").collect_tuple() {
            let this_met = model_info
                .split_once("(")
                .map(|(a, _)| a)
                .unwrap_or(model_info)
                .trim();

            if let Some(m) = met.as_deref() {
                if m != this_met {
                    anyhow::bail!(
                        "inconsistent met types in {}; got both '{m}' and '{this_met}'",
                        mod_file.display()
                    )
                }
            } else {
                met = Some(this_met.to_string());
            }
        }
    }
    Ok(met)
}

#[cfg(test)]
mod tests {
    use std::collections::BTreeSet;

    use super::*;

    #[derive(Debug, Clone, Copy, PartialEq)]
    enum ExpectedMaps {
        None,
        Txt,
        Nc,
    }

    fn tarball_path(name: &str) -> PathBuf {
        crate::test_utils::test_data_orm()
            .join("tarballs")
            .join(name)
    }

    /// List the regular files in a tarball that should end up in a [`FileSet`], as paths
    /// relative to the extraction directory. This reads the archive directly so that it is
    /// independent of the directory walking in [`TarballContents::from_extracted_dir`].
    fn list_prior_files_in_tarball(tarball: &Path) -> BTreeSet<PathBuf> {
        let file = std::fs::File::open(tarball).unwrap();
        let mut archive = tar::Archive::new(flate2::read::GzDecoder::new(file));
        archive
            .entries()
            .unwrap()
            .map(|e| e.unwrap())
            .filter(|e| e.header().entry_type().is_file())
            .map(|e| e.path().unwrap().components().collect::<PathBuf>())
            .filter(|p| {
                let name = p.file_name().unwrap().to_str().unwrap();
                [".mod", ".vmr", ".map", ".map.nc"]
                    .iter()
                    .any(|ext| name.ends_with(ext))
            })
            .map(|p| p.strip_prefix(".").map(|q| q.to_path_buf()).unwrap_or(p))
            .collect()
    }

    fn file_name(p: &Path) -> &str {
        p.file_name().unwrap().to_str().unwrap()
    }

    /// Unpack `tarball_name` and check that every prior file in it ends up in exactly one
    /// file set, that each set's files are for the same time and location, and that each set
    /// has the expected kind of .map file.
    fn check_tarball(tarball_name: &str, expected_maps: ExpectedMaps) {
        let tarball = tarball_path(tarball_name);
        let tmp = tempdir::TempDir::new("test-tarball-contents").unwrap();
        let contents = unpack_tarball(&tarball, tmp.path()).unwrap();

        let expected_files = list_prior_files_in_tarball(&tarball);
        let n_mod_files = expected_files
            .iter()
            .filter(|p| file_name(p).ends_with(".mod"))
            .count();
        assert!(n_mod_files > 0, "{tarball_name} contains no .mod files");
        assert_eq!(
            contents.0.len(),
            n_mod_files,
            "{tarball_name}: should have one file set per .mod file"
        );

        let mut found_files = BTreeSet::new();
        for set in contents.0.iter() {
            // The .mod file name is {prefix}_{datetime}_{lat}_{lon}.mod; the others must
            // have the same date/time and location.
            let mod_stem = file_name(&set.mod_file).strip_suffix(".mod").unwrap();
            let (lon, lat, datetime, _) = mod_stem.rsplitn(4, '_').collect_tuple().unwrap();
            let time_loc_suffix = format!("_{datetime}_{lat}_{lon}");
            let loc_time_suffix = format!("_{lat}_{lon}_{datetime}");

            assert!(
                file_name(&set.vmr_file).ends_with(&format!("{time_loc_suffix}.vmr")),
                "{tarball_name}: mismatched .vmr in {set:?}"
            );

            match expected_maps {
                ExpectedMaps::None => {
                    assert!(set.map_txt_file.is_none(), "{tarball_name}: {set:?}");
                    assert!(set.map_nc_file.is_none(), "{tarball_name}: {set:?}");
                }
                ExpectedMaps::Txt => {
                    let map = set
                        .map_txt_file
                        .as_deref()
                        .unwrap_or_else(|| panic!("{tarball_name}: missing .map file in {set:?}"));
                    assert!(
                        file_name(map).ends_with(&format!("{loc_time_suffix}.map")),
                        "{tarball_name}: mismatched .map in {set:?}"
                    );
                    assert!(set.map_nc_file.is_none(), "{tarball_name}: {set:?}");
                }
                ExpectedMaps::Nc => {
                    let map = set.map_nc_file.as_deref().unwrap_or_else(|| {
                        panic!("{tarball_name}: missing .map.nc file in {set:?}")
                    });
                    assert!(
                        file_name(map).ends_with(&format!("{loc_time_suffix}.map.nc")),
                        "{tarball_name}: mismatched .map.nc in {set:?}"
                    );
                    assert!(set.map_txt_file.is_none(), "{tarball_name}: {set:?}");
                }
            }

            let set_files = [
                Some(&set.mod_file),
                Some(&set.vmr_file),
                set.map_txt_file.as_ref(),
                set.map_nc_file.as_ref(),
            ];
            for f in set_files.into_iter().flatten() {
                assert!(f.exists(), "{tarball_name}: {} does not exist", f.display());
                let rel = f.strip_prefix(tmp.path()).unwrap().to_path_buf();
                assert!(
                    found_files.insert(rel),
                    "{tarball_name}: {} is in more than one file set",
                    f.display()
                );
            }
        }

        assert_eq!(
            found_files, expected_files,
            "{tarball_name}: files in the file sets do not match the files in the tarball"
        );
    }

    #[test]
    fn test_contents_ci_ggg_inputs() {
        check_tarball("ci_ggg_inputs_20250724.tgz", ExpectedMaps::None);
    }

    #[test]
    fn test_contents_ua_ggg_inputs() {
        check_tarball("ua_ggg_inputs_20250724.tgz", ExpectedMaps::Txt);
    }

    #[test]
    fn test_contents_flat_nc_map() {
        check_tarball("flat_nc_map.tgz", ExpectedMaps::Nc);
    }

    #[test]
    fn test_contents_flat_txt_map() {
        check_tarball("flat_txt_map.tgz", ExpectedMaps::Txt);
    }

    #[test]
    fn test_contents_tree_nc_map() {
        check_tarball("tree_nc_map.tgz", ExpectedMaps::Nc);
    }

    #[test]
    fn test_contents_tree_no_map() {
        check_tarball("tree_no_map.tgz", ExpectedMaps::None);
    }

    // The error cases start from a real tarball and then break its contents.

    /// Unpack `tarball_name` into a new temporary directory and return the directory and
    /// the paths of all files with extension `ext` in it.
    fn unpack_and_find(tarball_name: &str, ext: &str) -> (tempdir::TempDir, Vec<PathBuf>) {
        let tmp = tempdir::TempDir::new("test-tarball-contents").unwrap();
        unpack_tarball(&tarball_path(tarball_name), tmp.path()).unwrap();
        let mut files = Vec::new();
        list_files_recursive(tmp.path(), &mut files).unwrap();
        files.retain(|f| file_name(f).ends_with(ext));
        assert!(!files.is_empty(), "{tarball_name} has no {ext} files");
        (tmp, files)
    }

    #[test]
    fn test_contents_missing_vmr_errors() {
        let (tmp, vmrs) = unpack_and_find("ua_ggg_inputs_20250724.tgz", ".vmr");
        std::fs::remove_file(&vmrs[0]).unwrap();
        let err = TarballContents::from_extracted_dir(tmp.path()).unwrap_err();
        assert!(err.to_string().contains("missing .vmr"), "{err}");
    }

    #[test]
    fn test_contents_missing_mod_errors() {
        let (tmp, mods) = unpack_and_find("flat_nc_map.tgz", ".mod");
        std::fs::remove_file(&mods[0]).unwrap();
        let err = TarballContents::from_extracted_dir(tmp.path()).unwrap_err();
        assert!(err.to_string().contains("missing .mod"), "{err}");
    }

    #[test]
    fn test_contents_duplicate_mod_errors() {
        let (tmp, mods) = unpack_and_find("tree_nc_map.tgz", ".mod");
        let dup_dir = tmp.path().join("extra");
        std::fs::create_dir(&dup_dir).unwrap();
        std::fs::copy(&mods[0], dup_dir.join(mods[0].file_name().unwrap())).unwrap();
        let err = TarballContents::from_extracted_dir(tmp.path()).unwrap_err();
        assert!(err.to_string().contains("multiple .mod files"), "{err}");
    }

    #[test]
    fn test_contents_bad_name_errors() {
        let (tmp, maps) = unpack_and_find("flat_txt_map.tgz", ".map");
        std::fs::rename(&maps[0], maps[0].with_file_name("bad.map")).unwrap();
        let err = TarballContents::from_extracted_dir(tmp.path()).unwrap_err();
        assert!(err.to_string().contains("could not parse"), "{err}");
    }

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

    type FilesByName = BTreeMap<String, Vec<u8>>;
    type FilesByPath = BTreeMap<PathBuf, Vec<u8>>;

    /// Whether a file with this name should be in a tarball with the `layout` structure.
    /// Files that are not maps (.mod, .vmr) are always kept.
    fn layout_keeps_file(layout: StdOutputStructure, name: &str) -> bool {
        if name.ends_with(".map.nc") {
            layout.include_nc_map()
        } else if name.ends_with(".map") {
            layout.include_txt_map()
        } else {
            true
        }
    }

    /// Copy the test tarball `src_name` to a temporary directory as
    /// `{site_id}_ggg_inputs_20250724.tgz` (since flat -> tree takes the site ID from the
    /// file name), repack it to `new_layout`, and return the temporary directory (to keep it
    /// alive), the source tarball's files keyed by file name, and the output tarball's files
    /// keyed by path.
    fn repack_test_tarball(
        src_name: &str,
        site_id: &str,
        new_layout: StdOutputStructure,
    ) -> (tempdir::TempDir, FilesByName, FilesByPath) {
        let tmp = tempdir::TempDir::new("test-repack").unwrap();
        let tgz_in = tmp
            .path()
            .join(format!("{site_id}_ggg_inputs_20250724.tgz"));
        let tgz_out = tmp
            .path()
            .join("out")
            .join(format!("{site_id}_ggg_inputs_20250724.tgz"));
        std::fs::create_dir(tgz_out.parent().unwrap()).unwrap();
        std::fs::copy(tarball_path(src_name), &tgz_in).unwrap();

        repack_tarball(&tgz_in, &tgz_out, new_layout).unwrap();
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

    fn check_tree_to_flat(src_name: &str, new_layout: StdOutputStructure) {
        let (_tmp, src_files, out_files) = repack_test_tarball(src_name, "xx", new_layout);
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

    fn check_flat_to_tree(src_name: &str, new_layout: StdOutputStructure) {
        let site_id = "ci";
        let (_tmp, src_files, out_files) = repack_test_tarball(src_name, site_id, new_layout);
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

    #[test]
    fn test_repack_tree_no_map_to_flat_mod_vmr() {
        check_tree_to_flat("tree_no_map.tgz", StdOutputStructure::FlatModVmr);
    }

    #[test]
    fn test_repack_tree_txt_map_to_flat_all() {
        check_tree_to_flat("ua_ggg_inputs_20250724.tgz", StdOutputStructure::FlatAll);
    }

    #[test]
    fn test_repack_tree_txt_map_to_flat_mod_vmr_drops_map() {
        check_tree_to_flat("ua_ggg_inputs_20250724.tgz", StdOutputStructure::FlatModVmr);
    }

    #[test]
    fn test_repack_tree_nc_map_to_flat_nc_map() {
        check_tree_to_flat("tree_nc_map.tgz", StdOutputStructure::FlatAllMapNc);
    }

    #[test]
    fn test_repack_tree_nc_map_to_flat_mod_vmr_drops_map() {
        check_tree_to_flat("tree_nc_map.tgz", StdOutputStructure::FlatModVmr);
    }

    #[test]
    fn test_repack_flat_no_map_to_tree_mod_vmr() {
        check_flat_to_tree("ci_ggg_inputs_20250724.tgz", StdOutputStructure::TreeModVmr);
    }

    #[test]
    fn test_repack_flat_txt_map_to_tree_all() {
        check_flat_to_tree("flat_txt_map.tgz", StdOutputStructure::TreeAll);
    }

    #[test]
    fn test_repack_flat_txt_map_to_tree_mod_vmr_drops_map() {
        check_flat_to_tree("flat_txt_map.tgz", StdOutputStructure::TreeModVmr);
    }

    #[test]
    fn test_repack_flat_nc_map_to_tree_nc_map() {
        check_flat_to_tree("flat_nc_map.tgz", StdOutputStructure::TreeAllMapNc);
    }

    #[test]
    fn test_repack_flat_nc_map_to_tree_mod_vmr_drops_map() {
        check_flat_to_tree("flat_nc_map.tgz", StdOutputStructure::TreeModVmr);
    }
}

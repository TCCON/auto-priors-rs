//! Definitions of `ginput`'s output files and directory structures.
use std::{
    collections::BTreeMap,
    fmt::Display,
    io::{BufRead, BufReader},
    path::{Path, PathBuf},
};

use anyhow::Context;
use chrono::{NaiveDate, NaiveDateTime};
use itertools::Itertools;
use strum::VariantArray;

use crate::{
    config::Config,
    jobs::Job,
    stdsitejobs::site_id_and_date_from_std_tarball_name,
    utils::{self, parse_filename_datetime},
};

/// Represents the various kinds of files `ginput` can generate.
#[derive(Debug, Clone, Copy, PartialEq, Eq, strum::VariantArray)]
pub enum PriorFileKind {
    Mod,
    Vmr,
    MapTxt,
    MapNc,
}

impl Display for PriorFileKind {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, ".{}", self.extension())
    }
}

impl PriorFileKind {
    /// The extension associated with each file, without a leading "."
    fn extension(&self) -> &'static str {
        match self {
            PriorFileKind::Mod => "mod",
            PriorFileKind::Vmr => "vmr",
            PriorFileKind::MapTxt => "map",
            PriorFileKind::MapNc => "map.nc",
        }
    }

    /// Return the kind and stem (i.e., name without the suffix) of a file given its name (not full path).
    fn stem_from_name(name: &str) -> Option<(Self, &str)> {
        if let Some(stem) = name.strip_suffix(".map.nc") {
            Some((PriorFileKind::MapNc, stem))
        } else if let Some(stem) = name.strip_suffix(".map") {
            Some((PriorFileKind::MapTxt, stem))
        } else if let Some(stem) = name.strip_suffix(".mod") {
            Some((PriorFileKind::Mod, stem))
        } else if let Some(stem) = name.strip_suffix(".vmr") {
            Some((PriorFileKind::Vmr, stem))
        } else {
            None
        }
    }

    /// Return the glob pattern that would match this file kind in a given
    /// directory.
    ///
    /// If `date` is `Some(...)`, then the pattern will encode the date as well
    /// so that it only matches files for that date.
    pub fn glob_pat(&self, date: Option<NaiveDate>) -> String {
        if let Some(d) = date {
            format!("*{}??Z*.{}", d.format("%Y%m%d"), self.extension())
        } else {
            format!("*.{}", self.extension())
        }
    }

    /// Return the name that should be used for the bottom subdirectory
    /// of an output tree for this file kind.
    pub fn tree_subdir(&self) -> &'static str {
        match self {
            PriorFileKind::Mod => "vertical",
            PriorFileKind::Vmr => "vmrs-vertical",
            PriorFileKind::MapTxt | PriorFileKind::MapNc => "maps-vertical",
        }
    }

    /// Return the slice of file kinds that represent MAP-type files.
    pub fn map_file_kinds() -> &'static [Self] {
        &[Self::MapTxt, Self::MapNc]
    }
}

/// A trait used for types that represent an output file tree of `ginput` data.
pub trait GinputOutputTree {
    /// A description of the tree type and instance, used mainly for error messages.
    fn describe(&self) -> String;

    /// Return the list of files under this tree for a given site and (optionally) date.
    fn files_for_site(
        &self,
        site_id: &str,
        date: Option<NaiveDate>,
    ) -> anyhow::Result<Vec<FileSet>>;

    /// Return the name that should be used for the met type subdirectory of the
    /// output tree, e.g. "fpit", "it", etc.
    fn met_subdir_for_file_set(&self, files: &FileSet) -> anyhow::Result<String>;

    /// Return the job ID that can be used for the root of an output tree. If the
    /// job ID is not known, this can return 0 or a positive number.
    fn job_id(&self) -> i32;
}

/// Represents `ginput` output files extracted from an existing tarball.
///
/// This will make inferences of the met types and use a placeholder job ID.
pub struct ExtractedTarball {
    pub extract_dir: PathBuf,
    pub site_id: String,
    pub date: NaiveDate,
}

impl ExtractedTarball {
    pub(crate) fn extract(tarball: &Path, extract_dir: PathBuf) -> anyhow::Result<Self> {
        utils::unpack_tarball(tarball, &extract_dir)?;
        let (site_id, date) = site_id_and_date_from_std_tarball_name(tarball)?;
        Ok(Self {
            extract_dir,
            site_id,
            date,
        })
    }
}

impl GinputOutputTree for ExtractedTarball {
    fn describe(&self) -> String {
        format!("extracted tarball in {}", self.extract_dir.display())
    }

    fn files_for_site(
        &self,
        _site_id: &str,
        date: Option<NaiveDate>,
    ) -> anyhow::Result<Vec<FileSet>> {
        let mut files = vec![];

        for file_kind in PriorFileKind::VARIANTS {
            let file_pat = file_kind.glob_pat(date);
            let paths = glob::glob(&self.extract_dir.join("**").join(file_pat).to_string_lossy())
                .with_context(|| {
                format!(
                    "error constructing glob pattern for {file_kind} files under {}",
                    self.extract_dir.display()
                )
            })?;
            let these_files: Vec<PathBuf> = paths.try_collect().with_context(|| {
                format!(
                    "error listing {file_kind} files under {}",
                    self.extract_dir.display()
                )
            })?;
            files.extend(these_files);
        }
        file_sets_from_files(files.into_iter())
    }

    fn met_subdir_for_file_set(&self, files: &FileSet) -> anyhow::Result<String> {
        let met = infer_met_from_mod_file(&files.mod_file)?.unwrap_or_else(|| {
            log::warn!(
                "No met found in {}, defaulting to 'fpit' for the met subdir",
                files.mod_file.display()
            );
            "fpit".to_string()
        });
        Ok(met)
    }

    fn job_id(&self) -> i32 {
        0
    }
}

/// Infer the met subdir name to use for a given .mod file, either from its path
/// or its header.
///
/// Returns `None` if it cannot infer the met name.
fn infer_met_from_mod_file(mod_file: &Path) -> anyhow::Result<Option<String>> {
    // Prefer to infer the met subdir from the existing directory structure, if possible.
    // That way, we don't change that directory when we repack the tar file.
    // Only if we aren't in a tree structure do we infer it from the .mod file's header,
    // which might change the met subdir if the .mod file has mixed sources.
    if let Some(met) = infer_met_from_mod_file_path(mod_file)? {
        Ok(Some(met))
    } else {
        infer_met_from_mod_file_header(mod_file)
    }
}

/// Infer the met subdir name to use for a given .mod file from its path.
///
/// Returns `None` if the `.mod` does not appear to be in a tree layout.
fn infer_met_from_mod_file_path(mod_file: &Path) -> anyhow::Result<Option<String>> {
    if mod_file_in_tree(mod_file) {
        // We're in a tree format which should be met/site/vertical/*.mod, so infer the
        // met as the component 3 steps up
        let met_name = mod_file
            .canonicalize()?
            .ancestors()
            .nth(3)
            .and_then(|p| p.file_name())
            .map(|name| name.to_string_lossy().to_string());
        Ok(met_name)
    } else {
        Ok(None)
    }
}

/// Returns `true` if the `mod_file` is in a `ginput` output tree layout.
pub(crate) fn mod_file_in_tree(mod_file: &Path) -> bool {
    let parent_dir_name = mod_file
        .parent()
        .and_then(|p| p.file_name())
        .map(|name| name.to_string_lossy());
    parent_dir_name.is_some_and(|name| name == PriorFileKind::Mod.tree_subdir())
}

/// Infer the met subdir from the `.mod` file's header.
///
/// This will use the met from the first source line in the header.
/// If there are different mets on different lines, a warning is printed.
/// If it cannot find a source line (based on the presence of colons to split on),
/// it returns `None`.
fn infer_met_from_mod_file_header(mod_file: &Path) -> anyhow::Result<Option<String>> {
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
                    log::warn!(
                        "Multiple met source types in {}, using first one ({m}) for the met subdir",
                        mod_file.display()
                    );
                    break;
                }
            } else {
                met = Some(this_met.to_string());
            }
        }
    }
    Ok(met)
}

/// Wrapper around a [`Job`] that implements [`GinputOutputTree`].
///
/// Since [`Job`] requires a [`Config`] object to determine the output subdirectories,
/// this type wraps both a [`Job`] and [`Config`] reference together so that the
/// [`GinputOutputTree`] trait does not need to accept a &[`Config`] to its methods.
pub(crate) struct JobOutputTree<'j, 'c> {
    job: &'j Job,
    config: &'c Config,
}

impl<'j, 'c> JobOutputTree<'j, 'c> {
    pub(crate) fn new(job: &'j Job, config: &'c Config) -> Self {
        Self { job, config }
    }
}

impl<'j, 'c> GinputOutputTree for JobOutputTree<'j, 'c> {
    fn describe(&self) -> String {
        format!("job #{}", self.job.job_id)
    }

    fn files_for_site(
        &self,
        site_id: &str,
        date: Option<NaiveDate>,
    ) -> anyhow::Result<Vec<FileSet>> {
        let mut files = vec![];
        for file_kind in PriorFileKind::VARIANTS {
            let output_dirs = match file_kind {
                PriorFileKind::Mod => self.job.mod_output_dir(site_id, self.config),
                PriorFileKind::Vmr => self.job.vmr_output_dir(site_id, self.config),
                PriorFileKind::MapTxt | PriorFileKind::MapNc => {
                    self.job.map_output_dir(site_id, self.config)
                }
            }
            .with_context(|| {
                format!(
                    "error getting output dir for {file_kind} files for site '{site_id}' from {}",
                    self.describe()
                )
            })?;

            let glob_pat = file_kind.glob_pat(date);

            for out_dir in output_dirs {
                // We could probably do a glob like **/xx/**/{glob_pat}, but for now I'm keeping the original
                // way of doing things for job output that didn't rely on ** globs.
                let file_glob = glob::glob(&out_dir.join(&glob_pat).to_string_lossy())
                    .with_context(|| {
                        format!(
                            "error occurred while trying to make the glob pattern for {} files",
                            file_kind.extension()
                        )
                    })?;

                for file_res in file_glob {
                    let this_file = file_res.with_context(|| {
                        format!(
                            "error listing {file_kind} files for site '{site_id}' from {}",
                            self.describe()
                        )
                    })?;
                    files.push(this_file);
                }
            }
        }

        file_sets_from_files(files.into_iter())
    }

    fn met_subdir_for_file_set(&self, files: &FileSet) -> anyhow::Result<String> {
        let (_, key) = classify_prior_file(&files.mod_file)?.ok_or_else(|| {
            anyhow::anyhow!(
                "unable to classify {} as a ginput file",
                files.mod_file.display()
            )
        })?;
        self.job
            .get_output_subdir_for_date(self.config, key.datetime.date())
            .map(|s| s.to_string())
    }

    fn job_id(&self) -> i32 {
        self.job.job_id
    }
}

/// The files for a single date/time and location.
///
/// The MAP file types are optional since they may or may not be included.
#[derive(Debug, PartialEq)]
pub struct FileSet {
    pub(crate) mod_file: PathBuf,
    pub(crate) vmr_file: PathBuf,
    pub(crate) map_txt_file: Option<PathBuf>,
    pub(crate) map_nc_file: Option<PathBuf>,
}

impl IntoIterator for FileSet {
    type Item = (PriorFileKind, PathBuf);
    type IntoIter = std::iter::Flatten<std::array::IntoIter<Option<(PriorFileKind, PathBuf)>, 4>>;

    /// Turn the [`FileSet`] into an iterator over [`PriorFileKind`] and [`PathBuf`] pairs.
    fn into_iter(self) -> Self::IntoIter {
        [
            Some((PriorFileKind::Mod, self.mod_file)),
            Some((PriorFileKind::Vmr, self.vmr_file)),
            self.map_txt_file.map(|f| (PriorFileKind::MapTxt, f)),
            self.map_nc_file.map(|f| (PriorFileKind::MapNc, f)),
        ]
        .into_iter()
        .flatten()
    }
}

/// A builder for [`FileSet`]
#[derive(Debug, Default)]
pub(crate) struct PartialFileSet {
    pub(crate) mod_file: Option<PathBuf>,
    pub(crate) vmr_file: Option<PathBuf>,
    pub(crate) map_txt_file: Option<PathBuf>,
    pub(crate) map_nc_file: Option<PathBuf>,
}

impl PartialFileSet {
    /// Convert this into a proper [`FileSet`].
    ///
    /// Returns an error if the `.mod` or `.vmr` file were not set.
    pub(crate) fn finalize(self, key: &FileSetKey) -> anyhow::Result<FileSet> {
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

/// The date/time, latitude, and longitude strings from a prior file name,
/// e.g. ("2025072400Z", "65N", "148W").
#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord)]
pub(crate) struct FileSetKey {
    datetime: NaiveDateTime,
    lat: String,
    lon: String,
}

impl std::fmt::Display for FileSetKey {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "{} at {} {}", self.datetime, self.lat, self.lon)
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
pub(crate) fn classify_prior_file(
    file: &Path,
) -> anyhow::Result<Option<(PriorFileKind, FileSetKey)>> {
    let Some(name) = file.file_name().and_then(|n| n.to_str()) else {
        return Ok(None);
    };

    let Some((kind, stem)) = PriorFileKind::stem_from_name(name) else {
        return Ok(None);
    };

    // Split from the right so that the prefix may contain underscores.
    let parts: Option<(&str, &str, &str, &str)> = stem.rsplitn(4, '_').collect_tuple();
    let (datetime_str, lat, lon) = match (kind, parts) {
        (PriorFileKind::Mod | PriorFileKind::Vmr, Some((lon, lat, datetime, _prefix))) => {
            (datetime, lat, lon)
        }
        (PriorFileKind::MapTxt | PriorFileKind::MapNc, Some((datetime, lon, lat, _prefix))) => {
            (datetime, lat, lon)
        }
        (_, None) => anyhow::bail!("could not parse {kind} file name {}", file.display()),
    };

    let datetime = parse_filename_datetime(datetime_str).with_context(|| {
        format!(
            "unable to parse datetime string '{datetime_str}' from file name at {}",
            file.display()
        )
    })?;

    let lat_ok = lat.ends_with(['N', 'S']);
    let lon_ok = lon.ends_with(['E', 'W']);
    if !(lat_ok && lon_ok) {
        anyhow::bail!(
            "could not parse location from {kind} file name {}",
            file.display()
        );
    }

    let key = FileSetKey {
        datetime,
        lat: lat.to_string(),
        lon: lon.to_string(),
    };

    Ok(Some((kind, key)))
}

/// Recursively search `p` for .mod, .vmr, .map, and .map.nc files and group them into
/// [`FileSet`]s by their date/time, latitude, and longitude. Every group must have exactly
/// one .mod and one .vmr file; the .map and .map.nc files are optional, but at most one of
/// each is allowed. Files with other extensions are ignored.
pub(crate) fn file_sets_under_dir(p: &Path) -> anyhow::Result<Vec<FileSet>> {
    let mut files = Vec::new();
    utils::list_files_recursive(p, &mut files)?;
    file_sets_from_files(files.into_iter())
}

/// Given an iterator over [`PathBuf`]s, produce the collection of [`FileSet`]s
/// that represents the files listed in that iterator.
pub(crate) fn file_sets_from_files(
    files: impl Iterator<Item = PathBuf>,
) -> anyhow::Result<Vec<FileSet>> {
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
    Ok(sets)
}

#[cfg(test)]
mod tests {
    use std::collections::BTreeSet;

    use super::*;
    use crate::jobs::ginput_output::file_sets_under_dir;
    use crate::test_utils::test_data_orm_tarball_path;
    use itertools::Itertools;

    #[derive(Debug, Clone, Copy, PartialEq)]
    enum ExpectedMaps {
        None,
        Txt,
        Nc,
    }

    #[test]
    fn test_maps_same_subdir() {
        assert_eq!(
            PriorFileKind::MapTxt.tree_subdir(),
            PriorFileKind::MapNc.tree_subdir(),
            ".map and .map.nc files no longer have the same tree subdirectory. This assumption is used throughout the code; if it no longer holds, review uses of PriorFileKind::MapTxt.tree_subdir() and ::MapNc.tree_subdir()");
    }

    /// List the regular files in a tarball that should end up in a [`FileSet`], as paths
    /// relative to the extraction directory. This reads the archive directly so that it is
    /// independent of the directory walking in the tested code.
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
        let tarball = test_data_orm_tarball_path(tarball_name);
        let tmp = tempfile::TempDir::with_prefix("test-tarball-contents").unwrap();
        utils::unpack_tarball(&tarball, tmp.path()).unwrap();
        let contents = file_sets_under_dir(tmp.path()).unwrap();

        let expected_files = list_prior_files_in_tarball(&tarball);
        let n_mod_files = expected_files
            .iter()
            .filter(|p| file_name(p).ends_with(".mod"))
            .count();
        assert!(n_mod_files > 0, "{tarball_name} contains no .mod files");
        assert_eq!(
            contents.len(),
            n_mod_files,
            "{tarball_name}: should have one file set per .mod file"
        );

        let mut found_files = BTreeSet::new();
        for set in contents.iter() {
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
    fn unpack_and_find(tarball_name: &str, ext: &str) -> (tempfile::TempDir, Vec<PathBuf>) {
        let tmp = tempfile::TempDir::with_prefix("test-tarball-contents").unwrap();
        utils::unpack_tarball(&test_data_orm_tarball_path(tarball_name), tmp.path()).unwrap();
        let mut files = Vec::new();
        utils::list_files_recursive(tmp.path(), &mut files).unwrap();
        files.retain(|f| file_name(f).ends_with(ext));
        assert!(!files.is_empty(), "{tarball_name} has no {ext} files");
        (tmp, files)
    }

    #[test]
    fn test_contents_missing_vmr_errors() {
        let (tmp, vmrs) = unpack_and_find("ua_ggg_inputs_20250724.tgz", ".vmr");
        std::fs::remove_file(&vmrs[0]).unwrap();
        let err = file_sets_under_dir(tmp.path()).unwrap_err();
        assert!(err.to_string().contains("missing .vmr"), "{err}");
    }

    #[test]
    fn test_contents_missing_mod_errors() {
        let (tmp, mods) = unpack_and_find("flat_nc_map.tgz", ".mod");
        std::fs::remove_file(&mods[0]).unwrap();
        let err = file_sets_under_dir(tmp.path()).unwrap_err();
        assert!(err.to_string().contains("missing .mod"), "{err}");
    }

    #[test]
    fn test_contents_duplicate_mod_errors() {
        let (tmp, mods) = unpack_and_find("tree_nc_map.tgz", ".mod");
        let dup_dir = tmp.path().join("extra");
        std::fs::create_dir(&dup_dir).unwrap();
        std::fs::copy(&mods[0], dup_dir.join(mods[0].file_name().unwrap())).unwrap();
        let err = file_sets_under_dir(tmp.path()).unwrap_err();
        assert!(err.to_string().contains("multiple .mod files"), "{err}");
    }

    #[test]
    fn test_contents_bad_name_errors() {
        let (tmp, maps) = unpack_and_find("flat_txt_map.tgz", ".map");
        std::fs::rename(&maps[0], maps[0].with_file_name("bad.map")).unwrap();
        let err = file_sets_under_dir(tmp.path()).unwrap_err();
        assert!(err.to_string().contains("could not parse"), "{err}");
    }
}

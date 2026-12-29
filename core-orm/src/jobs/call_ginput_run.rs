//! Implements the interface to run `ginput` to generate priors
use std::path::{Path, PathBuf};

use anyhow::Context;
use chrono::NaiveDate;
use itertools::Itertools;

use crate::{
    config::Config,
    error::JobError,
    jobs::{
        get_runner_for_date, ginput_output::PriorFileKind, make_egi_tar_file_name,
        make_std_tar_file_name, send_job_completion_email, GinputHandle, Job, JobProcKey, MapFmt,
        TarChoice,
    },
    MySqlConn, PoolWrapper,
};

/// Spawn a thread to run `ginput` to generate priors.
pub fn start_priors_gen_job(pool: PoolWrapper, job: Job, config: Config) -> GinputHandle {
    tokio::spawn(async move { run_priors_gen_job(pool, job, config).await })
}

/// Set up the arguments and execute a `ginput` priors job.
async fn run_priors_gen_job(pool: PoolWrapper, mut job: Job, config: Config) -> anyhow::Result<()> {
    // This function must take an SQL pool rather than a connection because holding the
    // connection opening while long jobs run seems to cause a "connection reset by peer"
    // issue.
    log::info!(
        "Beginning job {} for dates {} to {}",
        job.job_id,
        job.start_date,
        job.end_date
    );
    let date_iter = crate::utils::DateIterator::new(vec![(job.start_date, job.end_date)]);

    for date in date_iter {
        // Use this connection just to get the arguments, running the priors for many
        // dates takes long enough for the connection to reset.
        let res = {
            let mut conn = pool.get_connection().await?;
            setup_ginput_args_for_date(&mut conn, date, &job, &config, true).await
        };
        let res = res.with_context(|| {
            format!(
                "Error occurred setting up arguments to run date {date} in job {}",
                job.job_id
            )
        });
        let ginput_args = res?;
        let runner =
            get_runner_for_date(Some(date), &job.processing_key, &config).with_context(|| {
                format!(
                    "Error occurred setting up inner runner for date {date} in job {}",
                    job.job_id
                )
            })?;
        log::info!("Running {date} for job {} using {runner}", job.job_id);
        runner
            .run_gen_priors_for_date(ginput_args, config.get_sim_delay())
            .await
            .with_context(|| {
                format!(
                    "Error occurred while running ginput for date {date} in job {}",
                    job.job_id
                )
            })?;
        check_map_files(&job, &config, date)
            .with_context(|| format!("Checking ginput output for job {} on {date}", job.job_id))?;
    }

    // Now we should be okay to get a connection from the pool for the rest of the function
    // since the rest of the function should be quick enough.
    let mut conn = pool.get_connection().await?;
    let (make_tarball, output_path) = match job.save_tarball {
        TarChoice::No => {
            let root_save_dir = &job.root_save_dir;
            let dir_basename = job.run_dir(true);
            (false, root_save_dir.join(dir_basename))
        }
        TarChoice::Yes => (true, make_std_tar_file_name(&mut conn, &job).await?),
        TarChoice::Egi => (true, make_egi_tar_file_name(&mut conn, &job).await?),
    };

    if !make_tarball {
        // NB: the run directory MUST be on the same file system for this to work, which is why run_dir()
        // is defined as a subdirectory of root_save_dir
        std::fs::rename(job.run_dir(false), &output_path).with_context(|| {
            format!(
                "Failed to move run directory for job {} to its download location",
                job.job_id
            )
        })?;
    } else {
        let job_dir = job.run_dir(false);
        if !job_dir.exists() {
            std::fs::create_dir_all(&job_dir)?;
        }
        let job_dir_name = job.run_dir(true);

        // Clever combination of tar archive builder and gzip compressor taken from
        // https://stackoverflow.com/a/46521163
        let tgz_file = std::fs::File::create(&output_path).with_context(|| {
            format!(
                "Error occurred trying to create the initial .tgz file for job {}",
                job.job_id
            )
        })?;
        let encoder = flate2::write::GzEncoder::new(tgz_file, flate2::Compression::default());
        let mut archive = tar::Builder::new(encoder);

        // ginput will output the .mod/.vmr/.map files into subdirectories, the only files directly in the
        // top directory will be the output logs and the args JSON. By appending only top level subdirectories,
        // we ensure that even if the met name in the top subdirectory changes, we get all the output files.
        for entry in std::fs::read_dir(&job_dir).with_context(|| {
            format!(
                "Error occurred while selecting output files for tarball in job {}",
                job.job_id
            )
        })? {
            let entry = entry.with_context(|| {
                format!(
                    "Error getting directory entry while making tarball for job {}",
                    job.job_id
                )
            })?;
            let src_path = entry.path();
            if src_path.is_dir() {
                let dest_path = src_path.file_name().with_context(|| {
                    format!(
                        "Error getting source directory file name from {} for job {}",
                        src_path.display(),
                        job.job_id
                    )
                })?;
                let dest_path = job_dir_name.join(dest_path);
                archive
                    .append_dir_all(dest_path, &src_path)
                    .with_context(|| {
                        format!(
                            "Error adding directory {} to tarball for job {}",
                            src_path.display(),
                            job.job_id
                        )
                    })?;
            }
        }

        let encoder = archive.into_inner().with_context(|| {
            format!(
                "Error occurred while trying to finalize tar archive for job {}",
                job.job_id
            )
        })?;

        // Unsure if this is needed, but doesn't seem to hurt
        encoder.finish().with_context(|| {
            format!(
                "Error occurred while trying to finalize the gzip compression for job {}",
                job.job_id
            )
        })?;

        std::fs::remove_dir_all(&job_dir).unwrap_or_else(|_| {
            log::warn!(
                "Failed to remove output directory for job {} after creating the tarball",
                job.job_id
            )
        });
    }

    job.set_completed(&mut conn, &output_path, None).await?;
    send_job_completion_email(&job, &config)?;
    Ok(())
}

/// A successful ginput exit does not guarantee that it wrote the requested maps.
fn check_map_files(job: &Job, config: &Config, date: NaiveDate) -> anyhow::Result<()> {
    let required: &[PriorFileKind] = match job.map_fmt {
        MapFmt::None => return Ok(()),
        MapFmt::Text => &[PriorFileKind::MapTxt],
        MapFmt::NetCDF => &[PriorFileKind::MapNc],
        MapFmt::TextAndNetCDF => PriorFileKind::map_file_kinds(),
    };

    // A job can span several met types and use one site ID for multiple locations.
    let met_dir = job
        .run_dir(false)
        .join(job.get_output_subdir_for_date(config, date)?);
    for site_id in job.site_id.iter().unique() {
        let site_dir = met_dir.join(site_id);
        let expected = count_files(&site_dir, date, PriorFileKind::Mod)?;
        if expected == 0 {
            continue;
        }
        for &kind in required {
            let found = count_files(&site_dir, date, kind)?;
            if found < expected {
                return Err(JobError::MissingMapFiles {
                    site_id: site_id.clone(),
                    date,
                    kind,
                    expected,
                    found,
                }
                .into());
            }
        }
    }
    Ok(())
}

fn count_files(site_dir: &Path, date: NaiveDate, kind: PriorFileKind) -> anyhow::Result<usize> {
    let dir = site_dir.join(kind.tree_subdir());
    let entries = match std::fs::read_dir(&dir) {
        Ok(entries) => entries,
        Err(e) if e.kind() == std::io::ErrorKind::NotFound => return Ok(0),
        Err(e) => return Err(e).with_context(|| format!("Reading {}", dir.display())),
    };
    let pattern = glob::Pattern::new(&kind.glob_pat(Some(date)))?;
    let mut count = 0;
    for entry in entries {
        let entry = entry?;
        if pattern.matches_path(Path::new(&entry.file_name())) && entry.file_type()?.is_file() {
            count += 1;
        }
    }
    Ok(count)
}

/// Arguments to pass to the ginput automation when generating output files.
#[derive(Debug, serde::Serialize)]
pub struct GinputAutomationArgs {
    /// This job's database ID number
    pub(super) job_id: i32,

    /// The value given to the --mode argument of ginput when creating `.mod` files,
    /// e.g., "fpit-eta" or "it-eta"
    pub(super) ginput_met_key: String,

    /// The first date to produce
    pub(super) start_date: NaiveDate,
    /// The date after the last date to produce; if omitted, only one day is generated.
    pub(super) end_date: Option<NaiveDate>,
    /// Path to the directory containing the met data, with Nv and Nx subdirectories.
    pub(super) met_path: PathBuf,
    /// Path to the directory containing the chemistry data, with an Nv subdirectory.
    pub(super) chem_path: PathBuf,
    /// Root directory under which ginput will write its output
    pub(super) save_path: PathBuf,
    /// List of site IDs to generate, must match the lons, lats, and alts.
    pub(super) site_ids: Vec<String>,
    /// List of longitudes (west as negative) to generate, must match the site IDs, lats, and alts.
    pub(super) site_lons: Vec<f32>,
    /// List of latitudes (south as negative) to generate, must match the site IDs, lats, and alts.
    pub(super) site_lats: Vec<f32>,
    /// List of altitudes to generate, must match the site IDs, lats, and alts. Usually just 0.
    pub(super) site_alts: Vec<f32>,

    /// Path to the climatological `.vmr` file to use as a basis for the extra gases in the outputs.
    /// Note that if omitted, `ginput` will fail if `GGGPATH` is not defined.
    pub(super) base_vmr_file: Option<PathBuf>,
    /// Path to a GGG levels file that defines the desired output levels for the `.vmr` files.
    pub(super) zgrid_file: Option<PathBuf>,
    /// Path to the file containing O2 global mean mole fractions; this is either produced by
    /// `ginput` or downloaded from tccondata.org.
    pub(super) o2_dmf_file: PathBuf,

    /// What kind(s) of MAP files to produce: "None", "Text", "NetCDF", or "TxtAndNc".
    pub(super) map_file_format: String,

    /// Number of threads `ginput` can use (mainly for numpy).
    pub(super) n_threads: u32,
}

/// Create the arguments structure to run `ginput` for the given date of the given job.
pub async fn setup_ginput_args_for_date(
    conn: &mut MySqlConn,
    date: NaiveDate,
    job: &Job,
    config: &Config,
    create_run_directory: bool,
) -> anyhow::Result<GinputAutomationArgs> {
    log::debug!("Job {}: Getting met key for job", job.job_id);
    let proc_cfg_key = if let JobProcKey::Specified(k) = &job.processing_key {
        k
    } else {
        let defaults = config
            .get_defaults_for_date(date)
            .map_err(|e| JobError::ConfigurationError(e.into()))?;
        &defaults.processing_configuration
    };

    log::debug!(
        "Job {}: Getting met and chem paths for met key '{proc_cfg_key}'",
        job.job_id
    );
    let (met_path, chem_path, ginput_met_key) = config
        .get_ginput_met_args(&proc_cfg_key)
        .map_err(|e| JobError::ConfigurationError(e))?;

    log::debug!("Job {}: Standardize site IDs, lats, and lons", job.job_id);
    let (site_ids, lats, lons) = job
        .lats_lons_sids_filled_for_date(conn, date)
        .await
        .map_err(|e| JobError::InvalidSiteLocation(e))?;

    let run_dir = job.run_dir(false);
    if create_run_directory {
        log::debug!("Job {}: setting up run directory", job.job_id);
        if !run_dir.exists() {
            std::fs::create_dir_all(&run_dir)?;
        }
    }

    let nlocs = lons.len();

    log::debug!("Job {}: creating automation arguments", job.job_id);
    let ginput_args = GinputAutomationArgs {
        job_id: job.job_id,
        ginput_met_key,
        start_date: date,
        end_date: None,
        met_path: met_path,
        chem_path: chem_path,
        save_path: run_dir,
        site_ids: site_ids,
        site_lats: lats,
        site_lons: lons,
        site_alts: vec![0.0; nlocs],
        base_vmr_file: config.data.base_vmr_file.to_owned(),
        zgrid_file: config.data.zgrid_file.to_owned(),
        o2_dmf_file: config.data.o2_file_path.to_owned(),
        map_file_format: job.map_fmt.to_string(),
        n_threads: config.execution.max_numpy_threads,
    };

    Ok(ginput_args)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::{jobs::JobState, test_utils::make_dummy_config};
    use std::fs;

    fn setup() -> (tempfile::TempDir, Config, Job) {
        let tmp = tempfile::tempdir().unwrap();
        let config = make_dummy_config(tmp.path().to_owned()).unwrap();
        let date = NaiveDate::from_ymd_opt(2023, 5, 31).unwrap();
        let job = Job {
            job_id: 1,
            state: JobState::Running,
            site_id: vec!["ua".to_string()],
            start_date: date,
            end_date: date + chrono::Days::new(2),
            lat: vec![None],
            lon: vec![None],
            email: None,
            delete_time: None,
            priority: 0,
            queue: "standard".into(),
            processing_key: JobProcKey::Default,
            root_save_dir: tmp.path().to_owned(),
            save_tarball: TarChoice::Yes,
            mod_fmt: Default::default(),
            vmr_fmt: Default::default(),
            map_fmt: MapFmt::TextAndNetCDF,
            submit_time: date.and_hms_opt(0, 0, 0).unwrap(),
            complete_time: None,
            output_file: None,
        };
        let site = job.run_dir(false).join("fpit/ua");
        fs::create_dir_all(site.join("vertical")).unwrap();
        fs::create_dir_all(site.join("vmrs-vertical")).unwrap();
        fs::write(site.join("vertical/FPIT_2023053100Z_65N_148W.mod"), "").unwrap();
        fs::write(site.join("vmrs-vertical/JL1_2023053100Z_65N_148W.vmr"), "").unwrap();
        (tmp, config, job)
    }

    #[test]
    fn missing_map_directory_only_fails_when_maps_are_requested() {
        let (_tmp, config, mut job) = setup();
        let date = job.start_date;
        let err = check_map_files(&job, &config, date).unwrap_err();
        assert!(matches!(
            err.downcast_ref::<JobError>(),
            Some(JobError::MissingMapFiles {
                site_id, date: day, kind: PriorFileKind::MapTxt, expected: 1, found: 0,
            }) if site_id == "ua" && *day == date
        ));
        job.map_fmt = MapFmt::None;
        check_map_files(&job, &config, date).unwrap();
    }

    #[test]
    fn checks_each_requested_format_independently() {
        let (_tmp, config, mut job) = setup();
        let date = job.start_date;
        let maps = job.run_dir(false).join("fpit/ua/maps-vertical");
        fs::create_dir(&maps).unwrap();
        for (extension, single_format, missing_kind) in [
            ("map", MapFmt::Text, PriorFileKind::MapNc),
            ("map.nc", MapFmt::NetCDF, PriorFileKind::MapTxt),
        ] {
            let path = maps.join(format!("ua_65N_148W_2023053100Z.{extension}"));
            fs::write(&path, "").unwrap();
            job.map_fmt = single_format;
            check_map_files(&job, &config, date).unwrap();
            job.map_fmt = MapFmt::TextAndNetCDF;
            let err = check_map_files(&job, &config, date).unwrap_err();
            assert!(matches!(
                err.downcast_ref::<JobError>(),
                Some(JobError::MissingMapFiles {
                    kind, expected: 1, found: 0, ..
                }) if *kind == missing_kind
            ));
            fs::remove_file(path).unwrap();
        }
        fs::write(maps.join("ua_65N_148W_2023053100Z.map"), "").unwrap();
        fs::write(maps.join("ua_65N_148W_2023053100Z.map.nc"), "").unwrap();
        check_map_files(&job, &config, date).unwrap();
    }

    #[test]
    fn counts_are_local_to_the_site_and_day() {
        let (_tmp, config, mut job) = setup();
        job.site_id.push("xx".into());
        job.lat.push(None);
        job.lon.push(None);
        job.map_fmt = MapFmt::NetCDF;
        let date = job.start_date.succ_opt().unwrap();
        let met = job.run_dir(false).join("it");
        for site in ["ua", "xx"] {
            fs::create_dir_all(met.join(site).join("maps-vertical")).unwrap();
        }
        let mods = met.join("xx/vertical");
        fs::create_dir(&mods).unwrap();
        for hour in ["00", "03"] {
            fs::write(mods.join(format!("IT_20230601{hour}Z_65N_148W.mod")), "").unwrap();
        }
        for file in [
            "xx/maps-vertical/xx_65N_148W_2023060100Z.map.nc",
            "xx/maps-vertical/xx_65N_148W_2023060203Z.map.nc",
            "ua/maps-vertical/ua_65N_148W_2023060103Z.map.nc",
        ] {
            fs::write(met.join(file), "").unwrap();
        }
        let err = check_map_files(&job, &config, date).unwrap_err();
        assert!(matches!(
            err.downcast_ref::<JobError>(),
            Some(JobError::MissingMapFiles {
                site_id, date: day, kind: PriorFileKind::MapNc, expected: 2, found: 1,
            }) if site_id == "xx" && *day == date
        ));
    }
}

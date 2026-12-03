//! Tests that the standard site manager creates tarballs in each of the output structures from
//! completed ginput output.
//!
//! These use real ginput output saved under `testing/ginput-tests/comparisons/expected-structure`
//! (produced by `test_site_job_run_ginput` in `site_job_service_tests.rs`) rather than running
//! ginput, so they are fast enough to run with the rest of the tests. The expected tarball contents
//! are derived from the files in that directory, so if it is regenerated (e.g., to include .map or
//! .map.nc files), these tests will check the new files without needing to be changed.
use std::{
    collections::{BTreeMap, BTreeSet},
    io::Read,
    path::{Path, PathBuf},
    sync::Arc,
};

use chrono::NaiveDate;
use orm::{
    config::ProcCfgKey,
    jobs::JobState,
    multiline_sql_init_pool,
    siteinfo::StdOutputStructure,
    stdsitejobs::StdSiteJobState,
    test_utils::{get_workspace_testing_dir, init_logging, make_dummy_config},
    utils::copy_dir_recursive,
    MySqlConn, PoolWrapper,
};
use tccon_priors_service::stdsitejobs;
use tokio::sync::mpsc;

/// The saved job to use: the std-geosfpit job for 2023-05-31, with output for sites "ci" and "oc".
const JOB_ID: i32 = 2;
const JOB_DIR_NAME: &str = "job000000002";
const PROC_KEY: &str = "std-geosfpit";
const MET_SUBDIR: &str = "fpit";
fn job_date() -> NaiveDate {
    NaiveDate::from_ymd_opt(2023, 5, 31).unwrap()
}
const DATE_NODASH: &str = "20230531";
const SITE_IDS: [&str; 2] = ["ci", "oc"];

/// Files keyed by their path, either inside a tarball or relative to the saved job directory.
type FilesByPath = BTreeMap<PathBuf, Vec<u8>>;

fn saved_job_dir() -> PathBuf {
    get_workspace_testing_dir()
        .join("ginput-tests")
        .join("comparisons")
        .join("expected-structure")
        .join(JOB_DIR_NAME)
}

#[tokio::test]
async fn test_tar_std_sites_flat_mod_vmr() {
    check_tarballs_for_layout(StdOutputStructure::FlatModVmr).await;
}

#[tokio::test]
async fn test_tar_std_sites_flat_all() {
    check_tarballs_for_layout(StdOutputStructure::FlatAll).await;
}

#[tokio::test]
async fn test_tar_std_sites_flat_all_map_nc() {
    check_tarballs_for_layout(StdOutputStructure::FlatAllMapNc).await;
}

#[tokio::test]
async fn test_tar_std_sites_tree_mod_vmr() {
    check_tarballs_for_layout(StdOutputStructure::TreeModVmr).await;
}

#[tokio::test]
async fn test_tar_std_sites_tree_all() {
    check_tarballs_for_layout(StdOutputStructure::TreeAll).await;
}

#[tokio::test]
async fn test_tar_std_sites_tree_all_map_nc() {
    check_tarballs_for_layout(StdOutputStructure::TreeAllMapNc).await;
}

/// Set up a completed standard site job using a copy of the saved ginput output, have the
/// standard site manager make the tarballs with both sites set to `layout`, and check the
/// tarballs, database rows, and job cleanup.
async fn check_tarballs_for_layout(layout: StdOutputStructure) {
    init_logging();
    let (pool, _test_db) = multiline_sql_init_pool!("sql/init_test_sites.sql");
    let mut conn = pool
        .get_connection()
        .await
        .expect("Should be able to get connection from the database pool");

    let tmp = tempfile::TempDir::with_prefix("std-site-tarball-test")
        .expect("Should be able to create a temporary directory");
    let job_output_dir = tmp.path().join(JOB_DIR_NAME);
    copy_dir_recursive(&saved_job_dir(), &job_output_dir);
    let tarball_root = tmp.path().join("std-tarballs");
    std::fs::create_dir(&tarball_root).expect("Should be able to create the tarball directory");

    let mut config = make_dummy_config(tmp.path().join("scratch"))
        .expect("Should be able to make the test configuration");
    config
        .processing_configuration
        .get_mut(&ProcCfgKey(PROC_KEY.to_string()))
        .expect("Test configuration should define the std-geosfpit processing configuration")
        .auto_tarball_dir = Some(tarball_root.clone());

    add_completed_job(&mut conn, tmp.path(), &job_output_dir, layout).await;

    let shared_config = Arc::new(tokio::sync::RwLock::new(config));
    let mut site_manager = make_stdsite_manager(pool.clone(), shared_config).await;
    site_manager
        .tar_std_sites_output()
        .await
        .expect("Making standard site tarballs should succeed");

    let saved_files = read_dir_files(&saved_job_dir());
    for site_id in SITE_IDS {
        let tarball = tarball_root
            .join(site_id)
            .join(format!("{site_id}_ggg_inputs_{DATE_NODASH}.tgz"));
        assert!(
            tarball.is_file(),
            "{layout}: tarball for {site_id} was not created at {}",
            tarball.display()
        );

        let expected = expected_tarball_files(&saved_files, site_id, layout);
        assert!(
            !expected.is_empty(),
            "{layout}: no files expected for {site_id}; check the saved job output"
        );
        let actual = read_tarball_files(&tarball);
        assert_eq!(
            actual.keys().collect::<Vec<_>>(),
            expected.keys().collect::<Vec<_>>(),
            "{layout}: wrong files in the {site_id} tarball"
        );
        for (path, data) in &actual {
            assert!(
                expected.get(path) == Some(data),
                "{layout}: contents of {} in the {site_id} tarball differ from the saved output",
                path.display()
            );
        }

        let (state, tarfile) = get_std_site_job_row(&mut conn, site_id).await;
        assert_eq!(
            state,
            StdSiteJobState::Complete as i8,
            "{layout}: standard site job row for {site_id} should be complete"
        );
        assert_eq!(
            tarfile.as_deref(),
            Some(tarball.to_str().unwrap()),
            "{layout}: standard site job row for {site_id} should point to its tarball"
        );
    }

    let job_state = sqlx::query_scalar!("SELECT state FROM Jobs WHERE job_id = ?", JOB_ID)
        .fetch_one(&mut *conn)
        .await
        .expect("Should be able to query the job state");
    assert_eq!(
        job_state,
        JobState::Cleaned as i8,
        "{layout}: job should be cleaned up after making all tarballs"
    );
    assert!(
        !job_output_dir.exists(),
        "{layout}: job output directory should be deleted after making all tarballs"
    );
}

/// Insert a completed job whose output is `job_output_dir` and in-progress standard site job
/// rows for both test sites pointing to it, and set both sites to use `layout`.
async fn add_completed_job(
    conn: &mut MySqlConn,
    save_dir: &Path,
    job_output_dir: &Path,
    layout: StdOutputStructure,
) {
    sqlx::query!("UPDATE StdSiteList SET output_structure = ?", layout)
        .execute(&mut *conn)
        .await
        .expect("Should be able to set the site output structures");

    // Mirrors the job that the standard site manager creates (see `add_jobs_for_pending_rows`):
    // default lat/lon, text .mod/.vmr, both map formats, and no tarball of the job output.
    sqlx::query!(
        r#"INSERT INTO Jobs (job_id, state, site_id, start_date, end_date, lat, lon, queue, priority,
                             processing_key, save_dir, save_tarball, mod_fmt, vmr_fmt, map_fmt,
                             submit_time, complete_time, output_file)
           VALUES (?, ?, ?, ?, ?, ?, ?, ?, 0, ?, ?, 0, 'Text', 'Text', 'TxtAndNc',
                   '2025-12-01 00:00:00', '2025-12-01 01:00:00', ?)"#,
        JOB_ID,
        JobState::Complete,
        r#"["ci", "oc"]"#,
        job_date(),
        job_date() + chrono::Duration::days(1),
        "[null, null]",
        "[null, null]",
        "std-sites",
        PROC_KEY,
        save_dir.to_str().unwrap(),
        job_output_dir.to_str().unwrap(),
    )
    .execute(&mut *conn)
    .await
    .expect("Should be able to insert the completed job");

    for site_id in SITE_IDS {
        sqlx::query!(
            r#"INSERT INTO StdSiteJobs (site, date, state, job, processing_key)
               SELECT id, ?, ?, ?, ? FROM StdSiteList WHERE site_id = ?"#,
            job_date(),
            StdSiteJobState::InProgress,
            JOB_ID,
            PROC_KEY,
            site_id,
        )
        .execute(&mut *conn)
        .await
        .expect("Should be able to insert the standard site job row");
    }
}

async fn get_std_site_job_row(conn: &mut MySqlConn, site_id: &str) -> (i8, Option<String>) {
    let row = sqlx::query!(
        "SELECT state, tarfile FROM v_StdSiteJobs WHERE site_id = ? AND date = ? AND processing_key = ?",
        site_id,
        job_date(),
        PROC_KEY,
    )
    .fetch_one(&mut *conn)
    .await
    .expect("Should be able to query the standard site job row");
    (row.state, row.tarfile)
}

/// From the saved job output, get the files that a tarball for `site_id` in `layout` should
/// contain, keyed by their path inside the tarball.
///
/// Which map files each layout includes is written out here rather than using
/// `StdOutputStructure::include_txt_map`/`include_nc_map` so this test does not depend on them.
fn expected_tarball_files(
    saved_files: &FilesByPath,
    site_id: &str,
    layout: StdOutputStructure,
) -> FilesByPath {
    let (is_tree, with_txt_map, with_nc_map) = match layout {
        StdOutputStructure::FlatModVmr => (false, false, false),
        StdOutputStructure::FlatAll => (false, true, false),
        StdOutputStructure::FlatAllMapNc => (false, false, true),
        StdOutputStructure::TreeModVmr => (true, false, false),
        StdOutputStructure::TreeAll => (true, true, false),
        StdOutputStructure::TreeAllMapNc => (true, false, true),
    };

    let site_dir = Path::new(MET_SUBDIR).join(site_id);
    saved_files
        .iter()
        .filter(|(rel_path, _)| rel_path.starts_with(&site_dir))
        .filter(|(rel_path, _)| {
            let name = rel_path.file_name().unwrap().to_str().unwrap();
            if !name.contains(DATE_NODASH) {
                false
            } else if name.ends_with(".map.nc") {
                with_nc_map
            } else if name.ends_with(".map") {
                with_txt_map
            } else {
                name.ends_with(".mod") || name.ends_with(".vmr")
            }
        })
        .map(|(rel_path, data)| {
            let tar_path = if is_tree {
                Path::new(JOB_DIR_NAME).join(rel_path)
            } else {
                PathBuf::from(rel_path.file_name().unwrap())
            };
            (tar_path, data.clone())
        })
        .collect()
}

/// Read all regular files in a tarball, keyed by path with any leading "./" removed.
fn read_tarball_files(tarball: &Path) -> FilesByPath {
    let file = std::fs::File::open(tarball).expect("Should be able to open the tarball");
    let mut archive = tar::Archive::new(flate2::read::GzDecoder::new(file));
    let mut files = BTreeMap::new();
    for entry in archive
        .entries()
        .expect("Should be able to read tarball entries")
    {
        let mut entry = entry.expect("Should be able to read a tarball entry");
        if !entry.header().entry_type().is_file() {
            continue;
        }
        let path = entry.path().unwrap().into_owned();
        let path = path.strip_prefix(".").unwrap_or(&path).to_path_buf();
        let mut data = Vec::new();
        entry
            .read_to_end(&mut data)
            .expect("Should be able to read a tarball entry's contents");
        let prev = files.insert(path.clone(), data);
        assert!(
            prev.is_none(),
            "{} appears more than once in {}",
            path.display(),
            tarball.display()
        );
    }
    files
}

/// Read all files under `dir`, keyed by path relative to `dir`.
fn read_dir_files(dir: &Path) -> FilesByPath {
    fn recurse(root: &Path, dir: &Path, files: &mut FilesByPath) {
        for entry in std::fs::read_dir(dir).expect("Should be able to read the directory") {
            let path = entry
                .expect("Should be able to read a directory entry")
                .path();
            if path.is_dir() {
                recurse(root, &path, files);
            } else {
                let data = std::fs::read(&path).expect("Should be able to read a file");
                files.insert(path.strip_prefix(root).unwrap().to_path_buf(), data);
            }
        }
    }

    let mut files = BTreeMap::new();
    recurse(dir, dir, &mut files);
    files
}

async fn make_stdsite_manager(
    pool: PoolWrapper,
    shared_config: Arc<tokio::sync::RwLock<orm::config::Config>>,
) -> stdsitejobs::StdSiteManager {
    let (_, rx) = mpsc::channel::<stdsitejobs::StdSiteMessage>(256);
    let error_handler = tccon_priors_service::error::ErrorHandler::Logging(
        tccon_priors_service::error::LoggingErrorHandler {},
    );
    stdsitejobs::StdSiteManager::new_with_pool(pool, shared_config, error_handler, rx).await
}

#[test]
fn test_saved_job_output_present() {
    // Guard against the saved output going missing: the tests above would fail anyway, but
    // with a less obvious message.
    let files: BTreeSet<_> = read_dir_files(&saved_job_dir()).into_keys().collect();
    for site_id in SITE_IDS {
        for subdir in ["vertical", "vmrs-vertical"] {
            let dir = Path::new(MET_SUBDIR).join(site_id).join(subdir);
            assert!(
                files.iter().any(|f| f.starts_with(&dir)),
                "saved job output has no files in {}",
                dir.display()
            );
        }
    }
}

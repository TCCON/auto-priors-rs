use std::{
    borrow::Cow,
    collections::HashMap,
    fmt::Display,
    path::{Path, PathBuf},
    str::FromStr,
};

use anyhow::Context;
use chrono::{NaiveDate, NaiveDateTime};
use clap::{self, Args, Subcommand};
use itertools::Itertools;
use log::{debug, info};
use orm::{
    config::Config,
    error::JobError,
    jobs::{FairShare, Job, JobState, MapFmt, ModFmt, TarChoice, VmrFmt},
    utils::DateIterator,
    MySqlConn,
};
use tabled::Tabled;

/// Manage ginput jobs
#[derive(Debug, Args)]
pub struct JobCli {
    #[clap(subcommand)]
    pub commands: JobActions,
}

#[derive(Debug, Subcommand)]
pub enum JobActions {
    /// Add a new job to the database
    Add(AddJobCli),

    /// Reset a job to pending, clearing any output
    Reset(ResetJobCli),

    /// Reset multiple jobs to pending, clearing any output
    BatchReset(BatchResetJobsCli),

    /// Delete a job, clearing any output
    Delete(DeleteJobCli),

    /// Delete output and update status of expired jobs
    CleanExpired(CleanExpiredCli),

    /// Delete output from jobs that errored
    CleanErrored(CleanErroredCli),

    /// Update deletion times for one or more jobs
    ChangeDeleteTime(ChangeDeleteTimeCli),

    /// Change the priority of a job
    SetPriority(SetPriorityCli),

    /// Print jobs in the database
    Print(PrintJobsCli),

    /// Describe the current state of the job
    Status(JobStatusCli),

    /// Output the JSON formatted ginput arguments for one or more jobs
    WriteGinputArgs(WriteGinputArgsCli),
}

#[derive(Debug, Args)]
#[clap(setting = clap::AppSettings::DeriveDisplayOrder)]
/// Add a job manually from the command line
pub struct AddJobCli {
    #[clap(long = "mod-fmt")]
    /// What format to output the .mod files in ("none" or "text").
    /// Default is "text".
    mod_fmt: Option<ModFmt>,
    #[clap(long = "vmr-fmt")]
    /// What format to output the .vmr files in ("none" or "text").
    /// Default is "text".
    vmr_fmt: Option<VmrFmt>,
    #[clap(long = "map-fmt")]
    /// What format to output the .map files in ("none", "text", or "netcdf").
    /// Default is "text".
    map_fmt: Option<MapFmt>,
    #[clap(short = 'p', long = "priority")]
    /// Priority to give this job; higher will be run before jobs with lower values.
    priority: Option<i32>,
    #[clap(long = "no-delete")]
    /// Never delete the output files from this job.
    no_delete: bool,
    #[clap(short = 't', long = "to-tarball")]
    /// Pack the output files from this job into a single tarball.
    to_tarball: bool,

    /// Pack the output files into an EGI-naming convention tarball.
    /// Mututally exclusive with --to-tarball
    #[clap(long)]
    egi_tarball: bool,

    /// Which queue to add the job to, if not given, then will use the submitted
    /// job queue defined in the config.
    #[clap(long)]
    queue: Option<String>,

    /// The two-letter site IDs used to identify the output in this job.
    /// Pass multiple site IDs as a comma-separated list. If multiple lat/lons
    /// are given, the number of site IDs must be 1 or equal to the number of
    /// lat/lons. If lat/lons are not given, then these site IDs must be recognized
    /// as standard sites.
    site_id: String,

    /// The first date to generate priors for (inclusive), in YYYY-MM-DD format.
    start_date: NaiveDate,

    /// The last date to generate priors for (exclusive), in YYYY-MM-DD format.
    end_date: NaiveDate,

    /// The email address to contact when the priors are ready
    email: String,

    #[clap(allow_hyphen_values = true)]
    /// The latitudes to generate priors for. May be omitted if all SITE_ID values are standard sites.
    /// Note that if a latitude is provided for any locations, it must be provided for ALL locations;
    /// there is no way to use the default standard site location for only some sites in a single submission.
    /// See help text for SITE_ID for information on the interaction between the number of site IDs and
    /// lat/lon coordinates.
    lat: Option<String>,

    #[clap(allow_hyphen_values = true)]
    /// The longitudes to generate priors for. Same caveats as latitudes apply, must have the same number of latitudes as longitudes.
    lon: Option<String>,
}

#[derive(Debug)]
pub struct AddJobArgs {
    site_id: Vec<String>,
    start_date: NaiveDate,
    end_date: NaiveDate,
    email: String,
    lat: Vec<Option<f32>>,
    lon: Vec<Option<f32>>,
    queue: Option<String>,
    mod_fmt: Option<ModFmt>,
    vmr_fmt: Option<VmrFmt>,
    map_fmt: Option<MapFmt>,
    priority: Option<i32>,
    delete_time: Option<NaiveDateTime>,
    save_dir: PathBuf,
    save_tarball: TarChoice,
}

/// Reset a job, deleting a run directory or output, and setting its status to 'pending'
#[derive(Debug, Args)]
pub struct ResetJobCli {
    /// The job ID to reset
    id: i32,
}

pub async fn reset_job(db: &mut orm::MySqlConn, clargs: ResetJobCli) -> anyhow::Result<()> {
    orm::jobs::Job::reset_job_with_id(db, clargs.id).await?;
    println!("Reset job #{}", clargs.id);
    Ok(())
}

/// Reset all jobs in a particular state, optionally in a specific queue
#[derive(Debug, Args)]
pub struct BatchResetJobsCli {
    /// Only reset jobs in this state
    #[clap(short='s', long, default_value_t=JobState::Errored)]
    state: JobState,

    /// Only reset jobs in this queue
    #[clap(long)]
    queue: Option<String>,

    /// Print the jobs that would be reset, rather than actually resetting them
    #[clap(short = 'd', long)]
    dry_run: bool,
}

pub async fn batch_reset_jobs_cli(
    conn: &mut orm::MySqlConn,
    cli: BatchResetJobsCli,
) -> anyhow::Result<()> {
    batch_reset_jobs(conn, cli.state, cli.queue.as_deref(), cli.dry_run).await
}

pub async fn batch_reset_jobs(
    conn: &mut orm::MySqlConn,
    state: JobState,
    queue: Option<&str>,
    dry_run: bool,
) -> anyhow::Result<()> {
    let jobs = Job::get_jobs_in_state(conn, state).await?;
    for job in jobs {
        if queue.is_some_and(|q| job.queue != q) {
            continue;
        }

        if dry_run {
            println!("Would reset job #{}", job.job_id);
        } else {
            match Job::reset_job_with_id(conn, job.job_id).await {
                Ok(_) => info!("Reset job #{}", job.job_id),
                Err(e) => log::error!("Error resetting job #{}: {e}", job.job_id),
            }
        }
    }
    Ok(())
}

#[derive(Debug, Args)]
/// Delete a job from the command line
pub struct DeleteJobCli {
    /// The job ID to delete.
    id: i32,
}

pub async fn delete_job(db: &mut orm::MySqlConn, clargs: DeleteJobCli) -> anyhow::Result<()> {
    let n_deleted = orm::jobs::Job::delete_job_with_id(db, clargs.id).await?;
    println!("Deleted {n_deleted} job(s)");
    Ok(())
}

/// Change the priority of a job
#[derive(Debug, Args)]
pub struct SetPriorityCli {
    /// The job ID to update
    id: i32,

    /// The new priority to give this job
    #[clap(allow_hyphen_values = true)]
    new_priority: i32,

    /// By default, only jobs that are pending can have their priority updated
    /// (because it will only affect them). Use this flag to allow changing any
    /// job's priority.
    #[clap(short = 'a', long)]
    allow_any_state: bool,
}

/// Output the JSON-formatted ginput arguments for one or more jobs.
///
/// This is intended for offline testing/debugging. Normally, these JSON
/// files will be written as part of the service running jobs.
#[derive(Debug, Args)]
pub struct WriteGinputArgsCli {
    /// The ID numbers of the job or jobs to output arguments for
    job_ids: Vec<i32>,

    /// If this is given, the JSON files that would be used to run
    /// the requested jobs will be written to this directory. Otherwise,
    /// they will all be printed to stdout. Note that piping the standard
    /// output to a file will only create a valid JSON file if you choose
    /// a single job with a single date, since each date for each job gets
    /// its own JSON object.
    #[clap(short = 'o', long)]
    output_dir: Option<PathBuf>,
}

pub async fn set_job_priority_cli(
    conn: &mut MySqlConn,
    args: SetPriorityCli,
) -> anyhow::Result<()> {
    let res = Job::set_priority_by_id(args.id, conn, args.new_priority, args.allow_any_state).await;
    match res {
        Ok(_) => Ok(()),
        Err(orm::error::JobPriorityError::StateNotPending) => Err(anyhow::anyhow!(
            "{}. To allow changing this job's priority, use --allow-any-state.",
            orm::error::JobPriorityError::StateNotPending
        )),
        Err(e) => Err(e.into()),
    }
}

impl AddJobArgs {
    fn convert_from_clargs(clargs: AddJobCli, config: &Config) -> Result<Self, anyhow::Error> {
        if clargs.lat.is_none() != clargs.lon.is_none() {
            anyhow::bail!("lat and lon must be both given or neither given");
        }
        let site_ids = orm::jobs::Job::parse_site_id_str(&clargs.site_id)?;

        let lat = orm::jobs::Job::parse_lat_str(&clargs.lat.unwrap_or("".to_owned()))
            .context("Problem with given latitude.")?;
        let lon = orm::jobs::Job::parse_lon_str(&clargs.lon.unwrap_or("".to_owned()))
            .context("Problem with given longitude.")?;
        let (site_ids, lat, lon) = orm::jobs::Job::expand_site_lat_lon(site_ids, lat, lon)?;

        let delete_time = if clargs.no_delete {
            None
        } else {
            let now = chrono::Local::now().naive_local();
            Some(now + chrono::Duration::hours(config.execution.hours_to_keep as i64))
        };

        let save_tarball = if clargs.to_tarball && clargs.egi_tarball {
            anyhow::bail!("Cannot have both --to-tarball and --egi-tarball");
        } else if clargs.to_tarball {
            TarChoice::Yes
        } else if clargs.egi_tarball {
            TarChoice::Egi
        } else {
            TarChoice::No
        };

        let save_dir = config.execution.output_path.clone();

        Ok(Self {
            site_id: site_ids,
            start_date: clargs.start_date,
            end_date: clargs.end_date,
            email: clargs.email,
            lat: lat,
            lon: lon,
            queue: clargs.queue,
            mod_fmt: clargs.mod_fmt,
            vmr_fmt: clargs.vmr_fmt,
            map_fmt: clargs.map_fmt,
            priority: clargs.priority,
            delete_time: delete_time,
            save_dir: save_dir,
            save_tarball: save_tarball,
        })
    }
}

pub async fn add_job(
    db: &mut orm::MySqlConn,
    clargs: AddJobCli,
    config: &Config,
) -> anyhow::Result<()> {
    let args = AddJobArgs::convert_from_clargs(clargs, config)?;
    let id = Job::add_job_from_args(
        db,
        args.site_id,
        args.start_date,
        args.end_date,
        args.save_dir,
        Some(args.email),
        args.lat,
        args.lon,
        &args
            .queue
            .unwrap_or_else(|| config.execution.submitted_job_queue.clone()),
        args.mod_fmt,
        args.vmr_fmt,
        args.map_fmt,
        args.priority,
        args.delete_time,
        Some(args.save_tarball),
    )
    .await?;
    println!("Added new job, ID = {id}");
    Ok(())
}

/// Delete output for jobs whose delete time has passed and set their
/// status to "cleaned".
#[derive(Debug, Args)]
pub struct CleanExpiredCli {
    /// Do not actually delete output or change status, just print what would occur.
    #[clap(short = 'd', long)]
    dry_run: bool,
}

pub async fn clean_expired_jobs_cli(
    conn: &mut MySqlConn,
    args: CleanExpiredCli,
) -> anyhow::Result<()> {
    Job::clean_up_expired_jobs(conn, args.dry_run).await
}

/// Delete any existing output for jobs that errored. The job remains in the
/// database
#[derive(Debug, Args)]
pub struct CleanErroredCli {
    /// The earliest submission date to delete, only jobs with a submission
    /// time of or after midnight of this date will have their output deleted
    #[clap(short = 's', long)]
    not_before: Option<NaiveDate>,

    /// The last (exclusive) date to delete, only jobs with a submission time
    /// before midnight on this date will have their output deleted.
    #[clap(short = 'e', long)]
    not_after: Option<NaiveDate>,

    /// Do not actually delete output, only print which jobs' output will be
    /// deleted
    #[clap(short = 'd', long)]
    dry_run: bool,
}

pub async fn clean_errored_jobs_cli(
    conn: &mut MySqlConn,
    args: CleanErroredCli,
) -> anyhow::Result<()> {
    clean_errored_jobs(conn, args.not_before, args.not_after, args.dry_run).await
}

pub async fn clean_errored_jobs(
    conn: &mut MySqlConn,
    not_before: Option<NaiveDate>,
    not_after: Option<NaiveDate>,
    dry_run: bool,
) -> anyhow::Result<()> {
    let not_before = not_before.map(|d| d.and_hms_opt(0, 0, 0).unwrap());
    let not_after = not_after.map(|d| d.and_hms_opt(0, 0, 0).unwrap());
    let errored_jobs = Job::get_jobs_in_state(conn, orm::jobs::JobState::Errored)
        .await
        .context("Error occured getting the list of errors jobs")?;

    for job in errored_jobs {
        if let Some(start) = not_before {
            if job.submit_time < start {
                continue;
            }
        }

        if let Some(end) = not_after {
            if job.submit_time >= end {
                continue;
            }
        }

        if dry_run {
            println!("Would clean up output for job #{}", job.job_id);
        } else {
            job.delete_output_and_run_dir().with_context(|| {
                format!("Error occured cleaning up output for job #{}", job.job_id)
            })?;
            println!("Output for job #{} cleaned up", job.job_id);
        }
    }

    Ok(())
}

#[derive(Debug)]
pub enum JobStateFilter {
    Any,
    PendingAndRunning,
    Only(Vec<JobState>),
}

impl JobStateFilter {
    /// Return `true` if only searching for pending and running jobs. If so, we can do a
    /// more optimized search for jobs, since the Job query function has a special case
    /// for that subset which only queries those jobs in the database.
    pub fn pending_running_only(&self) -> bool {
        match self {
            JobStateFilter::Any => false,
            JobStateFilter::PendingAndRunning => true,
            JobStateFilter::Only(states) => {
                states.len() == 2
                    && states.contains(&JobState::Pending)
                    && states.contains(&JobState::Running)
            }
        }
    }
}

impl Display for JobStateFilter {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            JobStateFilter::Any => write!(f, "any"),
            JobStateFilter::PendingAndRunning => write!(f, "default"),
            JobStateFilter::Only(states) => {
                for (i, s) in states.iter().enumerate() {
                    if i > 0 {
                        write!(f, ",")?;
                    }
                    write!(f, "{s}")?;
                }
                Ok(())
            }
        }
    }
}

impl FromStr for JobStateFilter {
    type Err = JobError;

    fn from_str(s: &str) -> Result<Self, Self::Err> {
        let s_lower = s.to_lowercase();
        if s_lower == "all" {
            return Ok(Self::Any);
        }

        if s_lower == "default" {
            return Ok(Self::PendingAndRunning);
        }

        let states: Vec<_> = s.split(',').map(|x| JobState::from_str(x)).try_collect()?;

        Ok(Self::Only(states))
    }
}

impl Default for JobStateFilter {
    fn default() -> Self {
        Self::PendingAndRunning
    }
}

/// Print out jobs, either in a table or with more details
#[derive(Debug, Args)]
pub struct PrintJobsCli {
    /// Print out details descriptions of all matching jobs, rather than a table.
    /// Note that this is the only way to get all the information about jobs; many
    /// fields are omitted from the table to keep its width reasonable.
    #[clap(short = 'd', long)]
    details: bool,

    /// List jobs in certain states. The default is pending and running. Other valid
    /// strings are "all" (all jobs), "pending" or "p", "running" or "r", "complete" or "d",
    /// "errored" or "e", and "cleaned" or "x". This has no effect if --job-id is specified.
    #[clap(short='s', long, default_value_t = JobStateFilter::default())]
    states: JobStateFilter,

    /// Shorthand for --states=all. Mutually exclusive with --states.
    #[clap(long, conflicts_with = "states")]
    all: bool,

    /// Limit to certain job IDs, repeat this argument to specify multiple
    /// job IDs. If given, these jobs will be displayed regardless of their
    /// state (i.e. --states will have no effect).
    #[clap(short = 'j', long)]
    job_id: Vec<i32>,

    /// Limit jobs to those submitted on or after this date
    #[clap(short = 'a', long)]
    submitted_after: Option<NaiveDate>,

    /// Limit jobs to those submitted before this date
    #[clap(short = 'b', long)]
    submitted_before: Option<NaiveDate>,

    /// Limit jobs to those submitted under this email. Use "NONE" to filter for jobs submitted without an email.
    #[clap(short = 'e', long)]
    submitter_email: Option<String>,
}

pub async fn print_jobs_table_cli(
    conn: &mut MySqlConn,
    config: &Config,
    args: PrintJobsCli,
) -> anyhow::Result<()> {
    let states = if args.all {
        JobStateFilter::Any
    } else {
        args.states
    };

    print_jobs_table(
        conn,
        config,
        args.details,
        states,
        args.job_id.as_slice(),
        (args.submitted_after, args.submitted_before),
        args.submitter_email.as_deref(),
    )
    .await
}

pub async fn print_jobs_table(
    conn: &mut MySqlConn,
    config: &Config,
    detailed: bool,
    state_filter: JobStateFilter,
    job_ids: &[i32],
    submit_date_range: (Option<NaiveDate>, Option<NaiveDate>),
    submit_email: Option<&str>,
) -> anyhow::Result<()> {
    let state_filter = if !job_ids.is_empty() {
        JobStateFilter::Any
    } else {
        state_filter
    };

    let jobs = Job::get_jobs_list(conn, state_filter.pending_running_only()).await?;

    // Because the filtering is kind of specific to this function, we'll do it in Rust here
    // rather than as specific SQL queries.
    let submit_start = submit_date_range.0.map(|d| d.and_hms_opt(0, 0, 0).unwrap());
    let submit_end = submit_date_range.1.map(|d| d.and_hms_opt(0, 0, 0).unwrap());

    let jobs = jobs
        .into_iter()
        .filter(|j| {
            if let Some(start) = submit_start {
                if j.submit_time < start {
                    return false;
                }
            }

            if let Some(end) = submit_end {
                if j.submit_time >= end {
                    return false;
                }
            }

            if !job_ids.is_empty() {
                if !job_ids.contains(&j.job_id) {
                    return false;
                }
            }

            if let Some(filter_email) = submit_email {
                return j.email.as_deref().unwrap_or("NONE") == filter_email;
            }

            if let JobStateFilter::Only(states) = &state_filter {
                return states.contains(&j.state);
            }

            return true;
        })
        .map(|mut j| {
            // Email should be the only field where a used string is
            // stored. Carriage returns mess up the table, so escape them.
            j.email = j.email.map(|s| s.replace('\r', "\\r"));
            j
        });

    if detailed {
        let mut at_least_one = false;
        for job in jobs {
            // We could still have the fair share policies add their extra information,
            // but since those have to do with order, right now it doesn't seem as useful
            // for the detail view.
            println!("{}", job.verbose_display());
            at_least_one = true;
        }
        if !at_least_one {
            println!("No jobs matching given criteria.");
        }
    } else {
        let jobs = jobs.collect_vec();
        let mut table = make_jobs_table(conn, config, jobs).await?;
        let table = table.with(orm::utils::std_table_options());
        println!("{table}");
    }

    Ok(())
}

async fn make_jobs_table(
    conn: &mut MySqlConn,
    config: &Config,
    jobs: Vec<Job>,
) -> anyhow::Result<tabled::Table> {
    // This gets a little complicated, because we want to group the jobs by queue, and have each queue's fair share
    // object get all the jobs at once. That way it can order them correctly, and avoid having to query the database
    // for each job. (For example, the pseudo-round robin policy can get the penalties from the database once, and just
    // apply them to each job.) We'll probably want to return a CliTableJob or something that has (1) the order of that
    // job in its queue as an i64 (finished jobs first with i64::MIN, then running with 0, then pending with >0 - or maybe
    // this should be an enum?), the job itself, and any extra fields as a hashmap. This will need to use tabled::Builder
    // to allow for arbitrary numbers of records from the hashmap.
    //
    // Then to interleave the queues; we implement a custom orderer that does all of one "category" (finished, running, pending)
    // for each queue in a block. For example, print all the "std-sites" finished first, then all the "submitted" finished,
    // then "std-sites" running, "submitted" running, "std-sites" pending, and "submitted" pending.
    let mut builder = tabled::builder::Builder::with_capacity(jobs.len());
    let mut header = Job::headers();
    let mut grouped_jobs = group_jobs_by_queue_and_state(jobs);

    for (queue, queue_jobs) in grouped_jobs.iter_mut() {
        let these_jobs = std::mem::take(&mut queue_jobs.finished);
        make_jobs_table_helper(conn, config, queue, these_jobs, &mut header, &mut builder).await?;
    }
    for (queue, queue_jobs) in grouped_jobs.iter_mut() {
        let these_jobs = std::mem::take(&mut queue_jobs.running);
        make_jobs_table_helper(conn, config, queue, these_jobs, &mut header, &mut builder).await?;
    }
    for (queue, queue_jobs) in grouped_jobs.iter_mut() {
        let these_jobs = std::mem::take(&mut queue_jobs.pending);
        make_jobs_table_helper(conn, config, queue, these_jobs, &mut header, &mut builder).await?;
    }
    builder.insert_record(0, header);
    Ok(builder.build())
}

async fn make_jobs_table_helper(
    conn: &mut MySqlConn,
    config: &Config,
    queue: &str,
    these_jobs: Vec<Job>,
    header: &mut Vec<Cow<'static, str>>,
    builder: &mut tabled::builder::Builder,
) -> anyhow::Result<()> {
    let fs_policy = config
        .get_queue(queue)
        .map(|q| q.fair_share_policy)
        .unwrap_or(orm::config::FairSharePolicy::default());
    let display_jobs = fs_policy
        .order_jobs_for_display(conn, queue, these_jobs)
        .await?;

    // This is ugly by necessity: `row` starts with the job fields, then we make sure it is long
    // enough to handle all the known fields. Only then do we extend the header and row if there
    // are new fields we haven't seen yet. We do it this way to avoid iterating through the jobs
    // twice: when `header` is initialized, we don't know what extra fields the different queues'
    // fair share policies might want to add.
    for (job, extra_fields) in display_jobs {
        let mut row = job.fields();
        row.resize_with(header.len(), || Cow::from("".to_string()));
        for (col, val) in extra_fields {
            if let Some(idx) = header.iter().position(|el| el == col) {
                row[idx] = Cow::from(val);
            } else {
                header.push(Cow::from(col));
                row.push(Cow::from(val));
            }
        }
        builder.push_record(row);
    }
    Ok(())
}

pub async fn create_ginput_args_json_cli(
    conn: &mut MySqlConn,
    config: &Config,
    clargs: WriteGinputArgsCli,
) -> anyhow::Result<()> {
    create_ginput_args_json(conn, config, &clargs.job_ids, clargs.output_dir.as_deref()).await
}

pub async fn create_ginput_args_json(
    conn: &mut MySqlConn,
    config: &Config,
    job_ids: &[i32],
    output_dir: Option<&Path>,
) -> anyhow::Result<()> {
    for jid in job_ids {
        let job = Job::get_job_with_id(conn, *jid)
            .await
            .with_context(|| format!("Error getting job ID = {jid}"))?;

        let date_iter = DateIterator::new_one_range(job.start_date, job.end_date);
        for date in date_iter {
            let ginput_args = orm::jobs::call_ginput_run::setup_ginput_args_for_date(
                conn, date, &job, config, false,
            )
            .await
            .with_context(|| format!("Error creating arguments for job ID = {jid}"))?;
            if let Some(output_path) = output_dir {
                let date_fmt = date.format("%Y%m%d");
                let args_file = output_path.join(format!("ginput_args_job{jid}_{date_fmt}.json"));
                let args_file_h = std::fs::File::create(&args_file).with_context(|| {
                    format!("Error creating arguments file {}", args_file.display())
                })?;
                serde_json::to_writer_pretty(args_file_h, &ginput_args).with_context(|| {
                    format!("Error writing arguments file {}", args_file.display())
                })?;
                info!(
                    "Wrote arguments for job ID = {jid} on {date} to {}",
                    args_file.display()
                );
            } else {
                let s = serde_json::to_string_pretty(&ginput_args).with_context(|| {
                    format!("Error creating arguments JSON string for job ID = {jid} on {date}")
                })?;
                println!("{s}");
            }
        }
    }

    Ok(())
}

#[derive(Debug, Default)]
struct JobStateGroups {
    finished: Vec<Job>,
    running: Vec<Job>,
    pending: Vec<Job>,
}

fn group_jobs_by_queue_and_state(jobs: Vec<Job>) -> HashMap<String, JobStateGroups> {
    let mut grouped_jobs: HashMap<String, JobStateGroups> = HashMap::new();
    for job in jobs {
        let this_queue = &job.queue;
        if !grouped_jobs.contains_key(this_queue) {
            grouped_jobs.insert(this_queue.to_string(), JobStateGroups::default());
        }

        let state_groups = grouped_jobs
            .get_mut(this_queue)
            .expect("Any queue must have its groups inserted in the hash map");

        match job.state {
            JobState::Pending => state_groups.pending.push(job),
            JobState::Running => state_groups.running.push(job),
            JobState::Complete | JobState::Errored | JobState::Cleaned => {
                state_groups.finished.push(job)
            }
        }
    }
    grouped_jobs
}

#[derive(Debug, Args)]
pub struct JobStatusCli {
    /// ID number of the job to check the status of
    job_id: i32,
}

pub async fn print_job_status_cli(conn: &mut MySqlConn, args: JobStatusCli) -> anyhow::Result<()> {
    print_job_status(conn, args.job_id).await
}

pub async fn print_job_status(conn: &mut MySqlConn, job_id: i32) -> anyhow::Result<()> {
    let job = orm::jobs::Job::get_job_with_id(conn, job_id)
        .await
        .context("Error occurred while retrieving the job from the database")?;

    let run_dir = job.run_dir(false);
    println!("Job {}:", job.job_id);
    // Loop through the ginput run args JSON files; they will be created for each day as it is run,
    // so we can use the first one's creation/modification time to get when the job started as well
    // as their presence to count how many days are done or in progress.
    let (start_time, ndays) = orm::utils::DateIterator::new_one_range(job.start_date, job.end_date)
        .fold((None, 0), |(time, n), date| {
            let run_args_file = orm::jobs::run_arg_file(&run_dir, date);
            // Creation time would be better, but I found the ccycle filesystem
            // doesn't provide that
            match orm::utils::get_file_modification_time(&run_args_file) {
                Ok(ctime) => {
                    let new_time = time
                        .map(|t| if t < ctime { t } else { ctime })
                        .unwrap_or(ctime);
                    (Some(new_time), n + 1)
                }
                Err(e) => {
                    debug!("While querying run arguments for {date}: {e}");
                    (time, n)
                }
            }
        });

    if let Some(start_time) = start_time {
        let run_dur = chrono::Local::now() - start_time;
        println!(
            "  Started at {}, running for {}",
            start_time.format("%Y-%m-%d %H:%M:%S"),
            orm::utils::duration_string(run_dur)
        );
        let total_ndays = (job.end_date - job.start_date).num_days();
        println!("  Generating day {ndays} of {total_ndays}");
    } else if job.state.is_over() {
        println!("  Job is finished.");
        if let Some(p) = job.output_file {
            println!("  Output to {}", p.display());
        } else {
            println!("  No output.");
        }
        return Ok(());
    } else {
        println!(
            "  Job not yet executing (no run args files under {}).",
            run_dir.display()
        );
        return Ok(());
    }

    // Also count the .mod, .vmr, and .map files output; if the output directory is cleaned up,
    // we'll have already returned.
    let (nmod, nvmr, nmap) = walkdir::WalkDir::new(&run_dir)
        .into_iter()
        .filter_entry(|entry| {
            entry
                .file_name()
                .to_str()
                .map(|s| !s.starts_with("."))
                .unwrap_or(true)
        })
        .fold((0, 0, 0), |(mods, vmrs, maps), entry| {
            if let Ok(entry) = entry {
                let name = entry.file_name().to_str().unwrap_or("");
                if name.ends_with(".mod") {
                    (mods + 1, vmrs, maps)
                } else if name.ends_with(".vmr") {
                    (mods, vmrs + 1, maps)
                } else if name.ends_with(".map") || name.ends_with(".map.nc") {
                    (mods, vmrs, maps + 1)
                } else {
                    (mods, vmrs, maps)
                }
            } else {
                (mods, vmrs, maps)
            }
        });

    println!("  Output files so far: {nmod} .mod / {nvmr} .vmr / {nmap} .map or .map.nc");
    println!("  under {}", run_dir.display());

    Ok(())
}

#[derive(Debug, Args)]
pub struct ChangeDeleteTimeCli {
    /// Time to update jobs to. If not given, then will be computed
    /// as now plus the configured delay
    #[clap(short = 't', long)]
    delete_time: Option<NaiveDateTime>,

    /// Job IDs to update.
    #[clap(short = 'j', long)]
    job_id: Vec<i32>,

    /// The name of a queue; if given, jobs with a NULL deletion time in
    /// that queue will have their deletion time updated. This works as
    /// an intersection with --job-id
    #[clap(short = 'n', long)]
    null_in_queue: Option<String>,

    /// Set this to only print what will happen.
    #[clap(short = 'd', long)]
    dry_run: bool,
}

pub async fn change_jobs_delete_time_cli(
    conn: &mut MySqlConn,
    config: &Config,
    args: ChangeDeleteTimeCli,
) -> anyhow::Result<()> {
    change_jobs_delete_time(
        conn,
        config,
        args.delete_time,
        &args.job_id,
        args.null_in_queue.as_deref(),
        args.dry_run,
    )
    .await
}

pub async fn change_jobs_delete_time(
    conn: &mut MySqlConn,
    config: &Config,
    delete_time: Option<NaiveDateTime>,
    job_ids: &[i32],
    null_in_queue: Option<&str>,
    dry_run: bool,
) -> anyhow::Result<()> {
    let jobs = if let Some(queue) = null_in_queue {
        Job::get_jobs_in_queue(conn, queue, None).await?
    } else {
        Job::get_jobs_list(conn, false).await?
    };

    let delete_time = Some(delete_time.unwrap_or_else(|| {
        let now = chrono::Local::now().naive_local();
        now + chrono::Duration::hours(config.execution.hours_to_keep.into())
    }));

    let mut nchanged = 0;
    for job in jobs {
        if null_in_queue.is_some() && job.delete_time.is_some() {
            continue;
        }

        if !job_ids.is_empty() && !job_ids.contains(&job.job_id) {
            continue;
        }

        if dry_run {
            println!(
                "Would change delete time on job {} from {:?} to {:?}",
                job.job_id, job.delete_time, delete_time
            );
        } else {
            Job::set_delete_time_by_id(job.job_id, conn, delete_time).await?;
            debug!("Updated deletion time for job {}", job.job_id);
        }
        nchanged += 1;
    }
    info!(
        "{nchanged} jobs deletion times updated to {}",
        delete_time.unwrap()
    );
    Ok(())
}

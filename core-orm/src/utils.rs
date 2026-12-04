use std::{
    fmt::Display,
    io::Read,
    path::{Path, PathBuf},
    str::FromStr,
};

use anyhow::Context;
use chrono::{Duration, NaiveDate, NaiveDateTime};
use itertools::Itertools;

/// Return `true` if two (possibly open ended) date ranges overlap
///
/// Note that this assumes that the end date is exclusive, thus if
/// one ranges end date is equal to the other's start date, the
/// result is `false`:
///
/// ```
/// use chrono::NaiveDate;
/// use tccon_priors_orm::utils::date_ranges_overlap;
///
/// let d1 = NaiveDate::from_ymd_opt(2010, 1, 1);
/// let d2 = NaiveDate::from_ymd_opt(2010, 2, 1);
///
/// assert_eq!(date_ranges_overlap(d1, d2, d2, None), false);
/// ```
///
/// # Parameters
/// * `r1_start`, `r2_start` - first date in each range.
/// * `r1_end`, `r2_end` - last date (exclusive) in each range. If the range is
///   open-ended, pass `None`.
///
/// # Returns
/// `true` if the ranges overlap by at least 1 day, `false` otherwise.
pub fn date_ranges_overlap(
    r1_start: Option<NaiveDate>,
    r1_end: Option<NaiveDate>,
    r2_start: Option<NaiveDate>,
    r2_end: Option<NaiveDate>,
) -> bool {
    DateRangeOverlap::classify(r1_start, r1_end, r2_start, r2_end).has_overlap()
}

pub fn date_range_contains(
    r1_start: Option<NaiveDate>,
    r1_end: Option<NaiveDate>,
    r2_start: Option<NaiveDate>,
    r2_end: Option<NaiveDate>,
) -> bool {
    let cls = DateRangeOverlap::classify(r1_start, r1_end, r2_start, r2_end);
    if let DateRangeOverlap::AContainsB = cls {
        true
    } else {
        false
    }
}

/// Given two possibly open date ranges, return the intersection of them
/// (i.e. the range of dates included in both). Returns an `Err` if the
/// ranges do not overlap.
pub fn get_date_range_intersection(
    r1_start: Option<NaiveDate>,
    r1_end: Option<NaiveDate>,
    r2_start: Option<NaiveDate>,
    r2_end: Option<NaiveDate>,
) -> Result<(Option<NaiveDate>, Option<NaiveDate>), &'static str> {
    let cls = DateRangeOverlap::classify(r1_start, r1_end, r2_start, r2_end);
    match cls {
        DateRangeOverlap::AContainsB => Ok((r2_start, r2_end)),
        DateRangeOverlap::AInsideB => Ok((r1_start, r1_end)),
        DateRangeOverlap::AEndsInB => Ok((r2_start, r1_end)),
        DateRangeOverlap::AStartsInB => Ok((r1_start, r2_end)),
        DateRangeOverlap::AEqualsB => Ok((r1_start, r1_end)),
        DateRangeOverlap::None => Err("Date ranges do not overlap"),
    }
}

#[derive(Debug, PartialEq, Eq, Clone, Copy)]
pub enum DateRangeOverlap {
    /// The second date range is fully within the first, meaning that all dates from the second are also in the first
    AContainsB,

    /// The first date range is fully within the second, meaning that all dates from the first are also in the second
    AInsideB,

    /// The end of the first date range overlaps with the start of the second. This does *not* includes the case where
    /// the start dates are the same in both ranges and the first range ends before the second (that is considered
    /// `AContainsB`). Note that the end date of the first must be greater than (not equal to) the start date of the
    /// second, as date range end dates are assumed to be exclusive.
    AEndsInB,

    /// The start of the first date range overlaps the end of the second. This does *not* include the case where the
    /// end dates are the same in both ranges and the first starts after the second (that is considered `AContainsB`).
    /// Note that the end date of the second must be greater than (not equal to) the start date of the first, as end
    /// dates are assumed to be exclusive.
    AStartsInB,

    /// The bounds of both date ranges are exactly the same.
    AEqualsB,

    /// There is no overlap between the two date ranges; if the end date of one range equals the start date
    /// of another, that is no overlap because date ranges are assumed to be exclusive.
    None,
}

impl DateRangeOverlap {
    pub fn has_overlap(&self) -> bool {
        self != &Self::None
    }

    pub fn classify(
        r1_start: Option<NaiveDate>,
        r1_end: Option<NaiveDate>,
        r2_start: Option<NaiveDate>,
        r2_end: Option<NaiveDate>,
    ) -> Self {
        match (r1_start, r1_end, r2_start, r2_end) {
            (None, None, None, None) => DateRangeOverlap::AEqualsB,
            (None, None, None, Some(_)) => DateRangeOverlap::AContainsB,
            (None, None, Some(_), None) => DateRangeOverlap::AContainsB,
            (None, None, Some(_), Some(_)) => DateRangeOverlap::AContainsB,
            (None, Some(_), None, None) => DateRangeOverlap::AEndsInB,
            (None, Some(e1), None, Some(e2)) => {
                if e1 == e2 {
                    DateRangeOverlap::AEqualsB
                } else if e1 < e2 {
                    DateRangeOverlap::AInsideB
                } else {
                    DateRangeOverlap::AContainsB
                }
            }
            (None, Some(e1), Some(s2), None) => {
                if e1 <= s2 {
                    DateRangeOverlap::None
                } else {
                    DateRangeOverlap::AEndsInB
                }
            }
            (None, Some(e1), Some(s2), Some(e2)) => {
                if e1 <= s2 {
                    DateRangeOverlap::None
                } else if e1 > s2 && e1 < e2 {
                    DateRangeOverlap::AEndsInB
                } else {
                    DateRangeOverlap::AContainsB
                }
            }
            (Some(_), None, None, None) => DateRangeOverlap::AStartsInB,
            (Some(s1), None, None, Some(e2)) => {
                if s1 >= e2 {
                    DateRangeOverlap::None
                } else {
                    DateRangeOverlap::AStartsInB
                }
            }
            (Some(s1), None, Some(s2), None) => {
                if s1 == s2 {
                    DateRangeOverlap::AEqualsB
                } else if s1 < s2 {
                    DateRangeOverlap::AContainsB
                } else {
                    DateRangeOverlap::AInsideB
                }
            }
            (Some(s1), None, Some(s2), Some(e2)) => {
                if s1 <= s2 {
                    DateRangeOverlap::AContainsB
                } else if s1 < e2 {
                    DateRangeOverlap::AStartsInB
                } else {
                    DateRangeOverlap::None
                }
            }
            (Some(_), Some(_), None, None) => DateRangeOverlap::AInsideB,
            (Some(s1), Some(e1), None, Some(e2)) => {
                if e2 <= s1 {
                    DateRangeOverlap::None
                } else if e1 <= e2 {
                    DateRangeOverlap::AInsideB
                } else {
                    DateRangeOverlap::AStartsInB
                }
            }
            (Some(s1), Some(e1), Some(s2), None) => {
                if s2 >= e1 {
                    DateRangeOverlap::None
                } else if s1 >= s2 {
                    DateRangeOverlap::AInsideB
                } else {
                    DateRangeOverlap::AEndsInB
                }
            }
            (Some(s1), Some(e1), Some(s2), Some(e2)) => {
                if s1 == s2 && e1 == e2 {
                    DateRangeOverlap::AEqualsB
                } else if s1 <= s2 && e1 >= e2 {
                    DateRangeOverlap::AContainsB
                } else if s1 < s2 && e1 > s2 && e1 <= e2 {
                    DateRangeOverlap::AEndsInB
                } else if s1 > s2 && s1 < e2 && e1 > e2 {
                    DateRangeOverlap::AStartsInB
                } else if s1 >= e2 || s2 >= e1 {
                    DateRangeOverlap::None
                } else {
                    DateRangeOverlap::AInsideB
                }
            }
        }
    }
}

/// An iterator over one or more date ranges.
///
/// Note that this should always be constructed through one of the `new*`
/// methods, rather than directly. Doing so ensures that invalid ranges are
/// always filtered out.
pub struct DateIterator {
    date_ranges: Vec<(NaiveDate, NaiveDate)>,
    curr_date: Option<NaiveDate>,
    range_idx: usize,
    not_before: Option<NaiveDate>,
    not_after: Option<NaiveDate>,
    first: bool,
}

impl DateIterator {
    /// Create a new date iterator over one or more date ranges
    ///
    /// The input `date_ranges` is a vector of tuples each containing two [`NaiveDate`]s. Each tuple defines
    /// the start and end date of a date range (end date is exclusive).
    ///
    /// # Example
    /// ```
    /// use chrono::NaiveDate;
    /// use tccon_priors_orm::utils::DateIterator;
    ///
    /// let ranges = vec![
    ///     (NaiveDate::from_ymd_opt(2010,1,1).unwrap(), NaiveDate::from_ymd_opt(2010,1,3).unwrap()),
    ///     (NaiveDate::from_ymd_opt(2010,1,30).unwrap(), NaiveDate::from_ymd_opt(2010,2,2).unwrap()),
    /// ];
    ///
    /// let iter_dates: Vec<_> = DateIterator::new(ranges).collect();
    /// let expected_dates = vec![
    ///     NaiveDate::from_ymd_opt(2010,1,1).unwrap(),
    ///     NaiveDate::from_ymd_opt(2010,1,2).unwrap(),
    ///     NaiveDate::from_ymd_opt(2010,1,30).unwrap(),
    ///     NaiveDate::from_ymd_opt(2010,1,31).unwrap(),
    ///     NaiveDate::from_ymd_opt(2010,2,1).unwrap(),
    /// ];
    ///
    /// assert_eq!(iter_dates, expected_dates);
    /// ```
    pub fn new(date_ranges: Vec<(NaiveDate, NaiveDate)>) -> Self {
        let date_ranges = Self::filter_empty_ranges(date_ranges);
        Self {
            date_ranges,
            curr_date: None,
            range_idx: 0,
            not_before: None,
            not_after: None,
            first: true,
        }
    }

    pub fn new_one_range(start_date: NaiveDate, end_date: NaiveDate) -> Self {
        Self::new(vec![(start_date, end_date)])
    }

    pub fn new_empty() -> Self {
        Self::new(vec![])
    }

    /// Create a new date iterator that will skip dates before and/or after given dates
    ///
    /// # Inputs
    /// - `date_ranges`: same as for [`new`]
    /// - `not_before`: if this is `Some(date)` then the iterator will start on `date`
    /// - `not_after`: if this is `Some(date)` then the iterator will stop on the *day before* `date`
    pub fn new_with_bounds(
        date_ranges: Vec<(NaiveDate, NaiveDate)>,
        not_before: Option<NaiveDate>,
        not_after: Option<NaiveDate>,
    ) -> Self {
        let date_ranges = Self::filter_empty_ranges(date_ranges);
        Self {
            date_ranges,
            curr_date: None,
            range_idx: 0,
            not_before,
            not_after,
            first: true,
        }
    }

    pub fn expected_length(&self) -> usize {
        let mut ndays = 0;
        for (range_start, range_end) in self.date_ranges.iter() {
            let start = self.not_before.unwrap_or(*range_start).max(*range_start);
            let end = self.not_after.unwrap_or(*range_end).min(*range_end);
            let range_ndays = (end - start).num_days();
            if range_ndays > 0 {
                ndays += range_ndays as usize;
            }
        }
        ndays
    }

    fn filter_empty_ranges(
        date_ranges: Vec<(NaiveDate, NaiveDate)>,
    ) -> Vec<(NaiveDate, NaiveDate)> {
        // This is necessary because having a range where the end date is <= the start date incorrectly
        // causes the main loop to iterator the first date, regardless. The logic to advance dates is
        // complex enough it's easier just to filter out invalid ranges.
        date_ranges.into_iter().filter(|(a, b)| b > a).collect_vec()
    }
}

impl Iterator for DateIterator {
    type Item = NaiveDate;

    fn next(&mut self) -> Option<Self::Item> {
        if self.date_ranges.is_empty() {
            return None;
        }

        loop {
            if self.first {
                self.curr_date = Some(self.date_ranges[0].0);
                self.first = false;
            } else if let Some(d) = self.curr_date {
                let next_date = d + Duration::days(1);
                let is_range_end = next_date == self.date_ranges[self.range_idx].1;
                if is_range_end && self.range_idx == self.date_ranges.len() - 1 {
                    self.curr_date = None;
                } else if is_range_end {
                    self.range_idx += 1;
                    self.curr_date = Some(self.date_ranges[self.range_idx].0);
                } else {
                    self.curr_date = Some(next_date);
                }
            }

            if let Some(d) = self.curr_date {
                let before_start = self.not_before.map_or(false, |b| d < b);
                let after_end = self.not_after.map_or(false, |a| d >= a);
                if !before_start && !after_end {
                    break;
                }
            } else {
                break;
            }
        }

        self.curr_date
    }
}

/// Return the earlier of two optional dates, treating `None` like an infinitely late date.
pub fn earlier_opt_end_date(d1: Option<NaiveDate>, d2: Option<NaiveDate>) -> Option<NaiveDate> {
    match (d1, d2) {
        (None, None) => None,
        (Some(a), None) => Some(a),
        (None, Some(b)) => Some(b),
        (Some(a), Some(b)) => Some(a.min(b)),
    }
}

/// Return the earlier of two optional dates, treating `None` like an infinitely early date.
pub fn earlier_opt_start_date(d1: Option<NaiveDate>, d2: Option<NaiveDate>) -> Option<NaiveDate> {
    match (d1, d2) {
        (Some(a), Some(b)) => Some(a.min(b)),
        // If either is None, then the result is None - treat None like infinity
        _ => None,
    }
}

/// Return the later of two optional dates, treating `None` like an infinitely late date.
pub fn later_opt_end_date(d1: Option<NaiveDate>, d2: Option<NaiveDate>) -> Option<NaiveDate> {
    match (d1, d2) {
        (Some(a), Some(b)) => Some(a.max(b)),
        // If either is None, then the result is None - treat None like infinity
        _ => None,
    }
}

/// Return the later of two optional dates, treating `None` like an infinitely early date.
pub fn later_opt_start_date(d1: Option<NaiveDate>, d2: Option<NaiveDate>) -> Option<NaiveDate> {
    match (d1, d2) {
        (None, None) => None,
        (Some(a), None) => Some(a),
        (None, Some(b)) => Some(b),
        (Some(a), Some(b)) => Some(a.max(b)),
    }
}

/// Check that a user-provided end date is after the start date OR set the default end date
pub fn check_start_end_date(
    start_date: NaiveDate,
    end_date: Option<NaiveDate>,
) -> anyhow::Result<NaiveDate> {
    if let Some(ed) = end_date {
        if ed <= start_date {
            return Err(anyhow::Error::msg(
                "end_date must be at least one day after the start_date",
            ));
        } else {
            return Ok(ed);
        }
    } else {
        return Ok(start_date + Duration::days(1));
    };
}

/// Parse a datetime in YYYYMMDDHHZ (year/month/day/hour + literal "Z") format.
///
/// This is the format used in `ginput` file names, but `chrono` cannot easily parse it
/// due to the missing minutes.
pub fn parse_filename_datetime(datetime_str: &str) -> anyhow::Result<NaiveDateTime> {
    let mut parsed = chrono::format::Parsed::new();
    let items = chrono::format::StrftimeItems::new("%Y%m%d%HZ");
    chrono::format::parse(&mut parsed, datetime_str, items)
        .with_context(|| format!("invalid format for ginput file datetime '{datetime_str}', did not match expected format of YYYYMMDDHHZ"))?;
    parsed.set_minute(0)?;
    // seconds default to 0, but minute is required.
    parsed.to_naive_datetime_with_offset(0)
        .with_context(|| format!("invalid format for ginput file datetime '{datetime_str}', could not convert to final datetime"))
}

/// Format `lat` (with south as negative) as a string using "N" or "S" and the `prec` digits after the decimal.
pub fn format_lat_str(lat: f32, prec: u8) -> String {
    let ns = if lat >= 0.0 { "N" } else { "S" };
    let lat = lat.abs();
    match prec {
        0 => format!("{lat:.0}{ns}"),
        1 => format!("{lat:.1}{ns}"),
        2 => format!("{lat:.2}{ns}"),
        3 => format!("{lat:.3}{ns}"),
        4 => format!("{lat:.4}{ns}"),
        5 => format!("{lat:.5}{ns}"),
        6 => format!("{lat:.6}{ns}"),
        7 => format!("{lat:.7}{ns}"),
        _ => unimplemented!("precision > 7 not implemented"),
    }
}

/// Format `lon` (with west as negative) as a string using "E" or "W" and the `prec` digits after the decimal.
pub fn format_lon_str(lon: f32, prec: u8) -> String {
    let lon = if lon > 180.0 { lon - 360.0 } else { lon };
    let ew = if lon >= 0.0 { "E" } else { "W" };
    let lon = lon.abs();
    match prec {
        0 => format!("{lon:.0}{ew}"),
        1 => format!("{lon:.1}{ew}"),
        2 => format!("{lon:.2}{ew}"),
        3 => format!("{lon:.3}{ew}"),
        4 => format!("{lon:.4}{ew}"),
        5 => format!("{lon:.5}{ew}"),
        6 => format!("{lon:.6}{ew}"),
        7 => format!("{lon:.7}{ew}"),
        _ => unimplemented!("precision > 7 not implemented"),
    }
}

/// Helper function to default boolean fields to true during deserialization
pub fn default_true() -> bool {
    true
}

/// Convert text from hardwrapped to softwrapped.
///
/// The resulting text will assume that a newline followed
/// by non-blank text was there to wrap the text to fit
/// some width. Such single newlines are replaced with a space.
/// Blank lines indicate a proper paragraph break.
pub fn softwrap<R: std::io::BufRead>(reader: R, buf: &mut String) -> std::io::Result<()> {
    let mut found_blank = false;
    let mut needs_space = false;

    for line in reader.lines() {
        let line = line?;
        let line = line.trim();
        if needs_space {
            buf.push_str(" ");
        }

        if line.is_empty() {
            found_blank = true;
            needs_space = false;
        } else if found_blank {
            buf.push_str(&format!("\n\n{line}"));
            found_blank = false;
            needs_space = true;
        } else {
            buf.push_str(line);
            needs_space = true;
        }
    }

    Ok(())
}

pub enum BuilderValue<T> {
    Unset,
    Invalid,
    Set(T),
}

impl<T> BuilderValue<T> {
    pub fn is_unset(&self) -> bool {
        if let Self::Unset = self {
            true
        } else {
            false
        }
    }

    pub fn is_invalid(&self) -> bool {
        if let Self::Invalid = self {
            true
        } else {
            false
        }
    }

    pub fn is_set(&self) -> bool {
        if let Self::Set(_) = self {
            true
        } else {
            false
        }
    }
}

impl<T> Default for BuilderValue<T> {
    fn default() -> Self {
        Self::Unset
    }
}

#[derive(Debug)]
pub struct ParseInputBoolError(String);

impl Display for ParseInputBoolError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "Given string ('{}') was not any of 'true', 'yes', 'y', 'false', 'no', 'n' (ignoring case)", self.0)
    }
}

pub fn parse_bool_str(s: &str) -> Result<bool, ParseInputBoolError> {
    match s.to_ascii_lowercase().as_str() {
        "true" | "yes" | "y" => Ok(true),
        "false" | "no" | "n" => Ok(false),
        _ => Err(ParseInputBoolError(s.to_string())),
    }
}

pub fn table_to_std_string(mut tab: tabled::Table) -> String {
    let table_config =
        tabled::settings::Settings::default().with(tabled::settings::Style::markdown());
    tab.with(table_config);
    tab.to_string()
}

pub fn to_std_table<I, T>(iter: I) -> String
where
    I: IntoIterator<Item = T>,
    T: tabled::Tabled,
{
    tabled::Table::new(iter)
        .with(std_table_options())
        .to_string()
}

pub fn std_table_options() -> tabled::settings::Settings<
    tabled::settings::Settings,
    tabled::settings::Style<
        (),
        (),
        tabled::settings::style::On,
        tabled::settings::style::On,
        (),
        tabled::settings::style::On,
        [tabled::settings::style::HorizontalLine; 1],
    >,
> {
    tabled::settings::Settings::default().with(tabled::settings::Style::markdown())
}

pub fn is_valid_email(email: &str) -> bool {
    lettre::Address::from_str(email).is_ok()
}

pub fn get_file_modification_time(file: &Path) -> anyhow::Result<chrono::DateTime<chrono::Local>> {
    let mdata = std::fs::metadata(file)?;
    let mtime = mdata.modified()?;
    Ok(mtime.into())
}

pub fn duration_string(dur: chrono::Duration) -> String {
    let h = dur.num_hours();
    let m = dur.num_minutes() - 60 * h;
    let s = dur.num_seconds() - 3600 * h - 60 * m;
    format!("{h:02}:{m:02}:{s:02}")
}

pub fn split_date_range_by_days(
    start_date: NaiveDate,
    end_date: NaiveDate,
    num_days: i64,
) -> Vec<(NaiveDate, NaiveDate)> {
    let mut ranges = vec![];
    let mut curr_start = start_date;
    while curr_start < end_date {
        let mut curr_end = curr_start + chrono::Duration::days(num_days);
        if curr_end > end_date {
            curr_end = end_date;
        }
        ranges.push((curr_start, curr_end));
        curr_start += chrono::Duration::days(num_days);
    }
    ranges
}

/// Retrieve credentials from a .netrc file for a given host.
///
/// The `host` parameter must match the value of the "machine" parameter in the
/// .netrc file. If `netrc_file` is `None`, then the file is assumed to be at
/// `~/.netrc` - note that this requires the `HOME` environmental variable be
/// set.
///
/// # Returns
/// If `host` is found in the .netrc file, returns an instance of [`netrc_rs::Machine`]
/// which may or may not include login and password. If `host` is not present in the .netrc
/// file, returns `None`.
///
/// # Errors
/// Returns an error if reading the netrc file fails for any reason or its contents cannot
/// be parsed.
pub fn get_netrc_credentials(
    host: &str,
    netrc_file: Option<&Path>,
) -> std::io::Result<Option<netrc_rs::Machine>> {
    let mut f = if let Some(p) = netrc_file {
        std::fs::File::open(p)?
    } else {
        let p = std::env::var_os("HOME")
            .ok_or_else(|| std::io::Error::other("Could not get home directory"))
            .map(PathBuf::from)?
            .join(".netrc");
        if !p.exists() {
            return Err(std::io::Error::other("~/.netrc file does not exist"));
        }
        std::fs::File::open(p)?
    };

    let mut netrc_contents = String::new();
    f.read_to_string(&mut netrc_contents)?;
    let netrc = netrc_rs::Netrc::parse(&netrc_contents, false)
        .map_err(|e| std::io::Error::other(format!("Cannot parse .netrc file: {e}")))?;

    for machine in netrc.machines {
        if machine.name.as_deref() == Some(host) {
            return Ok(Some(machine));
        }
    }

    Ok(None)
}

/// Copy a file into a directory, give the new file the same name as the original.
pub fn copy_to_dir(src_file: &Path, dst_dir: &Path) -> anyhow::Result<PathBuf> {
    if !dst_dir.is_dir() {
        anyhow::bail!("dst {} is not a directory", dst_dir.display())
    }

    let name = src_file
        .file_name()
        .ok_or_else(|| anyhow::anyhow!("could not get name of src, {}", src_file.display()))?;
    let dst_file = dst_dir.join(name);
    std::fs::copy(src_file, &dst_file)?;
    Ok(dst_file)
}

/// Copy directory `src` and all of its contents to new directory `dst`.
pub fn copy_dir_recursive(src: &Path, dst: &Path) {
    std::fs::create_dir_all(dst).expect("Should be able to create a directory");
    for entry in std::fs::read_dir(src).expect("Should be able to read the directory") {
        let path = entry
            .expect("Should be able to read a directory entry")
            .path();
        let dst_path = dst.join(path.file_name().unwrap());
        if path.is_dir() {
            copy_dir_recursive(&path, &dst_path);
        } else {
            std::fs::copy(&path, &dst_path).expect("Should be able to copy a file");
        }
    }
}

/// Copy `orig` to `new` if `new` does not exist or is not the same path as `orig`.
pub fn copy_if_needed(orig: &Path, new: &Path) -> anyhow::Result<()> {
    if new.exists() {
        let p1 = orig.canonicalize()?;
        let p2 = new.canonicalize()?;
        if p1 == p2 {
            log::debug!(
                "{} is the same file as {}, not copying",
                new.display(),
                orig.display()
            );
            return Ok(());
        }
    }

    std::fs::copy(orig, new)?;
    log::debug!(
        "Copied {} -> {} (latter did not exist)",
        orig.display(),
        new.display()
    );
    Ok(())
}

/// Match a glob pattern and collect the matched paths into a vector.
///
/// Returns an `Err` if there is an error constructing the glob or
/// accessing the matches.
pub fn glob_list(pattern: &str) -> anyhow::Result<Vec<PathBuf>> {
    let it = glob::glob(pattern)?;
    let x: Vec<PathBuf> = it.try_collect()?;
    Ok(x)
}

/// Writes a gzipped tarball at `tarball` and adds the files specified by `file_for_tarball`.
///
/// `files_for_tarball` must be an interator that produces 2-tuples of types that can be
/// taken as [`Path`] references. In each tuple, the first element will be the path to the
/// file on disk to add and the second must be the path the file will have inside the tarball.
pub fn write_tgz<I, S, D>(tarball: &Path, files_for_tarball: I) -> anyhow::Result<()>
where
    I: IntoIterator<Item = (S, D)>,
    S: AsRef<Path>,
    D: AsRef<Path>,
{
    // Clever combination of tar archive builder and gzip compressor taken from
    // https://stackoverflow.com/a/46521163
    let tgz_file = std::fs::File::create(&tarball)
        .context("Error occurred trying to create the initial .tgz file")?;
    let encoder = flate2::write::GzEncoder::new(tgz_file, flate2::Compression::default());
    let mut archive = tar::Builder::new(encoder);

    for (src, dest) in files_for_tarball {
        archive.append_path_with_name(src.as_ref(), dest.as_ref())?;
    }

    let encoder = archive
        .into_inner()
        .context("Error occurred while trying to finalize tar archive")?;

    // Unsure if this is needed, but doesn't seem to hurt
    encoder
        .finish()
        .context("Error occurred while trying to finalize the gzip compression")?;

    Ok(())
}

/// Decompress and extract a gzipped tarball under `working_dir`.
pub(crate) fn unpack_tarball(tarball: &Path, working_dir: &Path) -> anyhow::Result<()> {
    let file = std::fs::File::open(tarball)
        .with_context(|| format!("error opening tarball {}", tarball.display()))?;
    let decoder = flate2::read::GzDecoder::new(file);
    let mut archive = tar::Archive::new(decoder);
    archive.unpack(&working_dir).with_context(|| {
        format!(
            "unpacking tarball {} into {} failed",
            tarball.display(),
            working_dir.display()
        )
    })?;

    Ok(())
}

/// Add all files under `dir` to `files`.
///
/// The paths added will be the result of [`std::fs::read_dir`] on `dir`.
pub fn list_files_recursive(dir: &Path, files: &mut Vec<PathBuf>) -> anyhow::Result<()> {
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

/// Convert `path` into a relative path that can be appended to another
/// path. This is most useful for absolute paths that otherwise truncate
/// the preceding path when used with [`Path::join`]. Note that the path
/// cannot contain "..", nor can Windows device paths be converted.
///
/// ```
/// use std::path::PathBuf;
/// use tccon_priors_orm::utils::path_to_archive_relative;
///
/// let p = path_to_archive_relative(&PathBuf::from("a/b")).unwrap();
/// assert_eq!(p, PathBuf::from("a/b"));
///
/// // Absolute paths become relative
/// let p = path_to_archive_relative(&PathBuf::from("/usr/bin/ls")).unwrap();
/// assert_eq!(p, PathBuf::from("usr/bin/ls"));
///
/// // Intermediate "." entries are skipped
/// let p = path_to_archive_relative(&PathBuf::from("./here")).unwrap();
/// assert_eq!(p, PathBuf::from("here"));
/// let p = path_to_archive_relative(&PathBuf::from("/usr/./local/./bin")).unwrap();
/// assert_eq!(p, PathBuf::from("usr/local/bin"));
///
/// // References to ".." are an error
/// let res = path_to_archive_relative(&PathBuf::from("/home/user/../../"));
/// assert!(res.is_err());
/// ```
pub fn path_to_archive_relative(path: &Path) -> std::io::Result<PathBuf> {
    let invalid = |msg: &str| {
        std::io::Error::new(
            std::io::ErrorKind::InvalidInput,
            format!("{msg}: {}", path.display()),
        )
    };

    let mut out = PathBuf::new();
    for comp in path.components() {
        match comp {
            std::path::Component::Prefix(p) => match p.kind() {
                std::path::Prefix::Disk(d) | std::path::Prefix::VerbatimDisk(d) => {
                    out.push("drives");
                    out.push(char::from(d).to_ascii_uppercase().to_string());
                }
                std::path::Prefix::UNC(server, share)
                | std::path::Prefix::VerbatimUNC(server, share) => {
                    out.push("unc");
                    out.push(server);
                    out.push(share);
                }
                std::path::Prefix::Verbatim(name) => {
                    out.push("verbatim");
                    out.push(name);
                }
                std::path::Prefix::DeviceNS(_) => {
                    return Err(invalid("device paths can't be archived"))
                }
            },
            // Verbatim paths aren't normalized, so `.` can appear as CurDir
            std::path::Component::RootDir | std::path::Component::CurDir => {}
            std::path::Component::ParentDir => return Err(invalid("path contains `..`")),
            std::path::Component::Normal(name) => out.push(name),
        }
    }
    Ok(out)
}

#[cfg(test)]
mod tests {
    use chrono::NaiveDate;

    use super::*;

    fn date(y: i32, m: u32, d: u32) -> Option<NaiveDate> {
        NaiveDate::from_ymd_opt(y, m, d)
    }

    #[test]
    fn test_split_date_range_backwards() {
        let ranges =
            split_date_range_by_days(date(2010, 1, 2).unwrap(), date(2010, 1, 1).unwrap(), 1);
        assert_eq!(
            ranges,
            vec![],
            "Date range with end before start did not produce an empty vector"
        );
    }

    #[test]
    fn test_split_date_range_1day() {
        let start = date(2010, 1, 1).unwrap();

        let ranges = split_date_range_by_days(start, date(2010, 1, 2).unwrap(), 1);
        let correct = vec![(start, date(2010, 1, 2).unwrap())];
        assert_eq!(
            ranges, correct,
            "Date range of 1 days did not produce the right range"
        );

        let ranges = split_date_range_by_days(start, date(2010, 1, 3).unwrap(), 1);
        let correct = vec![
            (start, date(2010, 1, 2).unwrap()),
            (date(2010, 1, 2).unwrap(), date(2010, 1, 3).unwrap()),
        ];
        assert_eq!(
            ranges, correct,
            "Date range of 2 days did not produce the right range"
        );

        let ranges = split_date_range_by_days(start, date(2010, 1, 4).unwrap(), 1);
        let correct = vec![
            (start, date(2010, 1, 2).unwrap()),
            (date(2010, 1, 2).unwrap(), date(2010, 1, 3).unwrap()),
            (date(2010, 1, 3).unwrap(), date(2010, 1, 4).unwrap()),
        ];
        assert_eq!(
            ranges, correct,
            "Date range of 3 days did not produce the right range"
        );
    }

    #[test]
    fn test_split_date_range_10day() {
        let start = date(2010, 1, 1).unwrap();

        let ranges = split_date_range_by_days(start, date(2010, 1, 10).unwrap(), 10);
        assert_eq!(
            ranges,
            vec![(start, date(2010, 1, 10).unwrap())],
            "Date range <10 days did not produce the right range"
        );

        let ranges = split_date_range_by_days(start, date(2010, 1, 11).unwrap(), 10);
        assert_eq!(
            ranges,
            vec![(start, date(2010, 1, 11).unwrap())],
            "Date range = 10 days did not produce the right range"
        );

        let ranges = split_date_range_by_days(start, date(2010, 1, 12).unwrap(), 10);
        assert_eq!(
            ranges,
            vec![
                (start, date(2010, 1, 11).unwrap()),
                (date(2010, 1, 11).unwrap(), date(2010, 1, 12).unwrap())
            ],
            "Date range = 10 + 1 days did not produce the right ranges"
        );

        let ranges = split_date_range_by_days(start, date(2010, 1, 16).unwrap(), 10);
        assert_eq!(
            ranges,
            vec![
                (start, date(2010, 1, 11).unwrap()),
                (date(2010, 1, 11).unwrap(), date(2010, 1, 16).unwrap())
            ],
            "Date range = 10 + 5 days did not produce the right ranges"
        );

        let ranges = split_date_range_by_days(start, date(2010, 1, 20).unwrap(), 10);
        assert_eq!(
            ranges,
            vec![
                (start, date(2010, 1, 11).unwrap()),
                (date(2010, 1, 11).unwrap(), date(2010, 1, 20).unwrap())
            ],
            "Date range = 10 + 9 days did not produce the right ranges"
        );

        let ranges = split_date_range_by_days(start, date(2010, 1, 21).unwrap(), 10);
        assert_eq!(
            ranges,
            vec![
                (start, date(2010, 1, 11).unwrap()),
                (date(2010, 1, 11).unwrap(), date(2010, 1, 21).unwrap())
            ],
            "Date range = 10 + 10 days did not produce the right ranges"
        );

        let ranges = split_date_range_by_days(start, date(2010, 1, 22).unwrap(), 10);
        let correct = vec![
            (start, date(2010, 1, 11).unwrap()),
            (date(2010, 1, 11).unwrap(), date(2010, 1, 21).unwrap()),
            (date(2010, 1, 21).unwrap(), date(2010, 1, 22).unwrap()),
        ];
        assert_eq!(
            ranges, correct,
            "Date range = 10 + 10 + 1 days did not produce the right ranges"
        );
    }

    #[test]
    fn test_date_range_overlap_bool() -> anyhow::Result<()> {
        let r1_start = NaiveDate::from_ymd_opt(2010, 1, 1).unwrap();
        let r1_end = NaiveDate::from_ymd_opt(2010, 1, 31).unwrap();
        let r2_before = NaiveDate::from_ymd_opt(2009, 12, 1).unwrap();
        let r2_before2 = NaiveDate::from_ymd_opt(2009, 12, 15).unwrap();
        let r2_between = NaiveDate::from_ymd_opt(2010, 1, 15).unwrap();
        let r2_after = NaiveDate::from_ymd_opt(2010, 2, 15).unwrap();
        let r2_after2 = NaiveDate::from_ymd_opt(2010, 3, 1).unwrap();

        // Test when both ranges are open ended, making sure that the result is symmetrical
        assert_eq!(
            date_ranges_overlap(Some(r1_start), None, Some(r2_before), None),
            true
        );
        assert_eq!(
            date_ranges_overlap(Some(r1_start), None, Some(r2_between), None),
            true
        );
        assert_eq!(
            date_ranges_overlap(Some(r1_start), None, Some(r2_after), None),
            true
        );

        assert_eq!(
            date_ranges_overlap(Some(r2_before), None, Some(r1_start), None),
            true
        );
        assert_eq!(
            date_ranges_overlap(Some(r2_between), None, Some(r1_start), None),
            true
        );
        assert_eq!(
            date_ranges_overlap(Some(r2_after), None, Some(r1_start), None),
            true
        );

        // Test when one range has an end date - the only non-overlapping cases should be
        // when the start date of the open ended range is after the end date of the closed
        // range.
        assert_eq!(
            date_ranges_overlap(Some(r1_start), Some(r1_end), Some(r2_before), None),
            true
        );
        assert_eq!(
            date_ranges_overlap(Some(r1_start), Some(r1_end), Some(r2_between), None),
            true
        );
        assert_eq!(
            date_ranges_overlap(Some(r1_start), Some(r1_end), Some(r2_after), None),
            false
        );

        assert_eq!(
            date_ranges_overlap(Some(r2_before), None, Some(r1_start), Some(r1_end)),
            true
        );
        assert_eq!(
            date_ranges_overlap(Some(r2_between), None, Some(r1_start), Some(r1_end)),
            true
        );
        assert_eq!(
            date_ranges_overlap(Some(r2_after), None, Some(r1_start), Some(r1_end)),
            false
        );

        // Test when both ranges have end dates - the non-overlapping cases should be
        // when either ranges' start date is after the other one's end date
        assert_eq!(
            date_ranges_overlap(
                Some(r1_start),
                Some(r1_end),
                Some(r2_before),
                Some(r2_before2)
            ),
            false
        );
        assert_eq!(
            date_ranges_overlap(
                Some(r1_start),
                Some(r1_end),
                Some(r2_before),
                Some(r2_between)
            ),
            true
        );
        assert_eq!(
            date_ranges_overlap(
                Some(r1_start),
                Some(r1_end),
                Some(r2_between),
                Some(r2_after)
            ),
            true
        );
        assert_eq!(
            date_ranges_overlap(
                Some(r1_start),
                Some(r1_end),
                Some(r2_after),
                Some(r2_after2)
            ),
            false
        );

        assert_eq!(
            date_ranges_overlap(
                Some(r2_before),
                Some(r2_before2),
                Some(r1_start),
                Some(r1_end)
            ),
            false
        );
        assert_eq!(
            date_ranges_overlap(
                Some(r2_before),
                Some(r2_between),
                Some(r1_start),
                Some(r1_end)
            ),
            true
        );
        assert_eq!(
            date_ranges_overlap(
                Some(r2_between),
                Some(r2_after),
                Some(r1_start),
                Some(r1_end)
            ),
            true
        );
        assert_eq!(
            date_ranges_overlap(
                Some(r2_after),
                Some(r2_after2),
                Some(r1_start),
                Some(r1_end)
            ),
            false
        );

        Ok(())
    }

    #[test]
    fn test_date_range_overlap_classification() {
        // A == B
        assert_eq!(
            DateRangeOverlap::classify(
                date(2010, 1, 1),
                date(2010, 1, 31),
                date(2010, 1, 1),
                date(2010, 1, 31)
            ),
            DateRangeOverlap::AEqualsB
        );
        assert_eq!(
            DateRangeOverlap::classify(None, date(2010, 1, 31), None, date(2010, 1, 31)),
            DateRangeOverlap::AEqualsB
        );
        assert_eq!(
            DateRangeOverlap::classify(date(2010, 1, 1), None, date(2010, 1, 1), None),
            DateRangeOverlap::AEqualsB
        );
        assert_eq!(
            DateRangeOverlap::classify(None, None, None, None),
            DateRangeOverlap::AEqualsB
        );

        // A contains B
        assert_eq!(
            DateRangeOverlap::classify(
                date(2010, 1, 1),
                date(2010, 12, 31),
                date(2010, 6, 1),
                date(2010, 6, 30)
            ),
            DateRangeOverlap::AContainsB
        );
        assert_eq!(
            DateRangeOverlap::classify(
                None,
                date(2010, 12, 31),
                date(2010, 6, 1),
                date(2010, 6, 30)
            ),
            DateRangeOverlap::AContainsB
        );
        assert_eq!(
            DateRangeOverlap::classify(date(2010, 1, 1), None, date(2010, 6, 1), date(2010, 6, 30)),
            DateRangeOverlap::AContainsB
        );
        assert_eq!(
            DateRangeOverlap::classify(None, None, date(2010, 6, 1), date(2010, 6, 30)),
            DateRangeOverlap::AContainsB
        );
        assert_eq!(
            DateRangeOverlap::classify(None, date(2010, 12, 31), None, date(2010, 6, 30)),
            DateRangeOverlap::AContainsB
        );
        assert_eq!(
            DateRangeOverlap::classify(date(2010, 1, 1), None, date(2010, 6, 1), None),
            DateRangeOverlap::AContainsB
        );
        assert_eq!(
            DateRangeOverlap::classify(None, None, None, date(2010, 6, 30)),
            DateRangeOverlap::AContainsB
        );
        assert_eq!(
            DateRangeOverlap::classify(None, None, date(2010, 6, 1), None),
            DateRangeOverlap::AContainsB
        );

        // (edge cases with equal start or end dates)
        assert_eq!(
            DateRangeOverlap::classify(None, date(2010, 6, 1), date(2010, 1, 1), date(2010, 6, 1)),
            DateRangeOverlap::AContainsB
        );
        assert_eq!(
            DateRangeOverlap::classify(date(2010, 1, 1), None, date(2010, 1, 1), date(2010, 6, 1)),
            DateRangeOverlap::AContainsB
        );
        assert_eq!(
            DateRangeOverlap::classify(
                date(2004, 7, 1),
                date(2005, 1, 1),
                date(2004, 7, 1),
                date(2004, 8, 1)
            ),
            DateRangeOverlap::AContainsB
        );
        assert_eq!(
            DateRangeOverlap::classify(
                date(2004, 7, 1),
                date(2005, 1, 1),
                date(2004, 12, 1),
                date(2005, 1, 1)
            ),
            DateRangeOverlap::AContainsB
        );

        // A inside B
        assert_eq!(
            DateRangeOverlap::classify(
                date(2010, 6, 1),
                date(2010, 6, 30),
                date(2010, 1, 1),
                date(2010, 12, 31)
            ),
            DateRangeOverlap::AInsideB
        );
        assert_eq!(
            DateRangeOverlap::classify(
                date(2010, 6, 1),
                date(2010, 6, 30),
                None,
                date(2010, 12, 31)
            ),
            DateRangeOverlap::AInsideB
        );
        assert_eq!(
            DateRangeOverlap::classify(date(2010, 6, 1), date(2010, 6, 30), date(2010, 1, 1), None),
            DateRangeOverlap::AInsideB
        );
        assert_eq!(
            DateRangeOverlap::classify(None, date(2010, 6, 30), None, date(2010, 12, 31)),
            DateRangeOverlap::AInsideB
        );
        assert_eq!(
            DateRangeOverlap::classify(date(2010, 6, 1), None, date(2010, 1, 1), None),
            DateRangeOverlap::AInsideB
        );

        // (edge cases with equal start or end dates)
        assert_eq!(
            DateRangeOverlap::classify(date(2010, 1, 1), date(2010, 6, 1), date(2010, 1, 1), None),
            DateRangeOverlap::AInsideB
        );
        assert_eq!(
            DateRangeOverlap::classify(date(2010, 1, 1), date(2010, 6, 1), None, date(2010, 6, 1)),
            DateRangeOverlap::AInsideB
        );

        // These are cases that showed up when clearing site info, that I just want to check
        assert_eq!(
            DateRangeOverlap::classify(date(2017, 1, 1), date(2017, 12, 1), date(2017, 1, 1), None),
            DateRangeOverlap::AInsideB
        );
        assert_eq!(
            DateRangeOverlap::classify(
                date(2004, 12, 1),
                date(2005, 1, 1),
                date(2004, 7, 1),
                date(2005, 1, 1)
            ),
            DateRangeOverlap::AInsideB
        );

        // A ends in B
        assert_eq!(
            DateRangeOverlap::classify(
                date(2010, 1, 1),
                date(2010, 9, 1),
                date(2010, 3, 1),
                date(2010, 12, 31)
            ),
            DateRangeOverlap::AEndsInB
        );
        assert_eq!(
            DateRangeOverlap::classify(
                None,
                date(2010, 9, 1),
                date(2010, 3, 1),
                date(2010, 12, 31)
            ),
            DateRangeOverlap::AEndsInB
        );
        assert_eq!(
            DateRangeOverlap::classify(None, date(2010, 9, 1), date(2010, 3, 1), None),
            DateRangeOverlap::AEndsInB
        );
        assert_eq!(
            DateRangeOverlap::classify(None, date(2010, 9, 1), None, None),
            DateRangeOverlap::AEndsInB
        );

        // A starts in B
        assert_eq!(
            DateRangeOverlap::classify(
                date(2010, 6, 1),
                date(2010, 12, 31),
                date(2010, 1, 1),
                date(2010, 9, 1)
            ),
            DateRangeOverlap::AStartsInB
        );
        assert_eq!(
            DateRangeOverlap::classify(date(2010, 6, 1), None, date(2010, 1, 1), date(2010, 9, 1)),
            DateRangeOverlap::AStartsInB
        );
        assert_eq!(
            DateRangeOverlap::classify(date(2010, 6, 1), None, None, date(2010, 9, 1)),
            DateRangeOverlap::AStartsInB
        );
        assert_eq!(
            DateRangeOverlap::classify(date(2010, 6, 1), None, None, None),
            DateRangeOverlap::AStartsInB
        );

        // No overlap
        assert_eq!(
            DateRangeOverlap::classify(
                date(2010, 1, 1),
                date(2010, 3, 1),
                date(2010, 6, 1),
                date(2010, 9, 1)
            ),
            DateRangeOverlap::None
        );
        assert_eq!(
            DateRangeOverlap::classify(
                date(2010, 6, 1),
                date(2010, 9, 1),
                date(2010, 1, 1),
                date(2010, 3, 1)
            ),
            DateRangeOverlap::None
        );
        assert_eq!(
            DateRangeOverlap::classify(None, date(2010, 3, 1), date(2010, 6, 1), date(2010, 12, 1)),
            DateRangeOverlap::None
        );
        assert_eq!(
            DateRangeOverlap::classify(date(2010, 1, 1), date(2010, 3, 1), date(2010, 6, 1), None),
            DateRangeOverlap::None
        );
    }

    #[test]
    fn test_date_iterator_empty() {
        let mut it = DateIterator::new(vec![]);
        assert_eq!(
            it.expected_length(),
            0,
            "Expected length did not match the actual length"
        );
        assert_eq!(it.next(), None);
    }

    #[test]
    fn test_date_iterator_start_equal_end() {
        let mut it = DateIterator::new(vec![(
            NaiveDate::from_ymd_opt(2018, 1, 1).unwrap(),
            NaiveDate::from_ymd_opt(2018, 1, 1).unwrap(),
        )]);
        assert_eq!(
            it.expected_length(),
            0,
            "Expected length did not match the actual length"
        );
        assert_eq!(it.next(), None);
    }

    #[test]
    fn test_date_iterator_one_day() {
        let it = DateIterator::new_one_range(
            NaiveDate::from_ymd_opt(2018, 1, 1).unwrap(),
            NaiveDate::from_ymd_opt(2018, 1, 2).unwrap(),
        );
        assert_eq!(
            it.expected_length(),
            1,
            "Expected length did not match the actual length"
        );
        let dates: Vec<NaiveDate> = it.collect();
        assert_eq!(dates, [NaiveDate::from_ymd_opt(2018, 1, 1).unwrap()]);
    }

    #[test]
    fn test_date_iterate_second_range_start_equal_end() {
        let it = DateIterator::new(vec![
            (
                NaiveDate::from_ymd_opt(2018, 1, 1).unwrap(),
                NaiveDate::from_ymd_opt(2018, 1, 3).unwrap(),
            ),
            (
                NaiveDate::from_ymd_opt(2018, 6, 1).unwrap(),
                NaiveDate::from_ymd_opt(2018, 6, 1).unwrap(),
            ),
            (
                NaiveDate::from_ymd_opt(2018, 12, 31).unwrap(),
                NaiveDate::from_ymd_opt(2019, 1, 1).unwrap(),
            ),
        ]);
        let expected_length = it.expected_length();
        let dates: Vec<NaiveDate> = it.collect();
        assert_eq!(
            expected_length,
            dates.len(),
            "Expected length did not match the actual length"
        );
        assert_eq!(
            dates,
            [
                NaiveDate::from_ymd_opt(2018, 1, 1).unwrap(),
                NaiveDate::from_ymd_opt(2018, 1, 2).unwrap(),
                NaiveDate::from_ymd_opt(2018, 12, 31).unwrap()
            ]
        );
    }

    #[test]
    fn test_date_iterator_single_range() {
        let it = DateIterator::new(vec![(
            NaiveDate::from_ymd_opt(2018, 1, 1).unwrap(),
            NaiveDate::from_ymd_opt(2018, 1, 4).unwrap(),
        )]);

        let expected_length = it.expected_length();
        let dates: Vec<NaiveDate> = it.collect();
        assert_eq!(
            expected_length,
            dates.len(),
            "Expected length did not match the actual length"
        );
        assert_eq!(
            dates,
            [
                NaiveDate::from_ymd_opt(2018, 1, 1).unwrap(),
                NaiveDate::from_ymd_opt(2018, 1, 2).unwrap(),
                NaiveDate::from_ymd_opt(2018, 1, 3).unwrap()
            ]
        );
    }

    #[test]
    fn test_date_iterator_single_range_with_before() {
        let it = DateIterator::new_with_bounds(
            vec![(
                NaiveDate::from_ymd_opt(2018, 1, 1).unwrap(),
                NaiveDate::from_ymd_opt(2018, 1, 4).unwrap(),
            )],
            Some(NaiveDate::from_ymd_opt(2018, 1, 2).unwrap()),
            None,
        );

        let expected_length = it.expected_length();
        let dates: Vec<NaiveDate> = it.collect();
        assert_eq!(
            expected_length,
            dates.len(),
            "Expected length did not match the actual length"
        );
        assert_eq!(
            dates,
            [
                NaiveDate::from_ymd_opt(2018, 1, 2).unwrap(),
                NaiveDate::from_ymd_opt(2018, 1, 3).unwrap()
            ]
        );
    }

    #[test]
    fn test_date_iterator_single_range_with_after() {
        let it = DateIterator::new_with_bounds(
            vec![(
                NaiveDate::from_ymd_opt(2018, 1, 1).unwrap(),
                NaiveDate::from_ymd_opt(2018, 1, 4).unwrap(),
            )],
            None,
            Some(NaiveDate::from_ymd_opt(2018, 1, 3).unwrap()),
        );

        let expected_length = it.expected_length();
        let dates: Vec<NaiveDate> = it.collect();
        assert_eq!(
            expected_length,
            dates.len(),
            "Expected length did not match the actual length"
        );
        assert_eq!(
            dates,
            [
                NaiveDate::from_ymd_opt(2018, 1, 1).unwrap(),
                NaiveDate::from_ymd_opt(2018, 1, 2).unwrap()
            ]
        );
    }

    #[test]
    fn test_date_iterator_single_range_with_before_and_after() {
        let it = DateIterator::new_with_bounds(
            vec![(
                NaiveDate::from_ymd_opt(2018, 1, 1).unwrap(),
                NaiveDate::from_ymd_opt(2018, 1, 10).unwrap(),
            )],
            Some(NaiveDate::from_ymd_opt(2018, 1, 2).unwrap()),
            Some(NaiveDate::from_ymd_opt(2018, 1, 4).unwrap()),
        );

        let expected_length = it.expected_length();
        let dates: Vec<NaiveDate> = it.collect();
        assert_eq!(
            expected_length,
            dates.len(),
            "Expected length did not match the actual length"
        );
        assert_eq!(
            dates,
            [
                NaiveDate::from_ymd_opt(2018, 1, 2).unwrap(),
                NaiveDate::from_ymd_opt(2018, 1, 3).unwrap()
            ]
        );
    }

    #[test]
    fn test_date_iterator_multi_range() {
        let it = DateIterator::new(vec![
            (
                NaiveDate::from_ymd_opt(2018, 1, 1).unwrap(),
                NaiveDate::from_ymd_opt(2018, 1, 4).unwrap(),
            ),
            (
                NaiveDate::from_ymd_opt(2020, 7, 31).unwrap(),
                NaiveDate::from_ymd_opt(2020, 8, 2).unwrap(),
            ),
            (
                NaiveDate::from_ymd_opt(2020, 12, 31).unwrap(),
                NaiveDate::from_ymd_opt(2021, 1, 2).unwrap(),
            ),
        ]);

        let expected_length = it.expected_length();
        let dates: Vec<NaiveDate> = it.collect();
        assert_eq!(
            expected_length,
            dates.len(),
            "Expected length did not match the actual length"
        );
        assert_eq!(
            dates,
            [
                NaiveDate::from_ymd_opt(2018, 1, 1).unwrap(),
                NaiveDate::from_ymd_opt(2018, 1, 2).unwrap(),
                NaiveDate::from_ymd_opt(2018, 1, 3).unwrap(),
                NaiveDate::from_ymd_opt(2020, 7, 31).unwrap(),
                NaiveDate::from_ymd_opt(2020, 8, 1).unwrap(),
                NaiveDate::from_ymd_opt(2020, 12, 31).unwrap(),
                NaiveDate::from_ymd_opt(2021, 1, 1).unwrap()
            ]
        );
    }

    #[test]
    fn test_date_iterator_multi_range_with_bounds() {
        let it = DateIterator::new_with_bounds(
            vec![
                (
                    NaiveDate::from_ymd_opt(2018, 1, 1).unwrap(),
                    NaiveDate::from_ymd_opt(2018, 1, 4).unwrap(),
                ),
                (
                    NaiveDate::from_ymd_opt(2020, 7, 31).unwrap(),
                    NaiveDate::from_ymd_opt(2020, 8, 2).unwrap(),
                ),
                (
                    NaiveDate::from_ymd_opt(2020, 12, 31).unwrap(),
                    NaiveDate::from_ymd_opt(2021, 1, 2).unwrap(),
                ),
            ],
            Some(NaiveDate::from_ymd_opt(2020, 7, 1).unwrap()),
            Some(NaiveDate::from_ymd_opt(2021, 1, 1).unwrap()),
        );

        let expected_length = it.expected_length();
        let dates: Vec<NaiveDate> = it.collect();
        assert_eq!(
            expected_length,
            dates.len(),
            "Expected length did not match the actual length"
        );
        assert_eq!(
            dates,
            [
                NaiveDate::from_ymd_opt(2020, 7, 31).unwrap(),
                NaiveDate::from_ymd_opt(2020, 8, 1).unwrap(),
                NaiveDate::from_ymd_opt(2020, 12, 31).unwrap()
            ]
        );
    }

    #[test]
    fn test_date_iterator_unorded_ranges() {
        let it = DateIterator::new(vec![
            (
                NaiveDate::from_ymd_opt(2020, 12, 31).unwrap(),
                NaiveDate::from_ymd_opt(2021, 1, 2).unwrap(),
            ),
            (
                NaiveDate::from_ymd_opt(2018, 1, 1).unwrap(),
                NaiveDate::from_ymd_opt(2018, 1, 4).unwrap(),
            ),
            (
                NaiveDate::from_ymd_opt(2020, 7, 31).unwrap(),
                NaiveDate::from_ymd_opt(2020, 8, 2).unwrap(),
            ),
        ]);

        let expected_length = it.expected_length();
        let dates: Vec<NaiveDate> = it.collect();
        assert_eq!(
            expected_length,
            dates.len(),
            "Expected length did not match the actual length"
        );
        assert_eq!(
            dates,
            [
                NaiveDate::from_ymd_opt(2020, 12, 31).unwrap(),
                NaiveDate::from_ymd_opt(2021, 1, 1).unwrap(),
                NaiveDate::from_ymd_opt(2018, 1, 1).unwrap(),
                NaiveDate::from_ymd_opt(2018, 1, 2).unwrap(),
                NaiveDate::from_ymd_opt(2018, 1, 3).unwrap(),
                NaiveDate::from_ymd_opt(2020, 7, 31).unwrap(),
                NaiveDate::from_ymd_opt(2020, 8, 1).unwrap()
            ]
        );
    }
}

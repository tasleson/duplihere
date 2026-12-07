// SPDX-License-Identifier: GPL-3.0-only
//
// Copyright (C) 2019-2023 Tony Asleson <tony.asleson@gmail.com>

//! Find duplicated (copy & pasted) lines of text across one or more text files.
//!
//! Lines are compared after removing leading and trailing whitespace, so the same text at
//! different levels of indentation is still a match.  The library keeps no process global state
//! and never prints, so it can be called repeatedly, and from several threads, by a host program.
//! Problems with individual files are reported in [`Report::skipped`] instead of being printed.
//!
//! ```
//! use duplihere::{find_duplicates, Config};
//!
//! # fn main() -> Result<(), Box<dyn std::error::Error>> {
//! let dir = tempfile::tempdir()?;
//! let (a, b) = (dir.path().join("a.txt"), dir.path().join("b.txt"));
//! std::fs::write(&a, "one\ntwo\nthree\nfour\nfive\nsix\nseven\n")?;
//! std::fs::write(&b, "zero\n  one\n  two\n  three\n  four\n  five\n  six\n")?;
//!
//! let cfg = Config {
//!     min_lines: 6,
//!     ..Config::default()
//! };
//! let report = find_duplicates([&a, &b], &cfg)?;
//!
//! assert!(report.skipped.is_empty());
//! assert_eq!(report.duplicates.len(), 1);
//! let dup = &report.duplicates[0];
//! assert_eq!(dup.num_lines, 6);
//! // Line numbers are 1 based and the end line is inclusive.
//! assert_eq!((dup.locations[0].start_line, dup.locations[0].end_line), (1, 6));
//! assert_eq!((dup.locations[1].start_line, dup.locations[1].end_line), (2, 7));
//! assert!(dup.read_text()?.starts_with("one\n"));
//! # Ok(())
//! # }
//! ```
//!
//! To expand glob patterns the way the `duplihere` command line tool does, use [`collect_files`].

#![deny(missing_docs)]

mod engine;
#[cfg(test)]
mod tests;

use dashmap::DashMap;
use engine::{FileId, LineId};
use rayon::prelude::*;
use serde::{Serialize, Serializer};
use std::collections::HashSet;
use std::fmt;
use std::fs::{canonicalize, File};
use std::io::{self, prelude::*, BufReader};
use std::path::{Path, PathBuf};
use std::sync::Mutex;

/// Default for [`Config::min_lines`].
pub const DEFAULT_MIN_LINES: usize = 6;

/// The most threads [`Config::threads`] accepts, more than this is almost certainly a mistake.
pub const MAX_THREADS: usize = 1024;

/// Default for [`Config::threads`].  The shared hash tables scale well through roughly 3-4
/// threads and then stall, so more is not better.
pub const DEFAULT_THREADS: usize = 4;

/// Everything that can go wrong with a whole scan, as opposed to one file, see
/// [`Report::skipped`] for those.
#[derive(Debug)]
#[non_exhaustive]
pub enum Error {
    /// The [`Config`] is unusable, the message says why.
    InvalidConfig(String),
    /// A glob pattern passed to [`collect_files`] could not be parsed.
    Pattern {
        /// The offending pattern.
        pattern: String,
        /// Why it was rejected.
        source: glob::PatternError,
    },
    /// The file system failed while a glob pattern was being expanded.
    Glob(glob::GlobError),
    /// More than `u32::MAX` files were supplied.
    TooManyFiles,
    /// The worker thread pool could not be created.
    ThreadPool(rayon::ThreadPoolBuildError),
}

impl fmt::Display for Error {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Error::InvalidConfig(msg) => write!(f, "Invalid configuration: {}", msg),
            Error::Pattern { pattern, source } => {
                write!(
                    f,
                    "Bad glob pattern supplied '{}', error: {}",
                    pattern, source
                )
            }
            Error::Glob(e) => write!(f, "Unable to process: {}", e),
            Error::TooManyFiles => write!(f, "Number of files processed exceeds {}", u32::MAX),
            Error::ThreadPool(e) => write!(f, "Unable to create thread pool: {}", e),
        }
    }
}

impl std::error::Error for Error {
    fn source(&self) -> Option<&(dyn std::error::Error + 'static)> {
        match self {
            Error::Pattern { source, .. } => Some(source),
            Error::Glob(e) => Some(e),
            Error::ThreadPool(e) => Some(e),
            _ => None,
        }
    }
}

/// Settings for [`find_duplicates`].  All fields are public, use struct update syntax to set
/// only some of them: `Config { min_lines: 10, ..Config::default() }`.  Unlike the result types
/// this struct is deliberately not `#[non_exhaustive]` so it can be written as a literal, which
/// means a new setting added later is a breaking change.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Config {
    /// Minimum number of identical lines to report, must be at least 1.
    pub min_lines: usize,
    /// Number of worker threads to use, at most [`MAX_THREADS`], 0 means one per available cpu
    /// core as reported by [`std::thread::available_parallelism`].  The pool is created per call
    /// and does not affect any other rayon users in the process.  The count is always handed to
    /// rayon explicitly, so the `RAYON_NUM_THREADS` environment variable has no effect here.
    pub threads: usize,
    /// Duplicates whose [`Duplicate::key`] is in this set are still returned, but flagged with
    /// [`Duplicate::ignored`] and left out of the totals.  Keys are stable from version 0.11.0
    /// on, those saved by earlier versions will never match and must be regenerated.
    pub ignore_hashes: HashSet<u64>,
}

impl Default for Config {
    fn default() -> Config {
        Config {
            min_lines: DEFAULT_MIN_LINES,
            threads: DEFAULT_THREADS,
            ignore_hashes: HashSet::new(),
        }
    }
}

/// A run of duplicated lines in one file.
#[derive(Clone, Debug, PartialEq, Eq, Serialize)]
#[non_exhaustive]
pub struct Location {
    /// The file, as it was passed to [`find_duplicates`].
    #[serde(serialize_with = "serialize_path")]
    pub path: PathBuf,
    /// First line of the duplicate, 1 based.
    pub start_line: usize,
    /// Last line of the duplicate, 1 based and inclusive.
    pub end_line: usize,
}

fn serialize_path<S: Serializer>(path: &Path, serializer: S) -> Result<S::Ok, S::Error> {
    serializer.serialize_str(&path.to_string_lossy())
}

impl Location {
    /// Number of lines covered.
    pub fn num_lines(&self) -> usize {
        self.end_line
            .saturating_add(1)
            .saturating_sub(self.start_line)
    }

    /// Read the duplicated text back from the file, including line terminators.  Invalid UTF-8
    /// is replaced with U+FFFD.  This reads the file again, so it fails if the file has been
    /// removed since the scan and returns different text if it was modified.
    pub fn read_text(&self) -> io::Result<String> {
        read_lines(&self.path, self.start_line, self.num_lines())
    }
}

/// Text that appears, ignoring leading and trailing whitespace, in two or more places.
#[derive(Clone, Debug, PartialEq, Eq, Serialize)]
#[non_exhaustive]
pub struct Duplicate {
    /// Hash signature of the text, put it in [`Config::ignore_hashes`] to suppress the
    /// duplicate in later runs.  Keys are computed with XXH3 64 bit over the whitespace trimmed
    /// lines and are stable from version 0.11.0 on: the same text gives the same key on every
    /// platform and Rust version.  Keys from earlier versions used an unspecified hash and do
    /// not match, ignore files made with them must be regenerated.
    pub key: u64,
    /// Number of duplicated lines.
    pub num_lines: usize,
    /// Every place the text appears, at least two, ordered by line number and then by the order
    /// the files were supplied in.
    pub locations: Vec<Location>,
    /// True if `key` was in [`Config::ignore_hashes`].
    pub ignored: bool,
}

impl Duplicate {
    /// Read the duplicated text, see [`Location::read_text`].  All locations hold the same
    /// text, so this reads the first one.
    pub fn read_text(&self) -> io::Result<String> {
        match self.locations.first() {
            Some(location) => location.read_text(),
            None => Ok(String::new()),
        }
    }
}

/// A file that could not be (fully) processed.
#[derive(Clone, Debug, PartialEq, Eq, Serialize)]
#[non_exhaustive]
pub struct SkippedFile {
    /// The file, as it was passed to [`find_duplicates`].
    #[serde(serialize_with = "serialize_path")]
    pub path: PathBuf,
    /// What went wrong.  If the failure happened part way through the file, the lines read up to
    /// that point were still used.
    pub reason: String,
}

/// The results of [`find_duplicates`].
#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize)]
#[non_exhaustive]
pub struct Report {
    /// Duplicates found, smallest first.  Includes the ones flagged [`Duplicate::ignored`], use
    /// [`Report::reported`] to skip those.
    pub duplicates: Vec<Duplicate>,
    /// Number of distinct files that were supplied.
    pub num_files: usize,
    /// Total number of lines read from all files.
    pub num_lines_scanned: u64,
    /// Number of lines that could be removed by de-duplicating, that is for each non-ignored
    /// duplicate its length times the number of extra copies.
    pub num_duplicate_lines: u64,
    /// Number of duplicates flagged [`Duplicate::ignored`].
    pub num_ignored: u64,
    /// Files that could not be read, the scan continued without them.
    pub skipped: Vec<SkippedFile>,
}

impl Report {
    /// The duplicates that were not ignored.
    pub fn reported(&self) -> impl Iterator<Item = &Duplicate> {
        self.duplicates.iter().filter(|d| !d.ignored)
    }
}

/// Files matched by [`collect_files`].
#[derive(Clone, Debug, Default, PartialEq, Eq)]
#[non_exhaustive]
pub struct CollectedFiles {
    /// Canonical paths of the matching files, each only once, in the order they were found.
    pub files: Vec<PathBuf>,
    /// Problems that did not stop the search, for example an excluded directory that does not
    /// exist.  Meant to be shown to the user.
    pub warnings: Vec<String>,
}

/// Expand glob patterns into the files to scan.  Directories are skipped, as are files below any
/// of `exclude_dirs` and files whose canonical path is not valid UTF-8.
///
/// Patterns use the syntax of the [`glob`] crate, for example `src/**/*.rs`.  Relative patterns,
/// and relative `exclude_dirs`, are resolved against the process's current working directory,
/// which is global state outside our control, so pass absolute patterns if the host program
/// changes directory or runs several scans from different threads.
pub fn collect_files<P, D>(
    patterns: impl IntoIterator<Item = P>,
    exclude_dirs: impl IntoIterator<Item = D>,
) -> Result<CollectedFiles, Error>
where
    P: AsRef<str>,
    D: AsRef<Path>,
{
    let mut found = CollectedFiles::default();
    let mut seen: HashSet<PathBuf> = HashSet::new();

    let mut excluded_paths: Vec<PathBuf> = Vec::new();
    for dir in exclude_dirs {
        let dir = dir.as_ref();
        match canonicalize(dir) {
            Ok(path) => excluded_paths.push(path),
            Err(e) => found.warnings.push(format!(
                "Unable to canonicalize excluded directory {}, reason: {}",
                dir.display(),
                e
            )),
        }
    }

    for pattern in patterns {
        let pattern = pattern.as_ref();
        let entries = glob::glob(pattern).map_err(|source| Error::Pattern {
            pattern: pattern.to_string(),
            source,
        })?;

        for entry in entries {
            let specific_file = entry.map_err(Error::Glob)?;
            if !specific_file.is_file() {
                continue;
            }

            let canonical = match canonicalize(&specific_file) {
                Ok(canonical) => canonical,
                Err(e) => {
                    found.warnings.push(format!(
                        "Unable to process file {}, reason {}",
                        specific_file.display(),
                        e
                    ));
                    continue;
                }
            };

            if excluded_paths.iter().any(|ex| canonical.starts_with(ex)) {
                continue;
            }

            // Names end up in JSON and in messages, so a name we can't carry as text is dropped
            // rather than silently mangled.
            if canonical.to_str().is_none() {
                found.warnings.push(format!(
                    "Skipping file {}, canonical path {:?} is not valid UTF-8",
                    specific_file.display(),
                    canonical
                ));
                continue;
            }

            if seen.insert(canonical.clone()) {
                found.files.push(canonical);
            }
        }
    }

    Ok(found)
}

/// Parse the contents of an ignore file: one hash per line as found in [`Duplicate::key`], blank
/// lines and lines starting with `#` are skipped.  Returns the hashes along with any lines that
/// were not valid hashes.  Fails only if reading fails.
pub fn parse_ignore_hashes(reader: impl BufRead) -> io::Result<(HashSet<u64>, Vec<String>)> {
    let mut hashes = HashSet::new();
    let mut invalid = Vec::new();

    for line in reader.lines() {
        let line = line?;
        let l = line.trim();

        if l.is_empty() || l.starts_with('#') {
            continue;
        }
        match l.parse::<u64>() {
            Ok(hash) => {
                hashes.insert(hash);
            }
            Err(_) => invalid.push(l.to_string()),
        }
    }

    Ok((hashes, invalid))
}

/// Read `count` lines of `path` starting at the 1 based line `start_line`, including line
/// terminators and replacing invalid UTF-8.  Stops early at the end of the file.
pub fn read_lines(path: &Path, start_line: usize, count: usize) -> io::Result<String> {
    if start_line == 0 {
        return Err(io::Error::new(
            io::ErrorKind::InvalidInput,
            "line numbers start at 1",
        ));
    }
    let mut reader = BufReader::new(File::open(path)?);
    let mut out = String::new();
    let mut buf: Vec<u8> = Vec::new();

    for line_number in 1..start_line.saturating_add(count) {
        buf.clear();
        if reader.read_until(b'\n', &mut buf)? == 0 {
            break;
        }
        if line_number >= start_line {
            out.push_str(&String::from_utf8_lossy(&buf));
        }
    }
    Ok(out)
}

/// Find text duplicated within or between `files`.
///
/// Duplicates are at least [`Config::min_lines`] long and extended as far as the text keeps
/// matching.  Text that merely repeats itself within one file at overlapping positions is not
/// reported.  A file that can't be read ends up in [`Report::skipped`], the others are still
/// processed.  Paths are used as given, duplicates in `files` are only scanned once.
pub fn find_duplicates<I>(files: I, cfg: &Config) -> Result<Report, Error>
where
    I: IntoIterator,
    I::Item: Into<PathBuf>,
{
    let min_lines = u32::try_from(cfg.min_lines)
        .ok()
        .filter(|&n| n > 0)
        .ok_or_else(|| {
            Error::InvalidConfig(format!(
                "min_lines must be between 1 and {}, got {}",
                u32::MAX,
                cfg.min_lines
            ))
        })?;

    if cfg.threads > MAX_THREADS {
        return Err(Error::InvalidConfig(format!(
            "threads must be at most {}, got {}",
            MAX_THREADS, cfg.threads
        )));
    }
    let threads = match cfg.threads {
        0 => std::thread::available_parallelism().map_or(1, |n| n.get()),
        n => n,
    };

    let pool = rayon::ThreadPoolBuilder::new()
        .num_threads(threads)
        .build()
        .map_err(Error::ThreadPool)?;

    let mut file_lookup = FileId::new();
    let mut files_to_process: Vec<(u32, PathBuf)> = Vec::new();
    for path in files.into_iter().map(Into::into) {
        if let Some(id) = file_lookup.register_file(path.clone())? {
            files_to_process.push((id, path));
        }
    }

    let (collisions, num_lines_scanned, problems) = pool.install(|| {
        let collision_hashes: DashMap<u64, Vec<LineId>> = DashMap::new();
        let file_hashes: Mutex<Vec<Vec<u64>>> = Mutex::new(vec![vec![]; files_to_process.len()]);

        let mut problems: Vec<(u32, String)> = files_to_process
            .par_iter()
            .filter_map(|(id, path)| {
                engine::process_file(
                    *id,
                    path,
                    min_lines as usize,
                    &file_hashes,
                    &collision_hashes,
                )
                .map(|reason| (*id, reason))
            })
            .collect();
        problems.sort_unstable_by_key(|(id, _)| *id);

        let file_hashes = file_hashes.into_inner().unwrap();
        let scanned: u64 = file_hashes.iter().map(|h| h.len() as u64).sum();
        let results = engine::find_collisions(collision_hashes, &file_hashes, min_lines);
        (engine::finalize_collisions(results), scanned, problems)
    });

    let mut report = Report {
        num_files: file_lookup.number_files(),
        num_lines_scanned,
        skipped: problems
            .into_iter()
            .map(|(id, reason)| SkippedFile {
                path: file_lookup.id_to_path(id).to_path_buf(),
                reason,
            })
            .collect(),
        ..Report::default()
    };

    for c in collisions {
        let ignored = cfg.ignore_hashes.contains(&c.key);
        let num_lines = c.num_lines as usize;
        if ignored {
            report.num_ignored += 1;
        } else {
            report.num_duplicate_lines += num_lines as u64 * (c.start_lines.len() as u64 - 1);
        }
        report.duplicates.push(Duplicate {
            key: c.key,
            num_lines,
            ignored,
            locations: c
                .start_lines
                .iter()
                .map(|l| Location {
                    path: file_lookup.id_to_path(l.file_id).to_path_buf(),
                    start_line: l.line_number as usize + 1,
                    end_line: (l.line_number as usize).saturating_add(num_lines),
                })
                .collect(),
        });
    }

    Ok(report)
}

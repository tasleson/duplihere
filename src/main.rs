// SPDX-License-Identifier: GPL-3.0-only
//
// Copyright (C) 2019-2023 Tony Asleson <tony.asleson@gmail.com>

//! Command line front end for the `duplihere` library.

extern crate rags_rs as rags;
use duplihere::{collect_files, find_duplicates, parse_ignore_hashes, Config, Error, Report};
use rags::argparse;
use serde::Serialize;
use std::collections::HashSet;
use std::fs::File;
use std::io::{self, BufReader, Write};
use std::process;

/// Exit status when the ignore file can't be used.
const EXIT_BAD_IGNORE_FILE: i32 = 2;
/// Exit status when the file patterns can't be used or the scan fails.
const EXIT_BAD_INPUT: i32 = 1;

/// Command line options.
#[derive(Debug)]
pub struct Options {
    lines: u32,
    print: bool,
    json: bool,
    file_globs: Vec<String>,
    ignore: String,
    threads: usize,
    exclude_dirs: Vec<String>,
    version: bool,
}

/// Default values for the command line options.
impl Default for Options {
    fn default() -> Options {
        Options {
            lines: 6,
            print: false,
            json: false,
            file_globs: vec![],
            ignore: "".to_string(),
            threads: 4,
            exclude_dirs: vec![],
            version: false,
        }
    }
}

static LONG_DESC: &str = "Find duplicate lines of text in one or more text files.

The duplicated text can be at different levels of indention,
but otherwise needs to be identical.

More information: https://github.com/tasleson/duplihere";

/// Print version information including git metadata
fn print_version() {
    println!("duplihere {}", env!("CARGO_PKG_VERSION"));
    println!("  Git SHA:    {}", env!("VERGEN_GIT_SHA"));
    println!("  Git Branch: {}", env!("VERGEN_GIT_BRANCH"));
    println!("  Git Dirty:  {}", env!("VERGEN_GIT_DIRTY"));
}

/// Open the user supplied file which contains the hash signatures for text that we don't
/// want to report on.  The user explicitly asked for this file, so quietly dropping
/// the ignores it should have contained would silently change the report, fail instead.
fn get_ignore_hashes(file_name: &str) -> HashSet<u64> {
    let fh = match File::open(file_name) {
        Ok(fh) => fh,
        Err(e) => {
            eprintln!(
                "Unable to open supplied ignore file {}, reason: {}",
                file_name, e
            );
            process::exit(EXIT_BAD_IGNORE_FILE);
        }
    };

    match parse_ignore_hashes(BufReader::new(fh)) {
        Ok((hashes, invalid)) => {
            for l in invalid {
                eprintln!("WARNING: Ignore file contains invalid hash value \"{}\"", l);
            }
            hashes
        }
        Err(e) => {
            eprintln!(
                "Unable to read supplied ignore file {}, reason: {}",
                file_name, e
            );
            process::exit(EXIT_BAD_IGNORE_FILE);
        }
    }
}

/// One duplicate in the JSON output.  Unlike the library, line numbers are 0 based.
#[derive(Debug, Serialize)]
struct JsonDuplicate {
    key: u64,
    num_lines: usize,
    files: Vec<(String, usize)>,
}

/// The JSON output.  It has always listed ignored duplicates as well, `num_ignored` says how
/// many of them there are.
#[derive(Debug, Serialize)]
struct JsonReport {
    num_lines: u64,
    num_ignored: u64,
    duplicates: Vec<JsonDuplicate>,
}

impl From<&Report> for JsonReport {
    fn from(report: &Report) -> JsonReport {
        JsonReport {
            num_lines: report.num_duplicate_lines,
            num_ignored: report.num_ignored,
            duplicates: report
                .duplicates
                .iter()
                .map(|d| JsonDuplicate {
                    key: d.key,
                    num_lines: d.num_lines,
                    files: d
                        .locations
                        .iter()
                        .map(|l| (l.path.to_string_lossy().to_string(), l.start_line - 1))
                        .collect(),
                })
                .collect(),
        }
    }
}

/// Display the output as text or structured JSON.
fn print_report(report: &Report, opts: &Options, out: &mut impl Write) -> io::Result<()> {
    if opts.json {
        let json =
            serde_json::to_string_pretty(&JsonReport::from(report)).map_err(io::Error::other)?;
        return writeln!(out, "{}", json);
    }

    for p in report.reported() {
        writeln!(
            out,
            "{}\nHash signature = {}\nFound {} copy & pasted lines in the following files:",
            "*".repeat(80),
            p.key,
            p.num_lines
        )?;

        for l in &p.locations {
            writeln!(
                out,
                "Between lines {} and {} in {}",
                l.start_line,
                l.end_line,
                l.path.display()
            )?;
        }

        if opts.print {
            match p.read_text() {
                Ok(text) => write!(out, "{}", text)?,
                Err(e) => eprintln!(
                    "ERROR: Unable to read duplicate text from {} (deleted during processing?): {}",
                    p.locations[0].path.display(),
                    e
                ),
            }
        }
    }

    writeln!(
        out,
        "Found {} duplicate lines in {} chunks in {} files, {} chunks ignored.\n\
        https://github.com/tasleson/duplihere",
        report.num_duplicate_lines,
        report.reported().count(),
        report.num_files,
        report.num_ignored
    )
}

/// The text we have always printed for a library error.  Where the library's wording has moved
/// on, keep ours the same so that scripts watching stderr keep working.
fn cli_error_message(e: &Error) -> String {
    match e {
        Error::Glob(e) => format!("Unable to process {:?}", e),
        other => other.to_string(),
    }
}

/// Find the duplicates and print them, exits the process for unusable input.
fn run(opts: &Options) -> io::Result<()> {
    let ignore_hashes = if opts.ignore.is_empty() {
        HashSet::new()
    } else {
        get_ignore_hashes(&opts.ignore)
    };

    let collected = collect_files(&opts.file_globs, &opts.exclude_dirs).unwrap_or_else(|e| {
        eprintln!("{}", cli_error_message(&e));
        process::exit(EXIT_BAD_INPUT);
    });
    for w in &collected.warnings {
        eprintln!("WARNING: {}", w);
    }

    // The shared hash tables scale well through ~3-4 threads, then stall, hence the default.
    let cfg = Config {
        min_lines: opts.lines as usize,
        threads: opts.threads,
        ignore_hashes,
    };
    let report = find_duplicates(collected.files, &cfg).unwrap_or_else(|e| {
        eprintln!("{}", e);
        process::exit(EXIT_BAD_INPUT);
    });
    for s in &report.skipped {
        eprintln!(
            "ERROR: Unable to process {}, reason {}",
            s.path.display(),
            s.reason
        );
    }

    print_report(&report, opts, &mut io::stdout().lock())
}

fn main() -> Result<(), rags::Error> {
    // Reset SIGPIPE to default Unix behavior to avoid panic when output is piped
    // to programs like `less` that exit early. This is the standard approach used
    // by CLI tools like ripgrep, fd, etc. See: https://github.com/rust-lang/rust/issues/46016
    #[cfg(unix)]
    unsafe {
        libc::signal(libc::SIGPIPE, libc::SIG_DFL);
    }

    // Check for version flag early, before parser validation
    if std::env::args().any(|arg| arg == "--version" || arg == "-v") {
        print_version();
        return Ok(());
    }

    let mut opts = Options::default();
    let mut parser = argparse!();
    parser
        .app_desc("find duplicate text")
        .app_long_desc(LONG_DESC)
        .group("argument", "description")?
        .flag(
            'v',
            "version",
            "print version information",
            &mut opts.version,
            false,
        )?
        .flag('p', "print", "print duplicate text", &mut opts.print, false)?
        .flag('j', "json", "output JSON", &mut opts.json, false)?
        .arg(
            'l',
            "lines",
            "minimum number of duplicate lines",
            &mut opts.lines,
            Some("<number>"),
            false,
        )?
        .list(
            'f',
            "file",
            "pattern or file eg. \"**/*.[h|c]\" recursive, \"*.py\", \
            \"file.ext\", can repeat",
            &mut opts.file_globs,
            Some("<pattern or specific file>"),
            true,
        )?
        .arg(
            'i',
            "ignore",
            "file containing hash values to ignore, one per line",
            &mut opts.ignore,
            Some("<file name>"),
            false,
        )?
        .arg(
            't',
            "threads",
            "number of threads to utilize. Set to 0 to match #cpu cores",
            &mut opts.threads,
            Some("<thread number>"),
            false,
        )?
        .list(
            'x',
            "exclude-dir",
            "directory to exclude (repeatable). Path must be relative to the start directory",
            &mut opts.exclude_dirs,
            Some("<directory path>"),
            false,
        )?
        .done()?;

    if parser.wants_help() {
        parser.print_help();
    } else if opts.version {
        print_version();
    } else if let Err(e) = run(&opts) {
        eprintln!("Unable to write report: {}", e);
        process::exit(EXIT_BAD_INPUT);
    }

    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    /// The documented defaults used when the user supplies no options.
    #[test]
    fn options_defaults_match_the_documented_values() {
        let opts = Options::default();

        assert_eq!(opts.lines, 6);
        assert_eq!(opts.threads, 4);
        assert!(!opts.print);
        assert!(!opts.json);
        assert!(!opts.version);
        assert!(opts.file_globs.is_empty());
        assert!(opts.exclude_dirs.is_empty());
        assert!(opts.ignore.is_empty());
    }

    fn min3() -> Config {
        Config {
            min_lines: 3,
            ..Config::default()
        }
    }

    /// The JSON keeps its historical shape: 0 based lines, ignored duplicates still listed.
    #[test]
    fn json_report_uses_zero_based_lines_and_lists_ignored() {
        let dir = tempfile::tempdir().unwrap();
        let text = "a\nb\nc\n";
        let (first, second) = (dir.path().join("first"), dir.path().join("second"));
        std::fs::write(&first, format!("x\n{}", text)).unwrap();
        std::fs::write(&second, text).unwrap();
        let files = [&first, &second];

        let found = find_duplicates(files, &min3()).unwrap();
        let key = found.duplicates[0].key;
        let cfg = Config {
            ignore_hashes: HashSet::from([key]),
            ..min3()
        };
        let report = find_duplicates(files, &cfg).unwrap();

        let json = serde_json::to_value(JsonReport::from(&report)).unwrap();

        let name = |p: &std::path::Path| p.to_string_lossy().to_string();
        assert_eq!(
            json,
            serde_json::json!({
                "num_lines": 0,
                "num_ignored": 1,
                "duplicates": [{
                    "key": key,
                    "num_lines": 3,
                    "files": [[name(&second), 0], [name(&first), 1]],
                }],
            })
        );
    }

    /// The glob failure message is the pre library one, which used the Debug form.
    #[test]
    fn glob_error_message_is_unchanged() {
        let err = collect_files(["[x"], [] as [&str; 0]).unwrap_err();
        assert!(cli_error_message(&err).starts_with("Bad glob pattern supplied '[x', error: "));
    }

    /// The glob failure keeps the Debug formatted message from before the library existed, even
    /// though the library's own Display text is nicer.
    #[cfg(unix)]
    #[test]
    fn glob_failure_message_is_the_old_debug_text() {
        use std::os::unix::fs::PermissionsExt;
        let dir = tempfile::tempdir().unwrap();
        let locked = dir.path().join("locked");
        std::fs::create_dir(&locked).unwrap();
        std::fs::set_permissions(&locked, std::fs::Permissions::from_mode(0o0)).unwrap();
        let pattern = format!("{}/locked/*", dir.path().display());
        let result = collect_files([pattern], [] as [&str; 0]);
        std::fs::set_permissions(&locked, std::fs::Permissions::from_mode(0o700)).unwrap();

        let Err(err) = result else {
            eprintln!("skipped: directory permissions are not enforced for this user");
            return;
        };
        let Error::Glob(inner) = &err else {
            panic!("unexpected error {:?}", err);
        };

        let msg = cli_error_message(&err);
        assert_eq!(msg, format!("Unable to process {:?}", inner));
        assert!(msg.starts_with("Unable to process GlobError {"), "{}", msg);
        assert_ne!(msg, err.to_string());
    }
}

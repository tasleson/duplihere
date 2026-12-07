// SPDX-License-Identifier: GPL-3.0-only
//
// Copyright (C) 2019-2023 Tony Asleson <tony.asleson@gmail.com>

//! Tests for the public `find_duplicates` interface, run against real files.

use super::write_file;
use crate::*;
use tempfile::tempdir;

/// Ten distinct lines, used as the text that gets duplicated.
fn block(prefix: &str, count: usize) -> String {
    (0..count).map(|i| format!("{}{}\n", prefix, i)).collect()
}

/// Scan `files` with `min_lines`, the other settings at their defaults.
fn scan(files: &[PathBuf], min_lines: usize) -> Report {
    let cfg = Config {
        min_lines,
        ..Config::default()
    };
    find_duplicates(files.to_vec(), &cfg).unwrap()
}

/// `(path, start, end)` for every location of a duplicate.
fn spans(dup: &Duplicate) -> Vec<(PathBuf, usize, usize)> {
    dup.locations
        .iter()
        .map(|l| (l.path.clone(), l.start_line, l.end_line))
        .collect()
}

#[test]
fn identical_blocks_in_two_files_are_reported_with_one_based_lines() {
    let dir = tempdir().unwrap();
    let dup = block("dup", 8);
    let a = write_file(
        dir.path(),
        "a.txt",
        format!("head\n{}tail-a\n", dup).as_bytes(),
    );
    let b = write_file(
        dir.path(),
        "b.txt",
        format!("x\ny\nz\n    {}", dup.replace('\n', "  \n")).as_bytes(),
    );

    let report = scan(&[a.clone(), b.clone()], 6);

    assert!(report.skipped.is_empty());
    assert_eq!(report.num_files, 2);
    assert_eq!(report.num_ignored, 0);
    assert_eq!(report.num_duplicate_lines, 8);
    assert_eq!(report.duplicates.len(), 1);
    let found = &report.duplicates[0];
    assert_eq!(found.num_lines, 8);
    assert!(!found.ignored);
    assert_eq!(spans(found), vec![(a, 2, 9), (b, 4, 11)]);
    assert_eq!(found.read_text().unwrap(), dup);
    assert_eq!(report.reported().count(), 1);
}

#[test]
fn copies_within_one_file_are_found_but_never_overlap() {
    let dir = tempdir().unwrap();
    let dup = block("dup", 6);
    let apart = write_file(
        dir.path(),
        "apart.txt",
        format!("{}sep\n{}", dup, dup).as_bytes(),
    );
    // A repeating pattern: every window matches the one before it, nothing useful to report.
    let repeating = write_file(dir.path(), "repeat.txt", "same\n".repeat(20).as_bytes());

    let report = scan(std::slice::from_ref(&apart), 6);
    assert_eq!(report.duplicates.len(), 1);
    assert_eq!(
        spans(&report.duplicates[0]),
        vec![(apart.clone(), 1, 6), (apart, 8, 13)]
    );

    assert!(scan(&[repeating], 3).duplicates.is_empty());
}

#[test]
fn min_lines_threshold_is_honored() {
    let dir = tempdir().unwrap();
    let shared = block("s", 5);
    let a = write_file(dir.path(), "a.txt", format!("{}a\n", shared).as_bytes());
    let b = write_file(dir.path(), "b.txt", format!("{}b\n", shared).as_bytes());
    let files = [a, b];

    // (min_lines, expected length of the reported duplicate)
    let cases = [(1, Some(5)), (5, Some(5)), (6, None), (100, None)];
    for (min_lines, expected) in cases {
        let report = scan(&files, min_lines);
        let lens: Vec<usize> = report.duplicates.iter().map(|d| d.num_lines).collect();
        assert_eq!(
            lens,
            expected.into_iter().collect::<Vec<_>>(),
            "{}",
            min_lines
        );
    }
}

#[test]
fn ignore_hashes_flag_and_exclude_duplicates_from_totals() {
    let dir = tempdir().unwrap();
    let text = block("t", 7);
    let a = write_file(dir.path(), "a.txt", text.as_bytes());
    let b = write_file(dir.path(), "b.txt", text.as_bytes());
    let files = vec![a, b];

    let first = scan(&files, 6);
    let key = first.duplicates[0].key;
    assert_eq!(first.num_duplicate_lines, 7);

    let cfg = Config {
        ignore_hashes: [key].into_iter().collect(),
        ..Config::default()
    };
    let report = find_duplicates(files, &cfg).unwrap();

    assert_eq!(report.duplicates.len(), 1);
    assert!(report.duplicates[0].ignored);
    assert_eq!(report.num_ignored, 1);
    assert_eq!(report.num_duplicate_lines, 0);
    assert_eq!(report.reported().count(), 0);
}

#[test]
fn unreadable_files_are_skipped_not_fatal() {
    let dir = tempdir().unwrap();
    let text = block("t", 6);
    let a = write_file(dir.path(), "a.txt", text.as_bytes());
    // Not UTF-8, still decoded (lossily) and compared, so it is not skipped.
    let mut raw = b"\xff\xfe junk\n".to_vec();
    raw.extend_from_slice(text.as_bytes());
    let binary = write_file(dir.path(), "binary.bin", &raw);
    let missing = dir.path().join("missing.txt");
    // Opens fine but can't be read.
    let subdir = dir.path().join("subdir");
    std::fs::create_dir(&subdir).unwrap();

    let report = scan(
        &[a.clone(), missing.clone(), binary.clone(), subdir.clone()],
        6,
    );

    let skipped: Vec<&Path> = report.skipped.iter().map(|s| s.path.as_path()).collect();
    assert_eq!(skipped, vec![missing.as_path(), subdir.as_path()]);
    assert!(report.skipped.iter().all(|s| !s.reason.is_empty()));
    assert_eq!(report.num_files, 4);
    assert_eq!(report.duplicates.len(), 1);
    assert_eq!(
        spans(&report.duplicates[0]),
        vec![(a, 1, 6), (binary, 2, 7)]
    );
}

#[test]
fn repeated_paths_are_scanned_once_and_bad_config_is_an_error() {
    let dir = tempdir().unwrap();
    let a = write_file(dir.path(), "a.txt", block("t", 6).as_bytes());

    let report = scan(&[a.clone(), a], 3);
    assert_eq!(report.num_files, 1);
    assert!(report.duplicates.is_empty());

    for min_lines in [0, usize::MAX] {
        let cfg = Config {
            min_lines,
            ..Config::default()
        };
        let err = find_duplicates(Vec::<PathBuf>::new(), &cfg).unwrap_err();
        assert!(matches!(err, Error::InvalidConfig(_)), "{:?}", err);
    }
}

#[test]
fn read_lines_extracts_a_one_based_range() {
    let dir = tempdir().unwrap();
    let file = write_file(dir.path(), "f.txt", b"a\nb\nc\nd");

    // (start, count, expected)
    let cases = [
        (1, 2, "a\nb\n"),
        (3, 5, "c\nd"),
        (4, 1, "d"),
        (9, 1, ""),
        (2, 0, ""),
    ];
    for (start, count, expected) in cases {
        assert_eq!(read_lines(&file, start, count).unwrap(), expected);
    }
    assert!(read_lines(&file, 0, 1).is_err());
    assert!(read_lines(&dir.path().join("nope"), 1, 1).is_err());
}

#[test]
fn report_serializes_to_json() {
    let dir = tempdir().unwrap();
    let text = block("t", 6);
    let a = write_file(dir.path(), "a.txt", text.as_bytes());
    let b = write_file(dir.path(), "b.txt", text.as_bytes());

    let report = scan(&[a.clone(), b], 6);
    let json = serde_json::to_value(&report).unwrap();

    assert_eq!(json["num_files"], 2);
    assert_eq!(json["duplicates"][0]["locations"][0]["start_line"], 1);
    assert_eq!(
        json["duplicates"][0]["locations"][0]["path"],
        a.to_str().unwrap()
    );
}

/// Two files sharing a 7 line block, the fixture for the tests that only need "some duplicate".
fn two_matching_files(dir: &Path) -> Vec<PathBuf> {
    let text = block("t", 7);
    vec![
        write_file(dir, "one.txt", text.as_bytes()),
        write_file(dir, "two.txt", format!("head\n{}", text).as_bytes()),
    ]
}

#[test]
fn repeated_and_concurrent_calls_give_equal_reports() {
    const CALLS_PER_THREAD: usize = 5;
    let dir = tempdir().unwrap();
    let files = two_matching_files(dir.path());
    let expected = scan(&files, 6);
    assert_eq!(expected.duplicates.len(), 1);

    let reports: Vec<Report> = std::thread::scope(|scope| {
        let handles: Vec<_> = (0..4)
            .map(|_| {
                scope.spawn(|| {
                    (0..CALLS_PER_THREAD)
                        .map(|_| scan(&files, 6))
                        .collect::<Vec<_>>()
                })
            })
            .collect();
        handles
            .into_iter()
            .flat_map(|h| h.join().unwrap())
            .collect()
    });

    assert_eq!(reports.len(), 4 * CALLS_PER_THREAD);
    for report in reports {
        assert_eq!(report, expected);
    }
}

#[test]
fn thread_count_does_not_change_results_and_is_validated() {
    let dir = tempdir().unwrap();
    let files = two_matching_files(dir.path());
    let expected = scan(&files, 6);

    // (threads, accepted)
    let cases = [
        (0, true),
        (1, true),
        (2, true),
        (64, true),
        (MAX_THREADS, true),
        (MAX_THREADS + 1, false),
        (usize::MAX, false),
    ];
    for (threads, accepted) in cases {
        let cfg = Config {
            threads,
            ..Config::default()
        };
        match find_duplicates(files.clone(), &cfg) {
            Ok(report) => {
                assert!(accepted, "threads {} should be rejected", threads);
                assert_eq!(report, expected, "threads {}", threads);
            }
            Err(e) => {
                assert!(!accepted, "threads {}: {}", threads, e);
                assert!(matches!(e, Error::InvalidConfig(_)));
            }
        }
    }
}

#[test]
fn public_types_are_send_and_sync() {
    fn assert_send_sync<T: Send + Sync>() {}
    assert_send_sync::<Config>();
    assert_send_sync::<Report>();
    assert_send_sync::<Duplicate>();
    assert_send_sync::<Location>();
    assert_send_sync::<SkippedFile>();
    assert_send_sync::<CollectedFiles>();
    assert_send_sync::<Error>();
}

#[test]
fn unusual_file_shapes_are_handled() {
    const BODY: [&str; 4] = ["alpha", "beta", "gamma", "delta"];
    let dir = tempdir().unwrap();
    let unix = BODY.join("\n") + "\n";
    // (name, contents, expected start line of the 4 line match in that file)
    let cases: [(&str, String, Option<usize>); 5] = [
        ("unix.txt", unix.clone(), Some(1)),
        ("crlf.txt", BODY.join("\r\n") + "\r\n", Some(1)),
        ("no_newline.txt", format!("x\n{}", BODY.join("\n")), Some(2)),
        ("empty.txt", String::new(), None),
        (
            "other.txt",
            "nothing\nin\ncommon\nat\nall\n".to_string(),
            None,
        ),
    ];
    let files: Vec<PathBuf> = cases
        .iter()
        .map(|(name, contents, _)| write_file(dir.path(), name, contents.as_bytes()))
        .collect();

    let report = scan(&files, 4);

    assert!(report.skipped.is_empty());
    assert_eq!(report.num_files, cases.len());
    assert_eq!(report.duplicates.len(), 1);
    let expected: Vec<(PathBuf, usize, usize)> = cases
        .iter()
        .zip(&files)
        .filter_map(|((_, _, start), path)| start.map(|s| (path.clone(), s, s + 3)))
        .collect();
    let mut found = spans(&report.duplicates[0]);
    found.sort();
    let mut expected = expected;
    expected.sort();
    assert_eq!(found, expected);
}

#[test]
fn empty_inputs_give_an_empty_report() {
    let dir = tempdir().unwrap();
    let empty = write_file(dir.path(), "empty.txt", b"");

    for files in [vec![], vec![empty]] {
        let report = scan(&files, 2);
        assert!(report.duplicates.is_empty());
        assert!(report.skipped.is_empty());
        assert_eq!(report.num_files, files.len());
        assert_eq!(report.num_lines_scanned, 0);
    }
}

#[test]
fn error_messages_read_well() {
    let pattern_err = collect_files(["[x"], [] as [&str; 0]).unwrap_err();
    let cases: Vec<(Error, &str)> = vec![
        (
            Error::InvalidConfig("nope".into()),
            "Invalid configuration: nope",
        ),
        (
            Error::TooManyFiles,
            "Number of files processed exceeds 4294967295",
        ),
        (pattern_err, "Bad glob pattern supplied '[x', error: "),
    ];
    for (err, prefix) in cases {
        assert!(err.to_string().starts_with(prefix), "{}", err);
    }
    // Wrapped errors expose their cause.
    let e = collect_files(["[x"], [] as [&str; 0]).unwrap_err();
    assert!(std::error::Error::source(&e).is_some());
}

/// A thread pool that can't start up is reported with the reason.
#[test]
fn thread_pool_error_displays_its_cause() {
    let cause = rayon::ThreadPoolBuilder::new()
        .num_threads(1)
        .spawn_handler(|_| Err(io::Error::other("no threads for you")))
        .build()
        .unwrap_err();
    let err = Error::ThreadPool(cause);

    let text = err.to_string();
    assert!(
        text.starts_with("Unable to create thread pool: "),
        "{}",
        text
    );
    assert!(std::error::Error::source(&err).is_some());
}

/// Run `collect_files` on a directory the file system refuses to list, which is the one way to
/// get a `GlobError` out of the glob crate.  `None` when we are allowed to read it anyway (root).
#[cfg(unix)]
fn glob_error() -> Option<Error> {
    use std::os::unix::fs::PermissionsExt;
    let dir = tempdir().unwrap();
    let locked = dir.path().join("locked");
    std::fs::create_dir(&locked).unwrap();
    std::fs::set_permissions(&locked, std::fs::Permissions::from_mode(0o0)).unwrap();

    let pattern = format!("{}/locked/*", dir.path().display());
    let result = collect_files([pattern], [] as [&str; 0]);

    std::fs::set_permissions(&locked, std::fs::Permissions::from_mode(0o700)).unwrap();
    result.err()
}

#[cfg(unix)]
#[test]
fn glob_error_displays_with_the_underlying_message() {
    let Some(err) = glob_error() else {
        eprintln!("skipped: directory permissions are not enforced for this user");
        return;
    };
    assert!(matches!(err, Error::Glob(_)), "{:?}", err);
    let text = err.to_string();
    assert!(text.starts_with("Unable to process: "), "{}", text);
    assert!(!text.contains("GlobError {"), "Debug text leaked: {}", text);
    assert!(std::error::Error::source(&err).is_some());
}

#[test]
fn read_text_on_a_deleted_file_is_an_error() {
    let dir = tempdir().unwrap();
    let files = two_matching_files(dir.path());
    let report = scan(&files, 6);
    let dup = &report.duplicates[0];
    assert!(dup.read_text().is_ok());

    std::fs::remove_file(&files[0]).unwrap();

    let err = dup.read_text().unwrap_err();
    assert_eq!(err.kind(), io::ErrorKind::NotFound);
    assert!(dup.locations[1].read_text().is_ok());
}

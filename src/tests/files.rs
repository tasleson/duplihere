// SPDX-License-Identifier: GPL-3.0-only
//
// Copyright (C) 2019-2023 Tony Asleson <tony.asleson@gmail.com>

//! Tests for file name bookkeeping, file discovery and ignore file parsing.

use super::{path_str, write_file};
use crate::engine::*;
use crate::{collect_files, parse_ignore_hashes, Error};
use std::fs::canonicalize;
use std::path::{Path, PathBuf};
use tempfile::tempdir;

/// The canonical, absolute form of a path as `collect_files` reports it.
fn canonical(path: &Path) -> PathBuf {
    canonicalize(path).unwrap()
}

/// Sorted paths out of `collect_files`, which returns them in glob order.
fn sorted(mut found: Vec<PathBuf>) -> Vec<PathBuf> {
    found.sort();
    found
}

/// Ids are handed out in registration order, a path is only ever registered once and the id maps
/// back to the path it was registered with.
#[test]
fn file_id_hands_out_sequential_ids_once_per_path() {
    const NAMES: [&str; 3] = ["alpha", "beta", "gamma"];
    let mut lookup = FileId::new();

    for (expected_id, name) in NAMES.iter().enumerate() {
        let id = lookup.register_file(PathBuf::from(name)).unwrap();
        assert_eq!(id, Some(expected_id as u32), "registering {}", name);
    }
    assert_eq!(lookup.number_files(), NAMES.len());

    for (id, name) in NAMES.iter().enumerate() {
        assert_eq!(lookup.id_to_path(id as u32), Path::new(name));
        assert_eq!(
            lookup.register_file(PathBuf::from(name)).unwrap(),
            None,
            "{} should already be registered",
            name
        );
    }
    assert_eq!(lookup.number_files(), NAMES.len());
}

/// Globs may match directories and may overlap with each other; only real files come back, and
/// each of them exactly once.
#[test]
fn collect_files_skips_directories_and_repeats() {
    let dir = tempdir().unwrap();
    let top = write_file(dir.path(), "a.txt", b"a\n");
    let nested = write_file(dir.path(), "sub/c.txt", b"c\n");
    write_file(dir.path(), "sub/ignored.md", b"not matched\n");
    // A directory whose name matches the glob.
    std::fs::create_dir(dir.path().join("notafile.txt")).unwrap();

    let globs = vec![
        format!("{}/**/*.txt", path_str(dir.path())),
        // Deliberately matches a.txt a second time.
        format!("{}/a.txt", path_str(dir.path())),
    ];
    let found = collect_files(&globs, &[] as &[&Path]).unwrap().files;

    assert_eq!(
        sorted(found),
        sorted(vec![canonical(&top), canonical(&nested)])
    );
}

/// An exclude directory that doesn't exist is a warning, not a failure, and a bad pattern is an
/// error rather than a panic or exit.
#[test]
fn collect_files_reports_problems_without_exiting() {
    let dir = tempdir().unwrap();
    write_file(dir.path(), "a.txt", b"a\n");
    let globs = vec![format!("{}/*.txt", path_str(dir.path()))];

    let found = collect_files(&globs, [dir.path().join("missing")]).unwrap();
    assert_eq!(found.files.len(), 1);
    assert_eq!(found.warnings.len(), 1);
    assert!(found.warnings[0].contains("missing"));

    let err = collect_files(["[unclosed"], &[] as &[&Path]).unwrap_err();
    assert!(matches!(err, Error::Pattern { .. }), "{:?}", err);
}

/// Anything underneath an excluded directory is dropped, including nested files.
#[test]
fn collect_files_filters_excluded_directories() {
    let dir = tempdir().unwrap();
    let keep = write_file(dir.path(), "keep/a.txt", b"a\n");
    write_file(dir.path(), "skip/b.txt", b"b\n");
    write_file(dir.path(), "skip/deeper/c.txt", b"c\n");

    let globs = vec![format!("{}/**/*.txt", path_str(dir.path()))];
    let excludes = vec![dir.path().join("skip")];
    let found = collect_files(&globs, &excludes).unwrap().files;

    assert_eq!(sorted(found), vec![canonical(&keep)]);
}

/// A symlink with a perfectly good name can still canonicalize into a directory whose name
/// isn't UTF-8.  We can't carry such a name as a `String`, so the file is skipped rather than
/// handed on as a lossy name we'd fail to re-open later.
#[cfg(unix)]
#[test]
fn collect_files_skips_names_that_are_not_utf8() {
    use std::ffi::OsStr;
    use std::os::unix::ffi::OsStrExt;

    let dir = tempdir().unwrap();
    let keep = write_file(dir.path(), "keep.txt", b"a\n");

    let odd_dir = dir.path().join(OsStr::from_bytes(b"odd\xff\xfe"));
    std::fs::create_dir(&odd_dir).unwrap();
    std::fs::write(odd_dir.join("target.txt"), b"a\n").unwrap();
    std::os::unix::fs::symlink(odd_dir.join("target.txt"), dir.path().join("link.txt")).unwrap();

    let globs = vec![format!("{}/*.txt", path_str(dir.path()))];
    let found = collect_files(&globs, &[] as &[&Path]).unwrap();

    assert_eq!(sorted(found.files), vec![canonical(&keep)]);
    assert_eq!(found.warnings.len(), 1, "{:?}", found.warnings);
}

/// Blank lines, `#` comments and anything that isn't a u64 are skipped; everything else is
/// available to suppress a result.  Invalid values are handed back so the caller can warn.
#[test]
fn parse_ignore_hashes_keeps_only_valid_hashes() {
    let input = b"42\n\n# a comment\n   \n  18446744073709551615  \nnot-a-hash\n0\n";

    let (hashes, invalid) = parse_ignore_hashes(&input[..]).unwrap();

    let expected: std::collections::HashSet<u64> = [42, u64::MAX, 0].into_iter().collect();
    assert_eq!(hashes, expected);
    assert_eq!(invalid, vec!["not-a-hash".to_string()]);
}

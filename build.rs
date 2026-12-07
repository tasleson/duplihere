// SPDX-License-Identifier: GPL-3.0-only
//
// Copyright (C) 2019-2023 Tony Asleson <tony.asleson@gmail.com>

//! Exposes the git state of the build to the command line tool's `--version` output.  The library
//! does not use it, so nothing is done unless the `cli` feature is on.

use std::path::{Path, PathBuf};
use std::process::Command;

/// Value used when git, or a repository of our own, isn't available, e.g. when building from a
/// source tarball.
const UNKNOWN: &str = "unknown";

/// Run git with `args` and return its trimmed stdout if it succeeded.
fn git(args: &[&str]) -> Option<String> {
    // Don't let `git status` refresh the index behind our back: that makes the index newer than
    // this script's output, and cargo would then rerun the script on the next build too.
    let out = Command::new("git")
        .env("GIT_OPTIONAL_LOCKS", "0")
        .args(args)
        .output()
        .ok()?;
    if !out.status.success() {
        return None;
    }
    Some(String::from_utf8_lossy(&out.stdout).trim().to_string())
}

/// True if the repository git finds from the current directory is the one rooted at this package.
/// Git searches parent directories, so without this a source tree unpacked inside some other
/// repository would report that repository's commit.
fn repo_is_ours() -> bool {
    let (Some(top), Ok(manifest_dir)) = (
        git(&["rev-parse", "--show-toplevel"]),
        std::env::var("CARGO_MANIFEST_DIR"),
    ) else {
        return false;
    };
    match (
        Path::new(&top).canonicalize(),
        Path::new(&manifest_dir).canonicalize(),
    ) {
        (Ok(top), Ok(manifest_dir)) => top == manifest_dir,
        _ => false,
    }
}

/// The files whose change means HEAD, and so the reported commit, may have changed.  Asking git
/// for the paths (instead of assuming `.git/HEAD`) makes this work for linked worktrees, where
/// `.git` is a file, and for branches that only exist in `packed-refs`.  Only files that exist
/// are returned: cargo reruns the script on every build if a watched path is missing.
fn git_state_files() -> Vec<PathBuf> {
    let mut names = vec![
        "HEAD".to_string(),
        "index".to_string(),
        "packed-refs".to_string(),
    ];
    if let Some(head_ref) = git(&["symbolic-ref", "-q", "HEAD"]) {
        names.push(head_ref);
    }
    names
        .iter()
        .filter_map(|name| git(&["rev-parse", "--git-path", name]))
        .map(PathBuf::from)
        .filter(|p| p.exists())
        .collect()
}

fn main() {
    println!("cargo:rerun-if-changed=build.rs");

    if std::env::var_os("CARGO_FEATURE_CLI").is_none() {
        return;
    }

    let (mut sha, mut branch, mut dirty) = (
        UNKNOWN.to_string(),
        UNKNOWN.to_string(),
        UNKNOWN.to_string(),
    );
    if repo_is_ours() {
        for f in git_state_files() {
            println!("cargo:rerun-if-changed={}", f.display());
        }
        sha = git(&["rev-parse", "HEAD"]).unwrap_or(sha);
        branch = git(&["rev-parse", "--abbrev-ref", "HEAD"]).unwrap_or(branch);
        if let Some(status) = git(&["status", "--porcelain", "--untracked-files=no"]) {
            dirty = (!status.is_empty()).to_string();
        }
    }

    println!("cargo:rustc-env=VERGEN_GIT_SHA={}", sha);
    println!("cargo:rustc-env=VERGEN_GIT_BRANCH={}", branch);
    println!("cargo:rustc-env=VERGEN_GIT_DIRTY={}", dirty);
}

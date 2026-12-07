// SPDX-License-Identifier: GPL-3.0-only
//
// Copyright (C) 2019-2023 Tony Asleson <tony.asleson@gmail.com>

//! The duplicate detection engine.  Everything in here works on file ids and line signatures
//! and is independent of how the results are presented, see the crate root for the public API.

use crate::Error;
use dashmap::mapref::entry::Entry;
use dashmap::DashMap;
use rayon::prelude::*;
use std::collections::{HashMap, VecDeque};
use std::fs::File;
use std::io::{prelude::*, BufReader};
use std::path::{Path, PathBuf};
use std::sync::Mutex;
use xxhash_rust::xxh3::{xxh3_64, Xxh3};

/// Generates the signature of one line of text, which should already be trimmed.
pub(crate) fn calculate_hash(line: &str) -> u64 {
    xxh3_64(line.as_bytes())
}

/// Incrementally combines hashes, or small integers, into one digest.  This is XXH3 64 bit with
/// the default seed and secret, which is specified independently of Rust, unlike
/// `std::hash::DefaultHasher`.  Values are fed in as little endian bytes so the result is the
/// same on every platform.
pub(crate) struct Digest(Xxh3);

impl Digest {
    pub(crate) fn new() -> Digest {
        Digest(Xxh3::new())
    }

    pub(crate) fn add_u64(&mut self, v: u64) {
        self.0.update(&v.to_le_bytes());
    }

    pub(crate) fn add_u32(&mut self, v: u32) {
        self.0.update(&v.to_le_bytes());
    }

    pub(crate) fn finish(&self) -> u64 {
        self.0.digest()
    }
}

/// Line numbers are stored as `u32` to keep memory use down, so this is the most lines of one
/// file that we will look at.
const MAX_LINES: usize = u32::MAX as usize;

/// For a given file, walk it line by line calculating, removing leading and trailing WS and
/// calculating the signatures for each line, return the information as a vector of hash signatures.
/// If the file can't be opened or a read fails part way through we return what we have along with
/// a description of the problem, never panic.
pub(crate) fn file_signatures(path: &Path) -> (Vec<u64>, Option<String>) {
    let file = match File::open(path) {
        Ok(file) => file,
        Err(e) => return (Vec::new(), Some(format!("unable to open: {}", e))),
    };

    let mut rc: Vec<u64> = Vec::new();
    let mut reader = BufReader::new(file);
    let mut buf: Vec<u8> = vec![];

    loop {
        match reader.read_until(b'\n', &mut buf) {
            Ok(0) => return (rc, None),
            Ok(_) if rc.len() >= MAX_LINES => {
                return (
                    rc,
                    Some(format!(
                        "file has more than {} lines, ignoring the rest",
                        MAX_LINES
                    )),
                )
            }
            Ok(_) => {
                let l = String::from_utf8_lossy(&buf);
                rc.push(calculate_hash(l.trim()));
                buf.clear();
            }
            Err(e) => return (rc, Some(format!("error while reading: {}", e))),
        }
    }
}

/// For a specific file, calculate the hash signature for 'min_lines' in size using a sliding window
/// so that we can detect duplicate text of at least min_lines in size anywhere in each file.
/// Store the hash signature and start line in a vector of tuples which we will then register
/// in the collision hash.
pub(crate) fn rolling_hashes(file_signatures: &[u64], min_lines: usize) -> Vec<(u64, u32)> {
    let mut rc = vec![];
    let mut prev_hash: u64 = 0;

    for (i, window) in file_signatures.windows(min_lines).enumerate() {
        // Can't happen for files read by file_signatures, which caps the line count.
        let Ok(line_number) = u32::try_from(i) else {
            break;
        };
        let mut s = Digest::new();
        for n in window {
            s.add_u64(*n);
        }

        let digest = s.finish();

        if prev_hash != digest {
            rc.push((digest, line_number));
        }
        prev_hash = digest;
    }

    rc
}

/// Hash one file and register it in `file_hashes` and `collision_hashes`.  Returns the reason
/// the file could not be (fully) read, if any.
pub(crate) fn process_file(
    file_id: u32,
    path: &Path,
    min_lines: usize,
    file_hashes: &Mutex<Vec<Vec<u64>>>,
    collision_hashes: &DashMap<u64, Vec<LineId>>,
) -> Option<String> {
    let (file_signatures, problem) = file_signatures(path);
    let file_rolling_hashes = rolling_hashes(&file_signatures, min_lines);

    file_hashes.lock().unwrap()[file_id as usize] = file_signatures;

    for e in file_rolling_hashes {
        let (r_hash, line_number) = e;
        collision_hashes
            .entry(r_hash)
            .or_insert_with(|| Vec::with_capacity(1))
            .push(LineId {
                file_id,
                line_number,
            });
    }
    problem
}

/// Used to record a section of duplicated text.  We store the hash signature, how many lines
/// match and a vector of file ids and the starting line in the file.
#[derive(Debug)]
pub(crate) struct Collision {
    pub(crate) key: u64,
    pub(crate) num_lines: u32,
    pub(crate) start_lines: Vec<LineId>,
    pub(crate) sig: u64,
}

impl Collision {
    /// A signature for a collision is the hash value of the data that represents the collision,
    /// this is used to identify duplicate result collisions, see _signature for calculation.
    pub(crate) fn signature(&self) -> u64 {
        self.sig
    }

    fn _signature(&mut self) {
        let mut s = Digest::new();

        for i in &self.start_lines {
            let end = u64::from(i.line_number) + 1 + u64::from(self.num_lines);
            s.add_u64(end);
            s.add_u32(i.file_id);
        }
        self.sig = s.finish();
    }

    // Remove overlaps for a collision result when they all refer to the same file.  This gets
    // ugly when a file contains a repeating sequence which is separated by 1 or more lines, but
    // less than the number that are duplicated.
    // A good example of this is:
    // linux/drivers/net/wireless/broadcom/brcm80211/brcmsmac/phy/phytbl_n.c
    pub(crate) fn remove_overlap_same_file(&mut self) {
        let first = self.start_lines[0].file_id;
        let mut keep: VecDeque<LineId> = VecDeque::new();

        // If all the files are the same, process any overlaps.
        if self
            .start_lines
            .iter()
            .all(|line_id| line_id.file_id == first)
        {
            while let Some(cur) = self.start_lines.pop() {
                if let Some(next_one) = self.start_lines.last() {
                    if !(cur.line_number >= next_one.line_number
                        && cur.line_number <= next_one.line_number.saturating_add(self.num_lines))
                    {
                        keep.push_front(cur);
                    }
                } else {
                    keep.push_front(cur);
                    break;
                }
            }
            self.start_lines = Vec::from(keep);
        }
    }

    /// Given a collision, remove duplicate files from it, any overlaps for the same file
    /// and then generate it's signature.  This is done because we can run into some very
    /// interesting text patterns for firmware blobs stored as hex text which have repeating
    /// sequences.  TODO: Revisit the need for this code with actual examples to explain it better.
    /// I should have taken better notes in the code when I was running into these very interesting
    /// results and wondering what the input looked like.
    pub(crate) fn scrub(&mut self) {
        // Remove duplicates from each by sorting and then dedup
        self.start_lines.sort_by(|a, b| {
            a.line_number
                .cmp(&b.line_number)
                .then_with(|| a.file_id.cmp(&b.file_id))
        });
        self.start_lines.dedup();
        self.remove_overlap_same_file();

        self._signature()
    }
}

// Check to see if we are checking for duplicate text in the same file and that one or more lines
// overlap with each other.  There is nothing useful to report when this occurs, because the same
// lines of text match each other in the same file.
pub(crate) fn overlap(left: &LineId, right: &LineId, end: u32) -> bool {
    left.file_id == right.file_id
        && (left.line_number == right.line_number
            || (right.line_number >= left.line_number
                && right.line_number <= left.line_number.saturating_add(end))
            || (left.line_number >= right.line_number
                && left.line_number <= right.line_number.saturating_add(end)))
}

/// Find the largest number of matching lines by going line by line from a known duplication point
/// and recording it if it's bigger than the default number of matching lines
pub(crate) fn maximize_collision(
    file_hashes: &[Vec<u64>],
    l_info: &LineId, // File id (index into file_hashes), line start
    r_info: &LineId, // File id (index into file_hashes, line start
    min_lines: u32,
) -> Option<Collision> {
    let l_h = &file_hashes[l_info.file_id as usize];
    let r_h = &file_hashes[r_info.file_id as usize];

    // If we have collisions and we overlap, skip
    if overlap(l_info, r_info, min_lines) {
        return None;
    }

    let mut offset: u32 = 0;
    let l_num = l_h.len();
    let r_num = r_h.len();
    let mut s = Digest::new();

    loop {
        let l_index = l_info.line_number as usize + offset as usize;
        let r_index = r_info.line_number as usize + offset as usize;

        if l_index < l_num && r_index < r_num {
            if l_h[l_index] == r_h[r_index] {
                s.add_u64(l_h[l_index]);
                offset = offset.saturating_add(1);
            } else {
                break;
            }
        } else {
            break;
        }
    }

    // A bucket collision in the rolling hash lands us here with text that doesn't actually match,
    // so we can walk fewer than min_lines.  Nothing downstream re-checks the length, so drop it
    // here rather than reporting a duplicate shorter than the user asked for.
    if offset < min_lines {
        return None;
    }

    // If after walking we overlap skip too
    if overlap(l_info, r_info, offset) {
        return None;
    }

    let files: Vec<LineId> = vec![*l_info, *r_info];
    Some(Collision {
        key: s.finish(),
        num_lines: offset,
        start_lines: files,
        sig: 0,
    })
}

/// When we have more than one region of text that matches another we will walk all combination
/// of matching text and see if we actually have a bigger overlap of texts.  When we do we will
/// store in in the results hash.
pub(crate) fn walk_collision(
    collisions: &[LineId],
    file_hashes: &[Vec<u64>],
    min_lines: u32,
    results_hash: &DashMap<u64, Collision>,
) {
    for (i, l_id) in collisions[0..(collisions.len() - 1)].iter().enumerate() {
        for r_id in &collisions[i + 1..] {
            if let Some(coll) = maximize_collision(file_hashes, l_id, r_id, min_lines) {
                match results_hash.entry(coll.key) {
                    Entry::Occupied(mut o) => o.get_mut().start_lines.extend(coll.start_lines),
                    Entry::Vacant(o) => {
                        o.insert(coll);
                    }
                }
            }
        }
    }
}

/// At this point in time we have a vector of vectors which contains the line hash signatures and
/// we have also calculated the rolling hash signatures for each file and registered them in the
/// collision_hash.  We now remove any hash entries where the value for the key is 1 and for all
/// the others we will try to determine the maximum size of the collision, aka. the duplicated
/// text number of lines.
pub(crate) fn find_collisions(
    collision_hash: DashMap<u64, Vec<LineId>>,
    file_hashes: &[Vec<u64>],
    min_lines: u32,
) -> DashMap<u64, Collision> {
    let results_hash: DashMap<u64, Collision> = DashMap::new();

    // We have processed all the files, remove entries for which we didn't have any collisions
    // to reduce memory consumption.  Leveraging internals of dashmap to make this work with
    // multiple threads.
    collision_hash
        .shards()
        .iter()
        .par_bridge()
        .for_each(|s| s.write().retain(|_, v| v.get().len() > 1));
    collision_hash.shrink_to_fit();

    let collision_vec: Vec<Vec<LineId>> = collision_hash.into_iter().map(|(_, v)| v).collect();

    collision_vec
        .par_iter()
        .for_each(|e| walk_collision(e, file_hashes, min_lines, &results_hash));

    results_hash
}

/// We have all the data, we now need to do some sorting and duplicate removals.  The result is
/// ordered by number of lines, then by the first location.
pub(crate) fn finalize_collisions(results_hash: DashMap<u64, Collision>) -> Vec<Collision> {
    let mut final_report: Vec<Collision> = results_hash.into_iter().map(|(_, v)| v).collect();
    final_report.par_sort_unstable_by(|a, b| a.num_lines.cmp(&b.num_lines).reverse());

    let mut printable_results: Vec<Collision> = Vec::new();

    {
        let mut chunk_processed: HashMap<u64, bool> = HashMap::new();

        final_report.par_iter_mut().for_each(|ea| ea.scrub());

        for ea in final_report {
            let cs = ea.signature();
            if let std::collections::hash_map::Entry::Vacant(e) = chunk_processed.entry(cs) {
                e.insert(true);
                printable_results.push(ea);
            }
        }
    }

    printable_results.par_sort_unstable_by(|a, b| {
        a.num_lines
            .cmp(&b.num_lines)
            .then_with(|| {
                a.start_lines[0]
                    .line_number
                    .cmp(&b.start_lines[0].line_number)
            })
            .then_with(|| a.start_lines[0].file_id.cmp(&b.start_lines[0].file_id))
    });

    printable_results
}

/// A region of a file, `line_number` is the zero based index of the first line.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) struct LineId {
    pub(crate) file_id: u32,
    pub(crate) line_number: u32,
}

/// Maps file paths to small integer ids and back, so that we only keep one copy of each path in
/// memory and the rest of the engine compares integers instead of paths.
#[derive(Debug, Default)]
pub(crate) struct FileId {
    index_to_path: Vec<PathBuf>,
    path_to_index: HashMap<PathBuf, u32>,
}

impl FileId {
    pub(crate) fn new() -> FileId {
        FileId::default()
    }

    /// Register `path`, returning its new id, or `None` if it was already registered.
    pub(crate) fn register_file(&mut self, path: PathBuf) -> Result<Option<u32>, Error> {
        if self.path_to_index.contains_key(&path) {
            return Ok(None);
        }
        let id = u32::try_from(self.index_to_path.len()).map_err(|_| Error::TooManyFiles)?;
        self.path_to_index.insert(path.clone(), id);
        self.index_to_path.push(path);
        Ok(Some(id))
    }

    /// Given an id return the path it was registered with.
    pub(crate) fn id_to_path(&self, index: u32) -> &Path {
        &self.index_to_path[index as usize]
    }

    /// Number of files we have information for.
    pub(crate) fn number_files(&self) -> usize {
        self.index_to_path.len()
    }
}

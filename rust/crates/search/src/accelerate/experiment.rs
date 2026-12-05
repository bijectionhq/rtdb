//! Point-query experiments over the same trie files and score as the native SQL accelerator.

pub mod workload;

use std::collections::BTreeMap;
use std::time::Duration;

use rtdb_value::id::Iid;

use crate::file::{Ranked, experiment::{Bound, WindowSummary}};

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Fallback { Visibility, IndexCoverage, IdCoverage, ScoreDomain, CandidateLimit }

#[derive(Debug, Default)]
pub struct Work {
    pub files: usize,
    pub windows: usize,
    pub scored: usize,
    pub hidden: usize,
    pub preparation: Duration,
    pub summary_bytes: usize,
}

/// An index-scored hit carrying a canonical integer ID for a point fetch at the captured basis.
#[derive(Debug)]
pub struct Hit {
    pub iid: Iid,
    pub id: i64,
    pub score: f64,
}

type Cursor = (BTreeMap<u32, usize>, Ranked, Option<(String, String)>);

fn best(cursors: &[Cursor], summaries: &BTreeMap<(String, String), WindowSummary>) -> Option<(usize, Bound)> {
    cursors.iter().enumerate().filter_map(|(index, (_, cursor, summary))| {
        cursor.experimental_bound(summary.as_ref().map(|key| &summaries[key])).map(|bound| (index, bound))
    }).max_by(|left, right| left.1.compare(right.1))
}

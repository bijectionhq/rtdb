use std::collections::BTreeSet;

use async_trait::async_trait;
use rtdb_fold::meta::{CustodyGroupId, Cut};
use rtdb_index::{HeadState, read::Read};
use rtdb_types::{Result, TableRef, rtdb_v1::{Basis, Claim}};

use crate::{CustodyContributors, CustodyScan, HeldQueryRead, ScopedLabels, cut};

/// The head a session capture reads against and the cut it selected there: each of its statements makes its own tables
/// resident against the head.
pub struct QueryHead {
    pub head: HeadState,
    pub cut: Cut,
    pub custody_groups: BTreeSet<CustodyGroupId>,
    /// Set where the head holds custody groups: a context reading `head` installs it to open the sealed rows.
    pub custody_scan: Option<CustodyScan>,
    pub key_generation: Option<u64>,
}

pub struct QueryView {
    /// The read law's filtered read: no serving path builds a view any other way.
    pub snapshot: Read,
    pub cut: Cut,
    pub claim: Option<Claim>,
    pub custody_groups: BTreeSet<CustodyGroupId>,
    pub custody_contributors: Option<CustodyContributors>,
    pub scoped_source_basis: Option<Basis>,
    /// Set on a label-scoped read: the query context drops what the scope cannot read as it scans.
    pub label_filter: Option<ScopedLabels>,
    /// Set where the cut may hold custody-sealed rows: the query context opens them as it scans.
    pub custody_scan: Option<CustodyScan>,
    pub key_generation: Option<u64>,
}

#[async_trait]
impl HeldQueryRead for QueryHead {
    fn cut(&self) -> Cut { self.cut }

    async fn resident(&self, tables: &[TableRef]) -> Result<Read> {
        cut::resident(&self.head, self.cut, tables).await
    }
}

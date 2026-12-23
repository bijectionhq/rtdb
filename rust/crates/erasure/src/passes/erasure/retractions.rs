//! The versions that an erase takes from one view of a table and that its ledger entry does not name, held against the
//! index sections of the whole view.
//!
//! The retraction of a version lies beside the event that ended it, so often in another file than the version. A version
//! that an entry names is looked for in every section by that name. One that only its unit names is known to the file that
//! holds it alone, so the files of a view are read first and their sections after them.

use std::sync::Arc;

use rtdb_catalog::proto::publication;
use rtdb_fold_core::erasure::EraseMark;
use rtdb_fold_persisted::persisted::HeldVersions;
use rtdb_index::projection::VersionId;
use rtdb_store::ObjectRead;
use rtdb_unit_store::unit_store::UnitStore;
use rtdb_value::{error::Result, id::Iid, timestamp::Timestamp};

use super::{line_step, plan::{SourceCut, SourceCuts}};

/// Passive: versions of the files of one view, each with the version line that it counts on.
pub(super) struct ViewVersions<'a> {
    lines: &'a SourceCuts,
    files: Vec<(SourceCut, Arc<HeldVersions>)>,
}

/// These versions as the sections beside the files of one line name them: those of each file with the last version that its
/// line and this one share.
pub(super) struct LineVersions<'a>(Vec<(Option<u64>, &'a HeldVersions)>);

impl LineVersions<'_> {
    /// Whether an entry that names `version` names one of these. Another line gives the same number to another commit past
    /// their fork, and that one's row can stand.
    pub(super) fn names(&self, version: &VersionId) -> bool {
        let mark = EraseMark { time: Timestamp(version.system_from), version: version.version, ordinal: version.ordinal };
        self.0.iter().any(|(shared, held)| {
            line_step::means_one_commit(*shared, version.version)
                && held.versions.get(&Iid(version.iid)).is_some_and(|versions| versions.contains(&mark))
        })
    }
}

impl<'a> ViewVersions<'a> {
    pub(super) fn over(lines: &'a SourceCuts) -> Self { Self { lines, files: Vec::new() } }

    /// Adds what was found in a file of the line `source`.
    pub(super) fn add(&mut self, source: SourceCut, versions: Arc<HeldVersions>) {
        if !versions.versions.is_empty() { self.files.push((source, versions)); }
    }

    /// What the sections beside the files of the line `source` must not name.
    pub(super) fn on(&self, source: SourceCut) -> Result<LineVersions<'_>> {
        let files = self.files.iter().map(|(line, versions)| Ok((self.lines.shared(*line, source)?, versions.as_ref())));
        Ok(LineVersions(files.collect::<Result<_>>()?))
    }

    /// Whether a section beside `file` that still opens names one of these versions, asserted or retracted.
    pub(super) async fn named_beside(&self, store: &UnitStore, file: &publication::File, source: SourceCut) -> Result<bool> {
        if self.files.is_empty() { return Ok(false) }
        let named = self.on(source)?;
        for held in &file.sections {
            let Some((key, _, _)) = super::sealed_object(held.object.as_ref())? else { continue };
            match store.read_object(&key, ObjectRead::Whole).await {
                Ok(bytes) => {
                    let section = rtdb_index::section::Section::decode(&bytes)?;
                    if section.entries().iter().any(|entry| named.names(&entry.version)) { return Ok(true) }
                }
                Err(rtdb_blob::error::Error::KeyPunctured { .. }) => {}
                Err(error) => return Err(error.into()),
            }
        }
        Ok(false)
    }
}

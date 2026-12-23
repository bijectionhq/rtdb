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
use rtdb_value::{coord::Version, error::Result, id::Iid, timestamp::Timestamp};

use super::plan::SourceCut;

struct FileVersions {
    source: SourceCut,
    capped_at: Version,
    versions: Arc<HeldVersions>,
}

/// Passive: versions of the files of one view, each with the version line that it counts on.
#[derive(Default)]
pub(super) struct ViewVersions(Vec<FileVersions>);

impl ViewVersions {
    /// Adds what was found in a file of the line `source` that the view reads through `capped_at`.
    pub(super) fn add(&mut self, source: SourceCut, capped_at: Version, versions: Arc<HeldVersions>) {
        if !versions.versions.is_empty() { self.0.push(FileVersions { source, capped_at, versions }); }
    }

    /// Whether an entry of a section beside a file of the line `source` names one of these versions. Two lines count alike
    /// from their fork on, so a file of another line can end a version only up to where the view reads that version's line.
    pub(super) fn names(&self, source: SourceCut, version: &VersionId) -> bool {
        let mark = EraseMark { time: Timestamp(version.system_from), version: version.version, ordinal: version.ordinal };
        self.0.iter().any(|file| {
            (file.source == source || mark.version <= file.capped_at.0)
                && file.versions.versions.get(&Iid(version.iid)).is_some_and(|versions| versions.contains(&mark))
        })
    }

    /// Whether a section beside `file` that still opens names one of these versions, asserted or retracted.
    pub(super) async fn named_beside(&self, store: &UnitStore, file: &publication::File, source: SourceCut) -> Result<bool> {
        if self.0.is_empty() { return Ok(false) }
        for held in &file.sections {
            let Some((key, _, _)) = super::sealed_object(held.object.as_ref())? else { continue };
            match store.read_object(&key, ObjectRead::Whole).await {
                Ok(bytes) => {
                    let section = rtdb_index::section::Section::decode(&bytes)?;
                    if section.entries().iter().any(|entry| self.names(source, &entry.version)) { return Ok(true) }
                }
                Err(rtdb_blob::error::Error::KeyPunctured { .. }) => {}
                Err(error) => return Err(error.into()),
            }
        }
        Ok(false)
    }
}

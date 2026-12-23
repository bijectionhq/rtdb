//! The sections of a record that is not a transaction, with the evidence the log asks for them.
//!
//! A file record adds names to a catalog and a root record names the catalog, so the log takes either only while its
//! objects are known to be stored. [`RecordSections`] has one maker for each, and a maker for the records that name no
//! object.

use super::{Anomaly, Append, DatabaseId, Lsn, Record, Result, SectionFamily, Timestamp, WriterEpoch};
use rtdb_catalog::publish::RootPublish;
use rtdb_fold_persisted::durable_roots::publication::{FileRecords, PublishableNow};
use rtdb_history::Entry;
use rtdb_log::segment_log::Entry as LogEntry;
use rtdb_tx::replay::AdmittedRoot;

/// The sections of one record, and the time by which a keeper must admit it.
pub(in crate::pipeline) struct RecordSections {
    sections: Entry,
    until: Option<Timestamp>,
}

impl RecordSections {
    /// Sections that name no stored object. It refuses a file record and a root record.
    pub(in crate::pipeline) fn plain(sections: Entry) -> Result<Self> {
        if sections.any_in(SectionFamily::names_stored_objects) {
            return Err(Anomaly::from_code(rtdb_fold_persisted::errors::RECORD_NAMES_UNSTORED,
                "A file record or a root record is appended only with the evidence that its objects are stored"));
        }
        Ok(Self { sections, until: None })
    }

    /// The record of a restore or of a birth that seals its frame with no writer seated, in the writer epoch `epoch`.
    /// A restore reaches no other maker than [`Self::plain`], so the record names no stored object.
    pub(in crate::pipeline) fn into_beacon(self, epoch: WriterEpoch) -> LogEntry<Record> {
        LogEntry {
            epoch, record: Record::Beacon, sections: self.sections, witnessed: Vec::new(), fork: None, coordinates: Default::default(),
        }
    }

    /// The file records of `ready`, one record each, for an append by the writer `epoch` of `database`.
    pub(super) fn files(ready: PublishableNow<FileRecords>, database: DatabaseId, epoch: WriterEpoch) -> Result<Vec<Self>> {
        let (files, until) = claimed(ready, database, epoch)?;
        Ok(files.into_entries().into_iter().map(|sections| Self { sections, until }).collect())
    }

    /// The record of the stored root `ready` at `at`, where the applied prefix admitted this very root.
    pub(super) fn root(
        admitted: AdmittedRoot, ready: PublishableNow<RootPublish>, at: Lsn, database: DatabaseId, epoch: WriterEpoch,
    ) -> Result<Self> {
        let (named, until) = claimed(ready, database, epoch)?;
        let publish = admitted.record_at(at).filter(|admitted| *admitted == named)
            .ok_or_else(|| Anomaly::from_code(crate::errors::ROOT_OVERTAKEN, "Another record took the root's position"))?;
        Ok(Self { sections: Entry::single(&rtdb_fold_persisted::sections::RootPublish(publish))?, until })
    }
}

/// The records or the root of `ready` for an append by the writer `epoch` of `database`, with the time its claim ends.
fn claimed<T>(ready: PublishableNow<T>, database: DatabaseId, epoch: WriterEpoch) -> Result<(T, Option<Timestamp>)> {
    let (named, until) = ready.append_by(database, epoch)
        .ok_or_else(|| Anomaly::from_code(crate::errors::ROOT_OVERTAKEN, "The claim on a published object belongs to another writer"))?;
    Ok((named, until.map(Timestamp)))
}

impl Append {
    /// Makes this the append of `record`.
    pub(super) fn carry(&mut self, record: RecordSections) {
        self.entry.sections = record.sections;
        self.admit_before = record.until;
        self.claim_end = record.until;
    }
}

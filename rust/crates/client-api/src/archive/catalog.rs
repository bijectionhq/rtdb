//! A point-in-time archive: immutable sealed objects, and the catalog that orders them.
use rtdb_derivation::archive as engine;
use rtdb_history::archive::{ArchiveIndex, ArchivePoint, Commit, Mutation, RestoreTarget, Row};
use rtdb_value::coord::Version;
use serde::{Deserialize, Serialize};

use super::{ArchiveError, Digest};

/// Where the objects of an archive are kept, each under the digest of its bytes.
pub trait ArchiveSink {
    fn get(&self, object: Digest) -> Result<Vec<u8>, ArchiveError>;

    /// The object can be read again, by anyone and after a crash, when this returns.
    fn put(&self, object: Digest, bytes: &[u8]) -> Result<(), ArchiveError>;
}

struct Objects<'a>(&'a dyn ArchiveSink);

impl engine::Objects for Objects<'_> {
    type Error = ArchiveError;
    fn get(&self, id: Digest) -> Result<Vec<u8>, ArchiveError> { self.0.get(id) }
    fn put(&self, id: Digest, bytes: &[u8]) -> Result<(), ArchiveError> { self.0.put(id, bytes) }
}

/// One cut of an archive. Its digest names the whole history up to it.
#[derive(Clone, Copy, Debug, Eq, PartialEq, Serialize, Deserialize)]
#[serde(transparent)]
pub struct ArchiveCut(ArchivePoint);

impl ArchiveCut {
    pub fn version(&self) -> Version { Version(self.0.commit_seq) }
    pub fn timestamp_us(&self) -> u64 { self.0.timestamp_us }
    pub fn digest(&self) -> Digest { self.0.cut_digest }
}

/// One row as the archive keeps it. The caller seals `label` and `value`, and the archive opens neither.
#[derive(Eq, PartialEq)]
pub struct SealedRow {
    pub key: Digest,
    /// The one erasure unit that the row depends on.
    pub subject: Digest,
    pub label: Vec<u8>,
    pub value: Vec<u8>,
}

pub enum ArchiveEdit {
    Put(SealedRow),
    /// Also for a row that was refused when it was sealed, so that it hides the image before it.
    Delete(Digest),
}

impl ArchiveEdit {
    fn into_mutation(self) -> Mutation<engine::SealedRow> {
        match self {
            Self::Put(SealedRow { key, subject, label, value }) => Mutation::Put(Row { key, subject_id: subject, label, value }),
            Self::Delete(key) => Mutation::Delete(key),
        }
    }
}

/// One commit of the database. The commits of an archive have no gap.
pub struct ArchiveCommit {
    pub version: Version,
    pub timestamp_us: u64,
    pub edits: Vec<ArchiveEdit>,
}

/// The newest cut at or before a point.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum RestoreAt {
    TimestampUs(u64),
    Version(Version),
}

/// The rows of one cut, without those whose unit is erased.
pub struct Restored {
    pub cut: ArchiveCut,
    pub rows: Vec<SealedRow>,
}

/// The order of the objects of an archive. Store it conditionally, and only after its newest object is durable.
#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(transparent)]
pub struct ArchiveCatalog(ArchiveIndex);

/// An object that is not stored yet, and the catalog that will name it.
///
/// The catalog comes out only through [`Self::store`], so none names an object that is not durable. A caller that records what
/// it is about to write reads [`Self::object`] first.
#[must_use = "nothing is archived until the proposal is stored"]
pub struct ArchiveProposal {
    catalog: ArchiveIndex,
    cut: ArchivePoint,
    object: Digest,
    bytes: Vec<u8>,
}

impl ArchiveProposal {
    pub fn cut(&self) -> ArchiveCut { ArchiveCut(self.cut) }
    pub fn object(&self) -> Digest { self.object }
    pub fn size(&self) -> usize { self.bytes.len() }

    pub fn store(self, sink: &dyn ArchiveSink) -> Result<ArchiveCatalog, ArchiveError> {
        sink.put(self.object, &self.bytes)?;
        Ok(ArchiveCatalog(self.catalog))
    }
}

impl ArchiveCatalog {
    /// Begins an archive with every row at one cut.
    pub fn begin(version: Version, timestamp_us: u64, rows: Vec<ArchiveEdit>) -> Result<ArchiveProposal, ArchiveError> {
        let rows = rows.into_iter().map(ArchiveEdit::into_mutation).collect();
        let (catalog, bytes) = engine::plan_create(timestamp_us, version.0, rows)?;
        let entry = catalog.tip()?;
        Ok(ArchiveProposal { catalog, cut: entry.point, object: entry.object_digest, bytes })
    }

    /// Adds the commits that follow the tip.
    pub fn append(&self, commits: Vec<ArchiveCommit>) -> Result<ArchiveProposal, ArchiveError> {
        let commits = commits.into_iter().map(|commit| Commit {
            timestamp_us: commit.timestamp_us, commit_seq: commit.version.0,
            changes: commit.edits.into_iter().map(ArchiveEdit::into_mutation).collect(),
        }).collect();
        let mut catalog = self.0.clone();
        let (entry, bytes) = engine::plan_append(&mut catalog, commits)?;
        Ok(ArchiveProposal { catalog, cut: entry.point, object: entry.object_digest, bytes })
    }

    /// Writes the rows of the tip into one object without those that `erased` names, so that the objects before it can go.
    pub fn checkpoint(
        &self, sink: &dyn ArchiveSink, erased: impl FnMut(Digest) -> bool,
    ) -> Result<ArchiveProposal, ArchiveError> {
        let tip = self.0.checkpoint_tip()?.point;
        let objects = Objects(sink);
        let plan = engine::resolve(&objects, &self.0, RestoreTarget::CommitSeq(tip.commit_seq), Some(tip))?;
        let redacted = plan.replay(&objects)?.redact(erased);
        let mut catalog = self.0.clone();
        let (entry, bytes) = redacted.plan_checkpoint(&mut catalog)?;
        Ok(ArchiveProposal { catalog, cut: entry.point, object: entry.object_digest, bytes })
    }

    /// The cut that a restore would take, for a pin. It reads at most one object.
    pub fn resolve(&self, sink: &dyn ArchiveSink, at: RestoreAt) -> Result<ArchiveCut, ArchiveError> {
        Ok(ArchiveCut(engine::resolve(&Objects(sink), &self.0, target(at), None)?.point()))
    }

    /// The rows of a cut. `erased` is the caller's current list and not that of the cut. With `pin` the cut must be that one.
    pub fn restore(
        &self, sink: &dyn ArchiveSink, at: RestoreAt, pin: Option<ArchiveCut>, erased: impl FnMut(Digest) -> bool,
    ) -> Result<Restored, ArchiveError> {
        let objects = Objects(sink);
        let plan = engine::resolve(&objects, &self.0, target(at), pin.map(|pin| pin.0))?;
        let cut = ArchiveCut(plan.point());
        let rows = plan.replay(&objects)?.live_rows(erased).map(|Row { key, subject_id, label, value }| {
            SealedRow { key, subject: subject_id, label, value }
        }).collect();
        Ok(Restored { cut, rows })
    }

    /// Forgets what lies before the checkpoint at `checkpoint`. Delete the objects once this catalog is stored.
    pub fn retire_before(&mut self, checkpoint: ArchiveCut, pins: &[ArchiveCut]) -> Result<(), ArchiveError> {
        Ok(self.0.retire_before(checkpoint.0.commit_seq, pins.iter().map(|pin| &pin.0))?)
    }

    pub fn tip(&self) -> Result<ArchiveCut, ArchiveError> { Ok(ArchiveCut(self.0.tip()?.point)) }

    /// Every object that the archive needs, from the oldest one.
    pub fn objects(&self) -> impl Iterator<Item = Digest> { self.0.entries().map(|entry| entry.object_digest) }
}

fn target(at: RestoreAt) -> RestoreTarget {
    match at {
        RestoreAt::TimestampUs(time) => RestoreTarget::TimestampUs(time),
        RestoreAt::Version(version) => RestoreTarget::CommitSeq(version.0),
    }
}


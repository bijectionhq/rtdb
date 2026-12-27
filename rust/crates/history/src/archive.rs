//! Passive history index for portable, sealed row archives.
//! The caller authenticates the index and supplies current erasure evidence.
//! A cut names one logical version independent of physical segment boundaries.

#![allow(unexpected_cfgs)]

use serde::{Deserialize, Serialize};

pub mod publication;

#[path = "archive_step.rs"]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod archive_step;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod archive_w38_step;

pub type Digest = [u8; 32];
pub type RowKey = [u8; 32];
pub type SubjectId = [u8; 32];

/// Fixed-size conservative index of an immutable dependency selection.
/// A missing prefix proves disjointness. A hit can require an extra visit
/// but never replaces an exact membership or closure lookup.
#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
pub struct ClosureScope(Box<[[u64; 32]; 32]>);

#[allow(clippy::indexing_slicing, reason = "A 16-bit prefix has two five-bit word coordinates and one six-bit offset.")]
impl ClosureScope {
    pub fn prefix(unit: &Digest) -> u16 {
        let [a, b, ..] = *unit;
        archive_w38_step::prefix_of(a, b)
    }

    pub fn new<'a>(units: impl IntoIterator<Item = &'a Digest>) -> Self {
        let mut words = Box::new([[0; 32]; 32]);
        for unit in units {
            let (row, word, bit) = archive_w38_step::place_of(Self::prefix(unit));
            words[row][word] = archive_w38_step::marked(words[row][word], bit);
        }
        Self(words)
    }

    pub fn contains_prefix(&self, prefix: u16) -> bool {
        let (row, word, bit) = archive_w38_step::place_of(prefix);
        archive_w38_step::is_marked(self.0[row][word], bit)
    }

    pub fn contains(&self, unit: &Digest) -> bool {
        self.contains_prefix(Self::prefix(unit))
    }
}

/// A row depends on a single opaque erasure unit. The owner chooses its
/// policy label and the protected representation of the value.
#[derive(Eq, PartialEq, Serialize, Deserialize)]
pub struct Row<L, V> {
    pub key: RowKey,
    pub subject_id: SubjectId,
    pub label: L,
    pub value: V,
}

#[derive(Eq, PartialEq, Serialize, Deserialize)]
pub enum Mutation<R> {
    Put(R),
    Delete(RowKey),
}

#[derive(Eq, PartialEq, Serialize, Deserialize)]
pub struct Commit<R> {
    pub timestamp_us: u64,
    pub commit_seq: u64,
    pub changes: Vec<Mutation<R>>,
}

impl<L, V> Commit<Row<L, V>> {
    pub fn protect<T, P, E>(
        self,
        mut seal: impl FnMut(Row<L, V>) -> Result<Option<(T, P)>, E>,
    ) -> Result<Commit<Row<T, P>>, E> {
        Ok(Commit {
            timestamp_us: self.timestamp_us,
            commit_seq: self.commit_seq,
            changes: self
                .changes
                .into_iter()
                .map(|edit| edit.protect(&mut seal))
                .collect::<Result<_, E>>()?,
        })
    }
}

impl<L, V> Mutation<Row<L, V>> {
    /// An overwrite denied during sealing must shadow the previous row.
    pub fn protect<T, P, E>(
        self,
        seal: impl FnOnce(Row<L, V>) -> Result<Option<(T, P)>, E>,
    ) -> Result<Mutation<Row<T, P>>, E> {
        Ok(match self {
            Self::Delete(key) => Mutation::Delete(key),
            Self::Put(row) => {
                let key = row.key;
                let subject_id = row.subject_id;
                match seal(row)? {
                    Some((label, value)) => Mutation::Put(Row {
                        key,
                        subject_id,
                        label,
                        value,
                    }),
                    None => Mutation::Delete(key),
                }
            }
        })
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Refusal {
    /// Fresh release authority could not be established. Retain the prior
    /// checkpoint. This carries no evidence of collection or invalidation.
    AuthorityUnavailable,
    /// The installation revoked or does not admit the selected disclosure.
    GrantRevoked,
    /// Writer tenure, selected head or erasure coverage changed.
    SourceChanged,
    /// The observation provider could not answer. Retry without advancing.
    ProviderUnavailable,
    /// Retired erasure pages are being looked up. Retry this same
    /// selection without advancing or discarding its predecessor.
    ClosurePending,
    /// Reconcile the exact transfer before retrying. It may have left custody.
    PublicationUnknown,
    InvalidHistory,
    OutsideArchive,
    Corrupt,
    Pinned,
    TooLarge,
}

impl std::fmt::Display for Refusal {
    fn fmt(&self, out: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(out, "archive refusal {self:?}")
    }
}

impl std::error::Error for Refusal {}

#[derive(Clone, Copy, Debug, Eq, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ArchivePoint {
    pub timestamp_us: u64,
    pub commit_seq: u64,
    pub cut_digest: Digest,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct IndexEntry {
    pub point: ArchivePoint,
    pub first_timestamp_us: u64,
    pub object_digest: Digest,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq, Serialize, Deserialize)]
pub enum RestoreTarget {
    TimestampUs(u64),
    CommitSeq(u64),
}

impl RestoreTarget {
    pub fn includes(self, point: ArchivePoint) -> bool {
        match self {
            Self::TimestampUs(time) => archive_step::reaches(point.timestamp_us, time),
            Self::CommitSeq(seq) => archive_step::reaches(point.commit_seq, seq),
        }
    }

    fn past(self, point: ArchivePoint) -> bool {
        match self {
            Self::TimestampUs(time) => archive_step::lies_past(time, point.timestamp_us),
            Self::CommitSeq(seq) => archive_step::lies_past(seq, point.commit_seq),
        }
    }

    /// Whether the segment `next`, which this target does not include, holds a part of what it asks for after `prior`.
    fn opens(self, prior: IndexEntry, next: &IndexEntry) -> bool {
        match self {
            Self::TimestampUs(time) => archive_step::reaches(next.first_timestamp_us, time),
            Self::CommitSeq(seq) => archive_step::lies_past(seq, prior.point.commit_seq),
        }
    }
}

#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct Epoch {
    previous: Option<Digest>,
    base: IndexEntry,
    segments: Vec<IndexEntry>,
}

impl Epoch {
    fn tip(&self) -> IndexEntry {
        self.segments.last().copied().unwrap_or(self.base)
    }

    fn follows(prior: IndexEntry, entry: IndexEntry) -> bool {
        archive_step::follows(
            (prior.point.commit_seq, prior.point.timestamp_us),
            entry.point.commit_seq,
            entry.first_timestamp_us,
            entry.point.timestamp_us,
        )
    }

    /// Whether this epoch can stand after `last`, or first where there is none.
    fn is_admitted(&self, last: Option<&Self>) -> bool {
        let rooted = archive_step::is_rooted(
            self.base.first_timestamp_us == self.base.point.timestamp_us,
            self.previous.is_some(),
            self.base.point.cut_digest == self.base.object_digest,
        );
        let continued = last.map(|prior| {
            let tip = prior.tip();
            archive_step::continues(
                !prior.segments.is_empty(),
                self.previous == Some(tip.object_digest),
                self.base.point == tip.point,
            )
        });
        archive_step::is_admitted(rooted, continued)
    }

    /// Whether each segment goes on from the one before it, and the first one from the base.
    fn is_ordered(&self) -> bool {
        let mut prior = self.base;
        for &entry in &self.segments {
            if !Self::follows(prior, entry) {
                return false;
            }
            prior = entry;
        }
        true
    }
}

/// A nonempty ordered index. Every checkpoint repeats the exact preceding
/// cut. Retirement can leave the first checkpoint's predecessor unavailable.
#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(try_from = "Vec<Epoch>")]
pub struct ArchiveIndex(Vec<Epoch>);

impl TryFrom<Vec<Epoch>> for ArchiveIndex {
    type Error = Refusal;

    fn try_from(epochs: Vec<Epoch>) -> Result<Self, Self::Error> {
        let mut last: Option<&Epoch> = None;
        for epoch in &epochs {
            if !epoch.is_admitted(last) || !epoch.is_ordered() {
                return Err(Refusal::Corrupt);
            }
            last = Some(epoch);
        }
        last.ok_or(Refusal::Corrupt)?;
        Ok(Self(epochs))
    }
}

/// Only the last segment may need a partial opening, even for tied times.
pub struct Selection<'a> {
    pub previous: Option<Digest>,
    pub base: IndexEntry,
    pub complete: &'a [IndexEntry],
    pub partial: Option<IndexEntry>,
}

impl ArchiveIndex {
    pub fn start(timestamp_us: u64, commit_seq: u64, object_digest: Digest) -> Self {
        let point = ArchivePoint {
            timestamp_us,
            commit_seq,
            cut_digest: object_digest,
        };
        let base = IndexEntry {
            point,
            first_timestamp_us: point.timestamp_us,
            object_digest,
        };
        Self(vec![Epoch {
            previous: None,
            base,
            segments: Vec::new(),
        }])
    }

    pub fn entries(&self) -> impl Iterator<Item = &IndexEntry> {
        self.0
            .iter()
            .flat_map(|epoch| std::iter::once(&epoch.base).chain(epoch.segments.iter()))
    }

    pub fn tip(&self) -> Result<IndexEntry, Refusal> {
        self.0.last().map(Epoch::tip).ok_or(Refusal::Corrupt)
    }

    pub fn append(&mut self, segment: IndexEntry) -> Result<(), Refusal> {
        let epoch = self.0.last_mut().ok_or(Refusal::Corrupt)?;
        if !Epoch::follows(epoch.tip(), segment) {
            return Err(Refusal::InvalidHistory);
        }
        epoch.segments.push(segment);
        Ok(())
    }

    pub fn checkpoint_tip(&self) -> Result<IndexEntry, Refusal> {
        self.0
            .last()
            .and_then(|epoch| epoch.segments.last())
            .copied()
            .ok_or(Refusal::InvalidHistory)
    }

    pub fn checkpoint(&mut self, prior: IndexEntry, object_digest: Digest) -> Result<IndexEntry, Refusal> {
        if self.checkpoint_tip()? != prior {
            return Err(Refusal::InvalidHistory);
        }
        let base = IndexEntry {
            point: prior.point,
            first_timestamp_us: prior.point.timestamp_us,
            object_digest,
        };
        self.0.push(Epoch {
            previous: Some(prior.object_digest),
            base,
            segments: Vec::new(),
        });
        Ok(base)
    }

    pub fn retire_before<'a>(
        &mut self,
        base_seq: u64,
        mut pins: impl Iterator<Item = &'a ArchivePoint>,
    ) -> Result<(), Refusal> {
        if pins.any(|point| archive_step::is_pinned(point.commit_seq, base_seq)) {
            return Err(Refusal::Pinned);
        }
        let at = self
            .0
            .iter()
            .position(|epoch| epoch.base.point.commit_seq == base_seq)
            .ok_or(Refusal::InvalidHistory)?;
        self.0.drain(..at);
        Ok(())
    }

    pub fn select(&self, target: RestoreTarget) -> Result<Selection<'_>, Refusal> {
        if target.past(self.tip()?.point) {
            return Err(Refusal::OutsideArchive);
        }
        let count = self.0.partition_point(|epoch| target.includes(epoch.base.point));
        let epoch = archive_step::last_of(count)
            .and_then(|i| self.0.get(i))
            .ok_or(Refusal::OutsideArchive)?;
        let n = epoch.segments.partition_point(|entry| target.includes(entry.point));
        let (complete, rest) = epoch.segments.split_at_checked(n).ok_or(Refusal::Corrupt)?;
        let prior = complete.last().copied().unwrap_or(epoch.base);
        let partial = rest.first().copied().filter(|next| target.opens(prior, next));
        Ok(Selection {
            previous: epoch.previous,
            base: epoch.base,
            complete,
            partial,
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn decoding_rejects_empty_unordered_and_unlinked_epochs() -> Result<(), Box<dyn std::error::Error>> {
        let mut index = ArchiveIndex::start(4, 20, [1; 32]);
        let entry = IndexEntry {
            first_timestamp_us: 4,
            object_digest: [2; 32],
            point: ArchivePoint {
                timestamp_us: 5,
                commit_seq: 22,
                cut_digest: [3; 32],
            },
        };
        index.append(entry)?;
        let base = index.checkpoint(entry, [4; 32])?;
        let bytes = serde_json::to_vec(&index)?;
        assert_eq!(serde_json::from_slice::<ArchiveIndex>(&bytes)?.tip()?, base);
        assert!(serde_json::from_str::<ArchiveIndex>("[]").is_err());
        let mut unlinked = index.clone();
        unlinked.0.last_mut().ok_or(Refusal::Corrupt)?.previous = None;
        assert!(serde_json::from_slice::<ArchiveIndex>(&serde_json::to_vec(&unlinked)?).is_err());
        index
            .0
            .first_mut()
            .ok_or(Refusal::Corrupt)?
            .segments
            .first_mut()
            .ok_or(Refusal::Corrupt)?
            .first_timestamp_us = 2;
        assert!(serde_json::from_slice::<ArchiveIndex>(&serde_json::to_vec(&index)?).is_err());
        Ok(())
    }
}

/// A selection always names explicit place grants. Empty sets never mean all.
#[derive(Clone, Debug, Eq, Ord, PartialEq, PartialOrd, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Relation {
    pub table: String,
    pub place: Vec<u8>,
}

/// Private resumption coordinate for an owner. Never transmit this to a
/// scoped replica. The digest binds the writer, native ancestry, schema and accumulated units.
#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct SourceTip {
    pub writer: Digest,
    pub database: [u8; 16],
    pub incarnation: Option<[u8; 16]>,
    pub ancestry: Digest,
    /// Units that contributed to this derivation, including removed images.
    /// Always private to the custody owner.
    pub dependencies: std::collections::BTreeSet<Digest>,
    pub relations: Vec<Relation>,
    pub position: u64,
    pub timestamp_us: u64,
    pub digest: Digest,
}

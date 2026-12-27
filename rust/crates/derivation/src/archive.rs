//! Passive point-in-time recovery for an ordered stream of sealed rows.
//! The caller authenticates and conditionally publishes the index. It supplies
//! ciphertext and the live erasure view, and alone decides who can open values.
//! Portable cuts never assert a hosted keeper quorum or installation identity.
use std::{collections::BTreeMap, io};

use bincode::Options;
use sha2::{Digest as _, Sha256};

use rtdb_history::archive::Selection;
pub use rtdb_history::archive::{
    ArchiveIndex, ArchivePoint, Commit, Digest, IndexEntry, Mutation, Refusal, RestoreTarget, Row, RowKey, SubjectId,
};

use logkeeper_durable::segment::Stamp;
use super::decisions;

#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod archive_step;

pub type SealedRow = Row<Vec<u8>, Vec<u8>>;
type State = BTreeMap<RowKey, SealedRow>;
type Segment = Vec<(ArchivePoint, Commit<SealedRow>)>;
type Base = (Option<Digest>, u64, u64, Vec<SealedRow>);
const BASE_TAG: &[u8] = b"rtdb/archive/base/v1\0";
const COMMIT_TAG: &[u8] = b"rtdb/archive/commit/v1\0";
pub const MAX_BYTES: usize = 256 * 1024 * 1024;

/// Content addressed media. Reads must be bounded and a successful put
/// must make the whole immutable object durably readable by its digest.
pub trait Objects {
    type Error: From<Refusal>;
    fn get(&self, id: Digest) -> Result<Vec<u8>, Self::Error>;
    fn put(&self, id: Digest, bytes: &[u8]) -> Result<(), Self::Error>;
}

pub(super) fn codec() -> impl Options {
    bincode::DefaultOptions::new()
        .with_fixint_encoding()
        .with_limit(MAX_BYTES as u64)
        .reject_trailing_bytes()
}

fn address(bytes: &[u8]) -> Result<Digest, Refusal> {
    if !archive_step::fits(bytes.len(), MAX_BYTES) {
        return Err(Refusal::TooLarge.into());
    }
    Ok(Sha256::digest(bytes).into())
}

fn read<O: Objects + ?Sized>(store: &O, id: Digest) -> Result<Vec<u8>, O::Error> {
    let bytes = store.get(id)?;
    if !archive_step::fits(bytes.len(), MAX_BYTES) {
        return Err(Refusal::TooLarge.into());
    }
    if Digest::from(Sha256::digest(&bytes)) != id {
        return Err(Refusal::Corrupt.into());
    }
    Ok(bytes)
}

fn base_bytes(previous: Option<Digest>, time: u64, seq: u64, state: State) -> Result<Vec<u8>, Refusal> {
    let mut bytes = BASE_TAG.to_vec();
    let base: Base = (previous, time, seq, state.into_values().collect());
    codec()
        .serialize_into(&mut bytes, &base)
        .map_err(|_| Refusal::TooLarge)?;
    Ok(bytes)
}

fn load_base<O: Objects + ?Sized>(store: &O, selection: &Selection<'_>) -> Result<State, O::Error> {
    let entry = selection.base;
    let bytes = read(store, entry.object_digest)?;
    let body = bytes.strip_prefix(BASE_TAG).ok_or(Refusal::Corrupt)?;
    let (previous, time, seq, rows): Base = codec().deserialize(body).map_err(|_| Refusal::Corrupt)?;
    if !archive_step::is_named_base(
        previous == selection.previous,
        time == entry.point.timestamp_us,
        seq == entry.point.commit_seq,
        previous.is_none(),
        entry.point.cut_digest == entry.object_digest,
    ) {
        return Err(Refusal::Corrupt.into());
    }
    ordered(rows).map_err(Into::into)
}

/// The rows of a base by their keys, which must rise.
fn ordered(rows: Vec<SealedRow>) -> Result<State, Refusal> {
    let mut state = State::new();
    for row in rows {
        if !archive_step::may_follow(state.last_key_value().map(|(key, _)| *key < row.key)) {
            return Err(Refusal::Corrupt);
        }
        state.insert(row.key, row);
    }
    Ok(state)
}

/// The key that an edit names, and the row that it leaves there.
fn parted(edit: Mutation<SealedRow>) -> (RowKey, Option<SealedRow>) {
    match edit {
        Mutation::Put(row) => (row.key, Some(row)),
        Mutation::Delete(key) => (key, None),
    }
}

/// Ship a complete base. A denied row arrives as a deletion and still
/// participates in duplicate-key detection.
pub fn create<O: Objects + ?Sized>(
    store: &O,
    timestamp_us: u64,
    commit_seq: u64,
    snapshot: Vec<Mutation<SealedRow>>,
) -> Result<ArchiveIndex, O::Error> {
    let (index, bytes) = plan_create(timestamp_us, commit_seq, snapshot)?;
    store.put(index.tip()?.object_digest, &bytes)?;
    Ok(index)
}

/// Prepare the entire first object in memory. Persist its identity and
/// custody obligation before sending the bytes to an external provider.
pub fn plan_create(
    timestamp_us: u64, commit_seq: u64, snapshot: Vec<Mutation<SealedRow>>,
) -> Result<(ArchiveIndex, Vec<u8>), Refusal> {
    let mut rows = BTreeMap::new();
    for edit in snapshot {
        let (key, value) = parted(edit);
        if rows.insert(key, value).is_some() {
            return Err(Refusal::InvalidHistory.into());
        }
    }
    let state = rows.into_iter().filter_map(|(key, row)| Some((key, row?))).collect();
    let bytes = base_bytes(None, timestamp_us, commit_seq, state)?;
    let cut_digest = address(&bytes)?;
    Ok((ArchiveIndex::start(timestamp_us, commit_seq, cut_digest), bytes))
}

fn advance(prior: ArchivePoint, commit: &Commit<SealedRow>, body: &[u8]) -> Result<ArchivePoint, Refusal> {
    let next = decisions::successor(
        Stamp {
            position: prior.commit_seq,
            digest: prior.cut_digest,
        },
        body,
    )
    .map_err(|_| Refusal::InvalidHistory)?;
    if !archive_step::succeeds(next.position, commit.commit_seq, prior.timestamp_us, commit.timestamp_us) {
        return Err(Refusal::InvalidHistory);
    }
    Ok(ArchivePoint {
        timestamp_us: commit.timestamp_us,
        commit_seq: next.position,
        cut_digest: next.digest,
    })
}

/// One logical decision per body. The object chain includes physical
/// segmentation while the absolute decision chain remains independent of it.
pub fn append<O: Objects + ?Sized>(
    store: &O,
    index: &mut ArchiveIndex,
    commits: Vec<Commit<SealedRow>>,
) -> Result<IndexEntry, O::Error> {
    let mut proposed = index.clone();
    let (entry, bytes) = plan_append(&mut proposed, commits)?;
    store.put(entry.object_digest, &bytes)?;
    *index = proposed;
    Ok(entry)
}

/// Advance a candidate index and encode an immutable segment without I/O.
/// Keep the candidate private until its object and manifest are selected.
pub fn plan_append(
    index: &mut ArchiveIndex, commits: Vec<Commit<SealedRow>>,
) -> Result<(IndexEntry, Vec<u8>), Refusal> {
    let prior = index.tip()?;
    let first_timestamp_us = commits.first().ok_or(Refusal::InvalidHistory)?.timestamp_us;
    let mut point = prior.point;
    let mut bodies = Vec::with_capacity(commits.len());
    let mut remaining = MAX_BYTES;
    for commit in commits {
        let mut body = COMMIT_TAG.to_vec();
        codec()
            .serialize_into(&mut body, &commit)
            .map_err(|_| Refusal::TooLarge)?;
        remaining = archive_step::room_after(remaining, body.len(), logkeeper_durable::segment::PREFIX)
            .ok_or(Refusal::TooLarge)?;
        point = advance(point, &commit, &body)?;
        bodies.push(body);
    }
    let bytes = decisions::segment(prior.object_digest, bodies).map_err(|_| Refusal::InvalidHistory)?;
    let entry = IndexEntry {
        point,
        first_timestamp_us,
        object_digest: address(&bytes)?,
    };
    index.append(entry)?;
    Ok((entry, bytes))
}

fn load_segment<O: Objects + ?Sized>(store: &O, prior: IndexEntry, entry: IndexEntry) -> Result<Segment, O::Error> {
    let bytes = read(store, entry.object_digest)?;
    let mut point = prior.point;
    let mut segment = Segment::new();
    decisions::read::<io::Error>(bytes.as_slice(), bytes.len() as u64, prior.object_digest, |_, body| {
        let encoded = body.strip_prefix(COMMIT_TAG).ok_or(io::ErrorKind::InvalidData)?;
        let commit = codec().deserialize(encoded).map_err(io::Error::other)?;
        point = advance(point, &commit, body).map_err(io::Error::other)?;
        segment.push((point, commit));
        Ok(())
    })
    .map_err(|_| Refusal::Corrupt)?;
    if !archive_step::is_named_segment(
        segment.first().map(|(p, _)| p.timestamp_us),
        entry.first_timestamp_us,
        point == entry.point,
    ) {
        return Err(Refusal::Corrupt.into());
    }
    Ok(segment)
}

pub struct Plan<'a> {
    selection: Selection<'a>,
    tail: Segment,
    point: ArchivePoint,
    last_object: Digest,
}

/// Resolve a clone or historical target with at most one segment read.
/// A partial cut still authenticates the entire segment including its suffix.
pub fn resolve<'a, O: Objects + ?Sized>(
    store: &O,
    index: &'a ArchiveIndex,
    target: RestoreTarget,
    pin: Option<ArchivePoint>,
) -> Result<Plan<'a>, O::Error> {
    let selection = index.select(target)?;
    let prior = selection.complete.last().copied().unwrap_or(selection.base);
    let mut tail = Vec::new();
    let (point, last_object) = if let Some(next) = selection.partial {
        tail = load_segment(store, prior, next)?;
        tail.truncate(tail.partition_point(|(point, _)| target.includes(*point)));
        (tail.last().ok_or(Refusal::Corrupt)?.0, next.object_digest)
    } else {
        (prior.point, prior.object_digest)
    };
    if !archive_step::keeps_pin(pin.map(|expected| expected == point)) {
        return Err(Refusal::Corrupt.into());
    }
    Ok(Plan {
        selection,
        tail,
        point,
        last_object,
    })
}

fn apply(state: &mut State, segment: Segment) {
    for (_, commit) in segment {
        for edit in commit.changes {
            match parted(edit) {
                (key, Some(row)) => {
                    state.insert(key, row);
                }
                (key, None) => {
                    state.remove(&key);
                }
            }
        }
    }
}

impl Plan<'_> {
    pub fn point(&self) -> ArchivePoint {
        self.point
    }
    pub fn base(&self) -> IndexEntry {
        self.selection.base
    }
    pub fn last_object(&self) -> Digest {
        self.last_object
    }

    pub fn replay<O: Objects + ?Sized>(self, store: &O) -> Result<Recovered, O::Error> {
        let mut state = load_base(store, &self.selection)?;
        let mut prior = self.selection.base;
        for &entry in self.selection.complete {
            apply(&mut state, load_segment(store, prior, entry)?);
            prior = entry;
        }
        apply(&mut state, self.tail);
        Ok(Recovered {
            state,
            point: self.point,
            last_object: self.last_object,
        })
    }
}

/// No row can leave replay before the caller supplies the current denial set.
pub struct Recovered {
    state: State,
    point: ArchivePoint,
    last_object: Digest,
}

impl Recovered {
    pub fn live_rows(self, mut erased: impl FnMut(SubjectId) -> bool) -> impl Iterator<Item = SealedRow> {
        self.state.into_values().filter(move |row| archive_step::is_live(erased(row.subject_id)))
    }

    /// Complete erasure filtering before any storage I/O. The caller can
    /// release its custody lock once it has this sealed candidate.
    pub fn redact(mut self, mut erased: impl FnMut(SubjectId) -> bool) -> Redacted {
        self.state.retain(|_, row| archive_step::is_live(erased(row.subject_id)));
        Redacted(self)
    }
}

pub struct Redacted(Recovered);

impl Redacted {
    /// A checkpoint must come from this exact physical tip, never an
    /// interior or substituted cut.
    pub fn checkpoint<O: Objects + ?Sized>(self, store: &O, index: &mut ArchiveIndex) -> Result<IndexEntry, O::Error> {
        let mut proposed = index.clone();
        let (entry, bytes) = self.plan_checkpoint(&mut proposed)?;
        store.put(entry.object_digest, &bytes)?;
        *index = proposed;
        Ok(entry)
    }

    /// Build a checkpoint on an unpublished candidate index, with no I/O.
    pub fn plan_checkpoint(self, index: &mut ArchiveIndex) -> Result<(IndexEntry, Vec<u8>), Refusal> {
        let prior = index.checkpoint_tip()?;
        let Self(recovered) = self;
        if !archive_step::is_tip(recovered.point == prior.point, recovered.last_object == prior.object_digest) {
            return Err(Refusal::InvalidHistory.into());
        }
        let bytes = base_bytes(
            Some(prior.object_digest),
            prior.point.timestamp_us,
            prior.point.commit_seq,
            recovered.state,
        )?;
        let digest = address(&bytes)?;
        Ok((index.checkpoint(prior, digest)?, bytes))
    }
}

#[cfg(test)]
mod tests {
    use std::cell::RefCell;

    use super::*;
    use RestoreTarget::{CommitSeq, TimestampUs};

    #[derive(Default)]
    struct Blocks(RefCell<BTreeMap<Digest, Vec<u8>>>);

    impl Objects for Blocks {
        type Error = Refusal;
        fn get(&self, id: Digest) -> Result<Vec<u8>, Refusal> {
            self.0.borrow().get(&id).cloned().ok_or(Refusal::Corrupt)
        }
        fn put(&self, id: Digest, bytes: &[u8]) -> Result<(), Refusal> {
            self.0.borrow_mut().insert(id, bytes.to_vec());
            Ok(())
        }
    }

    fn put(subject: u8) -> Mutation<SealedRow> {
        Mutation::Put(Row {
            key: [1; 32],
            subject_id: [subject; 32],
            label: vec![],
            value: vec![subject],
        })
    }

    fn commit(seq: u64, time: u64, edit: Mutation<SealedRow>) -> Commit<SealedRow> {
        Commit {
            timestamp_us: time,
            commit_seq: seq,
            changes: vec![edit],
        }
    }

    #[test]
    fn candidate_digests_precede_any_external_write() -> Result<(), Refusal> {
        let store = Blocks::default();
        let (mut index, initial) = plan_create(3, 10, vec![put(1)])?;
        let initial_id = index.tip()?.object_digest;
        assert_eq!(address(&initial)?, initial_id);
        let (next, segment) = plan_append(&mut index, vec![commit(11, 5, put(2))])?;
        assert_eq!(address(&segment)?, next.object_digest);
        assert!(store.0.borrow().is_empty());
        store.put(initial_id, &initial)?;
        store.put(next.object_digest, &segment)?;
        let state = resolve(&store, &index, CommitSeq(11), Some(next.point))?.replay(&store)?;
        let (base, bytes) = state.redact(|_| false).plan_checkpoint(&mut index)?;
        assert_eq!(address(&bytes)?, base.object_digest);
        assert_eq!(base.point, next.point);
        assert!(!store.0.borrow().contains_key(&base.object_digest));
        store.put(base.object_digest, &bytes)?;
        let reopened = resolve(&store, &index, CommitSeq(11), Some(next.point))?.replay(&store)?;
        assert_eq!(reopened.live_rows(|_| false).count(), 1);
        Ok(())
    }

    #[test]
    fn ties_span_segments_and_checkpoint_preserves_the_logical_cut() -> Result<(), Refusal> {
        let store = Blocks::default();
        let mut split = create(&store, 3, 10, vec![put(1)])?;
        let mut together = split.clone();
        append(&store, &mut split, vec![commit(11, 5, put(2))])?;
        append(&store, &mut split, vec![commit(12, 5, put(3)), commit(13, 6, put(4))])?;
        append(
            &store,
            &mut together,
            vec![commit(11, 5, put(2)), commit(12, 5, put(3)), commit(13, 6, put(4))],
        )?;
        let pin = resolve(&store, &split, TimestampUs(5), None)?.point();
        assert_eq!(pin.commit_seq, 12);
        let replayed = resolve(&store, &together, CommitSeq(12), Some(pin))?.replay(&store)?;
        assert_eq!(replayed.live_rows(|unit| unit == [3; 32]).count(), 0);
        let earlier = resolve(&store, &split, CommitSeq(12), None)?.replay(&store)?;
        assert_eq!(
            earlier.redact(|_| false).checkpoint(&store, &mut split),
            Err(Refusal::InvalidHistory)
        );
        let tip = split.tip()?;
        let state = resolve(&store, &split, CommitSeq(13), Some(tip.point))?.replay(&store)?;
        let base = state.redact(|unit| unit == [4; 32]).checkpoint(&store, &mut split)?;
        assert_eq!(base.point, tip.point);
        assert_eq!(split.retire_before(13, [&pin].into_iter()), Err(Refusal::Pinned));
        split.retire_before(13, std::iter::empty())?;
        assert!(matches!(
            resolve(&store, &split, CommitSeq(12), None),
            Err(Refusal::OutsideArchive)
        ));
        let reopened = resolve(&store, &split, CommitSeq(13), Some(tip.point))?.replay(&store)?;
        assert_eq!(reopened.live_rows(|_| false).count(), 0);
        Ok(())
    }

    #[test]
    fn partial_restore_checks_the_predecessor_and_the_entire_extent() -> Result<(), Refusal> {
        let store = Blocks::default();
        let mut index = create(&store, 1, 0, vec![put(1)])?;
        let mut other = create(&store, 1, 0, vec![put(2)])?;
        let entry = append(&store, &mut index, vec![commit(1, 2, put(2)), commit(2, 3, put(3))])?;
        other.append(entry)?;
        assert!(matches!(
            resolve(&store, &other, CommitSeq(1), None),
            Err(Refusal::Corrupt)
        ));
        let mut bytes = store.get(entry.object_digest)?;
        bytes.pop();
        let truncated = IndexEntry {
            object_digest: { let id = address(&bytes)?; store.put(id, &bytes)?; id },
            ..entry
        };
        let mut broken = create(&store, 1, 0, vec![put(1)])?;
        broken.append(truncated)?;
        assert!(matches!(
            resolve(&store, &broken, CommitSeq(1), None),
            Err(Refusal::Corrupt)
        ));
        Ok(())
    }
}

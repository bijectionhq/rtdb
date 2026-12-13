use std::{collections::{BTreeMap, BTreeSet}, num::NonZeroU64};

use bytes::Bytes;

use logkeeper_contract::{Lsn, ReadResult, Refusal};

use rtdb_value::{coord::Version, error::{Anomaly, Kind, Result, UnavailableKind}};

use crate::{WitnessedDeadline, deadline::{RowDeadlineAppend, RowDeadlineRoots}, restorable_floor::RestorableFloor};

/// The tag of an annex that carries no version ceiling: every annex RTDB wrote before R60, and every annex of a database
/// of one shard, which has no home to raise a ceiling (R60 §8: N = 1 is unchanged byte for byte).
const TAG: &[u8] = b"rtdb/head-annex/v4\0";
/// The tag of an annex that carries a version ceiling (R60 RV2): the ceiling, then the v4 body unchanged.
/// Decoded since the ceiling's first writer shipped; written only while a ceiling is set.
const TAG_V5: &[u8] = b"rtdb/head-annex/v5\0";
/// A nonempty namespace set, followed by the otherwise unchanged v4 or v5 annex.
const TAG_V6: &[u8] = b"rtdb/head-annex/v6\0";
/// A checked floor's physical archive boundary, followed by its annex.
const TAG_V7: &[u8] = b"rtdb/head-annex/v7\0";
/// A nonempty set of exact declaration keys, followed by the remaining annex.
const TAG_V8: &[u8] = b"rtdb/head-annex/v8\0";
/// A nonempty map of verified founder revisions and their canonical body digests.
const TAG_V9: &[u8] = b"rtdb/head-annex/v9\0";

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct FounderRevision {
    pub revision: NonZeroU64,
    pub body_digest: [u8; 32],
}

impl FounderRevision {
    /// Ordered ingress refuses rollback and equivocation even when the candidate signature verifies.
    pub fn advances(self, known: Self) -> Result<bool> {
        if self.revision < known.revision {
            return Err(founder_unavailable("The verified founder revision is below the admission floor"));
        }
        if self.revision == known.revision {
            return if self.body_digest == known.body_digest { Ok(false) } else {
                Err(founder_unavailable("Two founder bodies claim the same revision"))
            };
        }
        Ok(true)
    }
}

fn founder_unavailable(message: &'static str) -> Anomaly {
    Anomaly::from_code(Kind::Unavailable(UnavailableKind::Unavailable).code(), message)
}

#[derive(Clone, Debug, Eq, Ord, PartialEq, PartialOrd)]
pub struct EscrowBound {
    key: Box<[u8]>,
    generation: NonZeroU64,
}

impl EscrowBound {
    pub fn new(key: Box<[u8]>, generation: NonZeroU64) -> Option<Self> {
        (!key.is_empty() && u16::try_from(key.len()).is_ok()).then_some(Self { key, generation })
    }

    pub fn key(&self) -> &[u8] { &self.key }

    pub fn generation(&self) -> NonZeroU64 { self.generation }
}

/// Owner-sectioned head annex carried by Logkeeper heads (Pass C §3.1, §4; Amendment 7 keeps
/// row-deadline roots alongside `RestorableFloor` and the opaque control-plane `Standing` section).
///
/// `rtdb-log` frames and transports `control` without interpreting control-plane state.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct HeadAnnex {
    pub floor: RestorableFloor,
    pub(crate) floor_lsn: Option<Lsn>,
    /// Collection settled every historical copy strictly below this database position.
    pub collected_before: u64,
    /// A clean pass has released the copies below this bound. Previously issued leases can still be active.
    pub collection_candidate: Option<(u64, WitnessedDeadline)>,
    pub row_deadlines: RowDeadlineRoots,
    pub row_deadline_append: Option<RowDeadlineAppend>,
    /// The final slot root of a terminal or split head, available only as retained fork evidence.
    pub retained_deadline_slots: Option<[u8; 32]>,
    /// Opaque control-plane section owned by `rtdb-cell` (encodes `Standing`).
    pub control: Bytes,
    /// R60 RV2: no version of the database's line above it was ever granted. Home raises it by compare-and-set, in strides
    /// of [`crate::version_ceiling::VERSION_CEILING_STRIDE`], before any version lease passes it, and a home-loss successor
    /// reads it from the ended head to place its first version above every version the lost home could have granted.
    /// `None` on every database home never leased for, a database of one shard included: its annex uses the v4 body.
    /// A ledger stamp namespace set may prefix that body with v6.
    pub version_ceiling: Option<Version>,
    /// Namespaces for which this database is a ledger with a started stamp append.
    pub lineage_stamps: BTreeSet<[u8; 32]>,
    /// Bounds ever encumbered by external escrow or its linked row effects.
    pub external_escrow_bounds: BTreeSet<EscrowBound>,
    /// The highest verified revision of each founder authority used by this database.
    pub founder_revisions: BTreeMap<[u8; 16], FounderRevision>,
}

impl HeadAnnex {
    /// A loss or rewind may discard charges that the live annex says can exist.
    pub fn require_escrow_rewind(bytes: &[u8]) -> ReadResult<()> {
        let annex = Self::decode(bytes).ok_or(Refusal::Corrupted)?;
        if annex.external_escrow_bounds.is_empty() {
            return Ok(());
        }
        Err(Refusal::JudgeRefused {
            code: crate::errors::ESCROW_OBLIGATIONS_UNKNOWN.name.into(),
            detail: "Declared loss and in-place restore require reconciliation of marked escrow obligations".into(),
        })
    }

    /// Installs a verified founder revision, returning whether the stored floor advances.
    pub(crate) fn advance_founder_revision(&mut self, founder: [u8; 16], candidate: FounderRevision) -> Result<bool> {
        if founder == [0; 16] {
            return Err(founder_unavailable("The verified founder has no database identity"));
        }
        if let Some(&known) = self.founder_revisions.get(&founder) && !candidate.advances(known)? {
            return Ok(false);
        }
        if self.founder_revisions.len() >= usize::from(u16::MAX) && !self.founder_revisions.contains_key(&founder) {
            return Err(founder_unavailable("The founder revision annex is full"));
        }
        self.founder_revisions.insert(founder, candidate);
        Ok(true)
    }

    pub fn decode(bytes: &[u8]) -> Option<Self> {
        if bytes.is_empty() {
            return Some(Self::default());
        }
        let mut founder_revisions = BTreeMap::new();
        let bytes = if let Some(remaining) = bytes.strip_prefix(TAG_V9) {
            let (count, mut remaining) = remaining.split_first_chunk::<2>()?;
            let count = u16::from_be_bytes(*count);
            if count == 0 { return None; }
            for _ in 0..count {
                let (founder, rest) = remaining.split_first_chunk::<16>()?;
                let (revision, rest) = rest.split_first_chunk::<8>()?;
                let (body_digest, rest) = rest.split_first_chunk::<32>()?;
                let revision = NonZeroU64::new(u64::from_be_bytes(*revision))?;
                if *founder == [0; 16] || founder_revisions.last_key_value().is_some_and(|(last, _)| last >= founder) {
                    return None;
                }
                founder_revisions.insert(*founder, FounderRevision { revision, body_digest: *body_digest });
                remaining = rest;
            }
            remaining
        } else {
            bytes
        };
        let mut external_escrow_bounds = BTreeSet::new();
        let bytes = if let Some(remaining) = bytes.strip_prefix(TAG_V8) {
            let (count, mut remaining) = remaining.split_first_chunk::<2>()?;
            let count = u16::from_be_bytes(*count);
            if count == 0 { return None; }
            for _ in 0..count {
                let (generation, rest) = remaining.split_first_chunk::<8>()?;
                let generation = NonZeroU64::new(u64::from_be_bytes(*generation))?;
                let (len, rest) = rest.split_first_chunk::<2>()?;
                let (key, rest) = rest.split_at_checked(usize::from(u16::from_be_bytes(*len)))?;
                let bound = EscrowBound::new(key.into(), generation)?;
                if external_escrow_bounds.last().is_some_and(|last| last >= &bound) { return None; }
                external_escrow_bounds.insert(bound);
                remaining = rest;
            }
            remaining
        } else {
            bytes
        };
        let (floor_lsn, bytes) = if let Some(remaining) = bytes.strip_prefix(TAG_V7) {
            let (at, remaining) = remaining.split_first_chunk::<8>()?;
            (Some(Lsn(u64::from_be_bytes(*at))), remaining)
        } else {
            (None, bytes)
        };
        let mut lineage_stamps = BTreeSet::new();
        let bytes = if let Some(remaining) = bytes.strip_prefix(TAG_V6) {
            let (count, remaining) = remaining.split_first_chunk::<2>()?;
            let count = usize::from(u16::from_be_bytes(*count));
            if count == 0 { return None; }
            let (namespaces, remaining) = remaining.split_at_checked(count * 32)?;
            for entry in namespaces.chunks_exact(32) {
                let namespace: [u8; 32] = entry.try_into().ok()?;
                if lineage_stamps.last().is_some_and(|last| *last >= namespace) {
                    return None;
                }
                lineage_stamps.insert(namespace);
            }
            remaining
        } else {
            bytes
        };
        let (version_ceiling, body) = match bytes.strip_prefix(TAG_V5) {
            Some(v5) => {
                let (ceiling, body) = v5.split_first_chunk::<8>()?;
                (Some(Version(u64::from_be_bytes(*ceiling))), body)
            }
            None => (None, bytes.strip_prefix(TAG)?),
        };
        let (position, mut remaining) = body.split_first_chunk::<8>()?;
        let position = u64::from_be_bytes(*position);
        let time_micros = read_optional(&mut remaining)?.map(i64::from_be_bytes);
        let row_deadlines = read_roots(&mut remaining)?;
        let (&order, rest) = remaining.split_first()?;
        remaining = rest;
        let row_deadline_append = match order {
            0 => None,
            1 => {
                let (at, rest) = remaining.split_first_chunk::<8>()?;
                let (commitment, rest) = rest.split_first_chunk::<32>()?;
                remaining = rest;
                let at = Lsn(u64::from_be_bytes(*at));
                let next = read_roots(&mut remaining)?;
                Some(RowDeadlineAppend::new(at, *commitment, next)?)
            }
            _ => return None,
        };
        let (control_len, rest) = remaining.split_first_chunk::<2>()?;
        let control_len = u16::from_be_bytes(*control_len) as usize;
        let (control, rest) = rest.split_at_checked(control_len)?;
        let (rest, retained_deadline_slots) = match rest.len() {
            32 | 40 | 56 => {
                let (tail, retained) = rest.split_at(rest.len() - 32);
                (tail, Some(retained.try_into().ok()?))
            }
            _ => (rest, None),
        };
        let (collected_before, collection_candidate) = match rest {
            [] => (0, None),
            bytes if bytes.len() == 8 => {
                let before = u64::from_be_bytes(bytes.try_into().ok()?);
                if before == 0 { return None; }
                (before, None)
            }
            bytes => {
                let (before, bytes) = bytes.split_first_chunk::<8>()?;
                let (candidate, until) = bytes.split_first_chunk::<8>()?;
                let before = u64::from_be_bytes(*before);
                let candidate = u64::from_be_bytes(*candidate);
                if candidate <= before || candidate > position { return None; }
                (before, Some((candidate, WitnessedDeadline::from_micros(i64::from_be_bytes(until.try_into().ok()?)))))
            }
        };
        if collected_before > position || (floor_lsn.is_some() && position == 0) {
            return None;
        }
        let value = Self {
            floor: RestorableFloor { position, time_micros },
            floor_lsn,
            collected_before,
            collection_candidate,
            row_deadlines,
            row_deadline_append,
            retained_deadline_slots,
            control: Bytes::copy_from_slice(control),
            version_ceiling,
            lineage_stamps,
            external_escrow_bounds,
            founder_revisions,
        };
        ((position != 0 || time_micros.is_none()) && value != Self::default()).then_some(value)
    }

    pub fn encode(&self) -> Bytes {
        if *self == Self::default() {
            return Bytes::new();
        }
        let control_len = u16::try_from(self.control.len()).expect("control annex section fits u16");
        let mut bytes = Vec::new();
        if !self.founder_revisions.is_empty() {
            let count = u16::try_from(self.founder_revisions.len()).expect("founder revision annex section fits u16");
            bytes.extend_from_slice(TAG_V9);
            bytes.extend_from_slice(&count.to_be_bytes());
            for (founder, floor) in &self.founder_revisions {
                bytes.extend_from_slice(founder);
                bytes.extend_from_slice(&floor.revision.get().to_be_bytes());
                bytes.extend_from_slice(&floor.body_digest);
            }
        }
        if !self.external_escrow_bounds.is_empty() {
            let count = u16::try_from(self.external_escrow_bounds.len()).expect("escrow bound annex section fits u16");
            bytes.extend_from_slice(TAG_V8);
            bytes.extend_from_slice(&count.to_be_bytes());
            for bound in &self.external_escrow_bounds {
                bytes.extend_from_slice(&bound.generation().get().to_be_bytes());
                bytes.extend_from_slice(&u16::try_from(bound.key().len()).expect("escrow bound key fits u16").to_be_bytes());
                bytes.extend_from_slice(bound.key());
            }
        }
        if let Some(at) = self.floor_lsn {
            bytes.extend_from_slice(TAG_V7);
            bytes.extend_from_slice(&at.0.to_be_bytes());
        }
        if !self.lineage_stamps.is_empty() {
            let count = u16::try_from(self.lineage_stamps.len()).expect("lineage stamp annex section fits u16");
            bytes.extend_from_slice(TAG_V6);
            bytes.extend_from_slice(&count.to_be_bytes());
            for namespace in &self.lineage_stamps {
                bytes.extend_from_slice(namespace);
            }
        }
        match self.version_ceiling {
            None => bytes.extend_from_slice(TAG),
            Some(ceiling) => {
                bytes.extend_from_slice(TAG_V5);
                bytes.extend_from_slice(&ceiling.0.to_be_bytes());
            }
        }
        bytes.extend_from_slice(&self.floor.position.to_be_bytes());
        put_optional(&mut bytes, self.floor.time_micros.map(i64::to_be_bytes));
        put_roots(&mut bytes, self.row_deadlines);
        bytes.push(u8::from(self.row_deadline_append.is_some()));
        if let Some(append) = self.row_deadline_append {
            bytes.extend_from_slice(&append.at().0.to_be_bytes());
            bytes.extend_from_slice(&append.commitment());
            put_roots(&mut bytes, append.next());
        }
        bytes.extend_from_slice(&control_len.to_be_bytes());
        bytes.extend_from_slice(&self.control);
        if self.collected_before != 0 || self.collection_candidate.is_some() {
            bytes.extend_from_slice(&self.collected_before.to_be_bytes());
        }
        if let Some((candidate, until)) = self.collection_candidate {
            bytes.extend_from_slice(&candidate.to_be_bytes());
            bytes.extend_from_slice(&until.as_micros().to_be_bytes());
        }
        if let Some(retained) = self.retained_deadline_slots {
            bytes.extend_from_slice(&retained);
        }
        bytes.into()
    }
}

fn read_roots(input: &mut &[u8]) -> Option<RowDeadlineRoots> {
    Some(RowDeadlineRoots { slots: read_optional(input)?, fired: read_optional(input)? })
}

fn put_roots(bytes: &mut Vec<u8>, roots: RowDeadlineRoots) {
    put_optional(bytes, roots.slots);
    put_optional(bytes, roots.fired);
}

fn read_optional<const N: usize>(input: &mut &[u8]) -> Option<Option<[u8; N]>> {
    let (&tag, remaining) = input.split_first()?;
    *input = remaining;
    match tag {
        0 => Some(None),
        1 => {
            let (value, remaining) = input.split_first_chunk::<N>()?;
            *input = remaining;
            Some(Some(*value))
        }
        _ => None,
    }
}

fn put_optional<const N: usize>(bytes: &mut Vec<u8>, value: Option<[u8; N]>) {
    bytes.push(u8::from(value.is_some()));
    if let Some(value) = value {
        bytes.extend_from_slice(&value);
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_raised_floor_round_trips_its_physical_archive_bound_separately() {
        let mut annex = full();
        let legacy = HeadAnnex::decode(&annex.encode()).unwrap();
        assert_eq!(legacy.floor.position, 9);
        assert_eq!(legacy.floor_lsn, None);

        annex.floor_lsn = Some(Lsn(5));
        let encoded = annex.encode();
        assert!(encoded.starts_with(TAG_V7));
        assert_eq!(HeadAnnex::decode(&encoded), Some(annex));
        let head = logkeeper_contract::Versioned {
            pool: logkeeper_testkit::test_pool("pool"),
            version: logkeeper_contract::HeadVersion(10),
            annex: encoded,
            value: logkeeper_contract::Head::Cold(logkeeper_contract::ColdImage::empty(Bytes::new())),
        };
        assert_eq!(RestorableFloor::recorded_lsn(&head), Ok(Some(Lsn(5))));
    }

    #[test]
    fn the_head_annex_v4_round_trips_control_section_and_refuses_older_versions() {
        let value = full();
        let retired = HeadAnnex {
            row_deadlines: RowDeadlineRoots { slots: None, fired: value.row_deadlines.fired },
            row_deadline_append: None,
            retained_deadline_slots: value.row_deadlines.slots,
            ..value.clone()
        };
        let terminal = retired.encode();
        assert!(terminal.len() <= logkeeper_contract::MAX_HEAD_ANNEX);
        assert_eq!(HeadAnnex::decode(&terminal), Some(retired));

        let encoded = value.encode();
        assert!(encoded.len() <= logkeeper_contract::MAX_HEAD_ANNEX);
        assert_eq!(HeadAnnex::decode(&encoded), Some(value));
        assert_eq!(HeadAnnex::decode(&encoded[..encoded.len() - 1]), None);
        let mut trailing = encoded.to_vec();
        trailing.push(0);
        assert_eq!(HeadAnnex::decode(&trailing), None);

        let mut floor_only = b"rtdb/restorable-floor/v1\0".to_vec();
        floor_only.extend_from_slice(&9u64.to_be_bytes());
        assert_eq!(HeadAnnex::decode(&floor_only), None);

        for legacy in [b"rtdb/head-annex/v3\0".as_slice(), b"rtdb/head-annex/v2\0".as_slice(), b"rtdb/head-annex/v1\0".as_slice()] {
            let old = [legacy, &encoded[TAG.len()..]].concat();
            assert_eq!(HeadAnnex::decode(&old), None);
        }
    }

    #[test]
    fn the_collection_bound_round_trips_and_cannot_exceed_the_restorable_floor() {
        let mut annex = HeadAnnex {
            floor: RestorableFloor { position: 9, time_micros: Some(19) },
            collected_before: 7,
            ..HeadAnnex::default()
        };
        assert_eq!(HeadAnnex::decode(&annex.encode()), Some(annex.clone()));
        annex.collected_before = 10;
        assert_eq!(HeadAnnex::decode(&annex.encode()), None);
        annex.collected_before = 0;
        assert_eq!(HeadAnnex::decode(&annex.encode()), Some(annex));
    }

    /// The v4 bytes of `full()`, written out by hand from the v4 layout as RTDB wrote it before R60: the bytes an annex with
    /// no ceiling must still encode to (R60 §8).
    fn v4_bytes() -> Vec<u8> {
        let mut bytes = b"rtdb/head-annex/v4\0".to_vec();
        bytes.extend_from_slice(&9u64.to_be_bytes());
        bytes.push(1);
        bytes.extend_from_slice(&(-1i64).to_be_bytes());
        for root in [[1u8; 32], [2; 32]] {
            bytes.push(1);
            bytes.extend_from_slice(&root);
        }
        bytes.push(1);
        bytes.extend_from_slice(&10u64.to_be_bytes());
        bytes.extend_from_slice(&[3; 32]);
        for root in [[4u8; 32], [5; 32]] {
            bytes.push(1);
            bytes.extend_from_slice(&root);
        }
        bytes.extend_from_slice(&16u16.to_be_bytes());
        bytes.extend_from_slice(b"standing-payload");
        bytes
    }

    fn full() -> HeadAnnex {
        HeadAnnex {
            floor: RestorableFloor { position: 9, time_micros: Some(-1) },
            floor_lsn: None,
            collected_before: 0,
            collection_candidate: None,
            row_deadlines: RowDeadlineRoots { slots: Some([1; 32]), fired: Some([2; 32]) },
            row_deadline_append: RowDeadlineAppend::new(
                Lsn(10),
                [3; 32],
                RowDeadlineRoots { slots: Some([4; 32]), fired: Some([5; 32]) },
            ),
            retained_deadline_slots: None,
            control: Bytes::from_static(b"standing-payload"),
            version_ceiling: None,
            lineage_stamps: BTreeSet::new(),
            external_escrow_bounds: BTreeSet::new(),
            founder_revisions: BTreeMap::new(),
        }
    }

    #[test]
    fn an_annex_without_a_version_ceiling_encodes_the_v4_bytes_unchanged() {
        assert_eq!(full().encode().as_ref(), v4_bytes().as_slice());
        assert_eq!(HeadAnnex::decode(&v4_bytes()), Some(full()));
        let floor_only = HeadAnnex { floor: RestorableFloor { position: 3, time_micros: None }, ..HeadAnnex::default() };
        let mut v4 = b"rtdb/head-annex/v4\0".to_vec();
        v4.extend_from_slice(&3u64.to_be_bytes());
        v4.extend_from_slice(&[0, 0, 0, 0, 0, 0]);
        assert_eq!(floor_only.encode().as_ref(), v4.as_slice());
        assert!(HeadAnnex::default().encode().is_empty(), "an empty annex stays empty");
    }

    #[test]
    fn the_head_annex_v5_round_trips_the_version_ceiling_over_the_v4_body() {
        let ceiling = Version(1 << 32);
        let value = HeadAnnex { version_ceiling: Some(ceiling), ..full() };
        let encoded = value.encode();
        assert!(encoded.len() <= logkeeper_contract::MAX_HEAD_ANNEX);
        let mut expected = b"rtdb/head-annex/v5\0".to_vec();
        expected.extend_from_slice(&ceiling.0.to_be_bytes());
        expected.extend_from_slice(&v4_bytes()[TAG.len()..]);
        assert_eq!(encoded.as_ref(), expected.as_slice(), "v5 is the ceiling, then the v4 body");
        assert_eq!(HeadAnnex::decode(&encoded), Some(value.clone()));
        assert_eq!(HeadAnnex::decode(&encoded[..TAG_V5.len() + 7]), None, "a truncated ceiling is refused");
        let mut trailing = encoded.to_vec();
        trailing.push(0);
        assert_eq!(HeadAnnex::decode(&trailing), None);

        let ceiling_only = HeadAnnex { version_ceiling: Some(ceiling), ..HeadAnnex::default() };
        assert_eq!(HeadAnnex::decode(&ceiling_only.encode()), Some(ceiling_only));
        let dropped = HeadAnnex { version_ceiling: None, ..value };
        assert_eq!(dropped.encode().as_ref(), v4_bytes().as_slice());
    }

    #[test]
    fn lineage_stamp_annex_is_sparse_and_canonical_over_earlier_annex_versions() {
        let namespaces = BTreeSet::from([[2; 32], [7; 32]]);
        let tag_and_count = b"rtdb/head-annex/v6\0\0\x02";
        let prefix = [tag_and_count.as_slice(), &[2; 32], &[7; 32]].concat();
        let default_body = [b"rtdb/head-annex/v4\0".as_slice(), &[0; 14]].concat();
        let v4 = v4_bytes();
        let mut v5 = b"rtdb/head-annex/v5\0\x01\x02\x03\x04\x05\x06\x07\x08".to_vec();
        v5.extend_from_slice(v4.strip_prefix(b"rtdb/head-annex/v4\0".as_slice()).unwrap());
        let ceiled = HeadAnnex { version_ceiling: Some(Version(0x0102_0304_0506_0708)), ..full() };
        for (original, body) in [(HeadAnnex::default(), default_body), (full(), v4), (ceiled, v5)] {
            let stamped = HeadAnnex { lineage_stamps: namespaces.clone(), ..original.clone() };
            let expected = [prefix.as_slice(), body.as_slice()].concat();
            assert_eq!(stamped.encode().as_ref(), expected.as_slice());
            assert_eq!(HeadAnnex::decode(&expected), Some(stamped));
            assert_eq!(HeadAnnex::decode(&expected[..prefix.len()]), None);
            let empty_prefix = [b"rtdb/head-annex/v6\0\0\0".as_slice(), body.as_slice()].concat();
            assert_eq!(HeadAnnex::decode(&empty_prefix), None);
            let first_namespace = tag_and_count.len();
            for first_namespace_byte in [7, 8] {
                let mut noncanonical = expected.clone();
                noncanonical[first_namespace..first_namespace + 32].fill(first_namespace_byte);
                assert_eq!(HeadAnnex::decode(&noncanonical), None);
            }
            assert!(!original.encode().starts_with(TAG_V6));
        }
    }

    #[test]
    fn the_escrow_annex_preserves_both_exact_declarations_over_other_sections() {
        let parent = EscrowBound::new(b"external".as_slice().into(), NonZeroU64::MIN).unwrap();
        let linked = EscrowBound::new(b"installation".as_slice().into(), NonZeroU64::new(9).unwrap()).unwrap();
        let before = HeadAnnex { lineage_stamps: [[7; 32]].into(), ..full() };
        let with_bounds = HeadAnnex {
            external_escrow_bounds: [parent, linked].into(),
            ..before.clone()
        };
        let prefix = b"rtdb/head-annex/v8\0\0\x02\0\0\0\0\0\0\0\x01\0\x08external\0\0\0\0\0\0\0\x09\0\x0cinstallation";
        let expected = [prefix.as_slice(), before.encode().as_ref()].concat();
        assert_eq!(with_bounds.encode().as_ref(), expected);
        assert_eq!(HeadAnnex::decode(&expected), Some(with_bounds));
        let mut malformed = expected;
        malformed[TAG_V8.len() + 2 + 7] = 0;
        assert_eq!(HeadAnnex::decode(&malformed), None);
    }

    #[test]
    fn the_founder_revision_annex_preserves_the_body_digest_and_rejects_noncanonical_entries() {
        let revisions = BTreeMap::from([
            ([2; 16], FounderRevision { revision: NonZeroU64::MIN, body_digest: [3; 32] }),
            ([5; 16], FounderRevision { revision: NonZeroU64::new(4).unwrap(), body_digest: [6; 32] }),
        ]);
        let original = full();
        assert!(!original.encode().starts_with(TAG_V9));
        let marked = HeadAnnex { founder_revisions: revisions, ..original.clone() };
        let encoded = marked.encode();
        let first = TAG_V9.len() + 2;
        let second = first + 56;
        assert!(encoded.starts_with(TAG_V9));
        assert_eq!(&encoded[second + 56..], original.encode().as_ref());
        assert_eq!(HeadAnnex::decode(&encoded), Some(marked));
        let mut malformed = encoded.to_vec();
        malformed[second..second + 16].fill(2);
        assert_eq!(HeadAnnex::decode(&malformed), None);
        let mut malformed = encoded.to_vec();
        malformed[first + 16..first + 24].fill(0);
        assert_eq!(HeadAnnex::decode(&malformed), None);
    }

    #[test]
    fn a_reopened_founder_floor_rejects_a_lower_revision_or_a_different_body_at_the_same_revision() {
        let mut annex = full();
        let founder = [8; 16];
        let candidate = FounderRevision { revision: NonZeroU64::new(4).unwrap(), body_digest: [9; 32] };
        assert!(annex.advance_founder_revision(founder, candidate).unwrap());
        let mut reopened = HeadAnnex::decode(&annex.encode()).unwrap();
        assert!(!reopened.advance_founder_revision(founder, candidate).unwrap());
        assert!(reopened.advance_founder_revision(founder, FounderRevision { body_digest: [10; 32], ..candidate }).is_err());
        assert!(reopened.advance_founder_revision(founder, FounderRevision { revision: NonZeroU64::MIN, ..candidate }).is_err());
        assert_eq!(reopened, annex);
    }
}

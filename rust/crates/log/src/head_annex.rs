use std::collections::BTreeSet;

use bytes::Bytes;

use logkeeper_contract::Lsn;

use rtdb_value::{coord::Version, end_order::EndOrder};

use crate::{WitnessedDeadline, deadline::{RowDeadlineAppend, RowDeadlineRoots}, restorable_floor::RestorableFloor};

#[allow(clippy::indexing_slicing, reason = "The namespace comparison proves every index is in bounds.")]
#[path = "head_annex_step.rs"]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod head_annex_step;
use head_annex_step as step;

mod bounded;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod collection;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
pub(crate) mod control;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod optional;
use optional::{put_optional, read_optional};
mod standing;
pub use bounded::ControlDigest;
pub use control::ControlKind;
pub use standing::{STANDING_TAG, quarantined, suspension_fence};
pub(crate) use bounded::NeutralDigest;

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
// Reserved annex prefixes: rtdb/head-annex/v8 and rtdb/head-annex/v9.

/// Owner-sectioned head annex carried by Logkeeper heads (Pass C §3.1, §4; Amendment 7 keeps
/// row-deadline roots alongside `RestorableFloor` and the opaque control-plane `Standing` section).
///
/// `rtdb-log` frames and transports `control`, and interprets only its quarantine mark ([`quarantined`]) and the fence of
/// its suspension ([`suspension_fence`]).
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
    pub(crate) control_digest: Option<ControlDigest>,
    pub(crate) neutral_digest: Option<NeutralDigest>,
    /// The order that made the End, in the write that ended the database. `None` on a head that lives, and where no drop order
    /// ended it. An ended head takes no other write, so no later order changes it.
    pub end_order: Option<EndOrder>,
    /// R60 RV2: no version of the database's line above it was ever granted. Home raises it by compare-and-set, in strides
    /// of [`crate::version_ceiling::VERSION_CEILING_STRIDE`], before any version lease passes it, and a home-loss successor
    /// reads it from the ended head to place its first version above every version the lost home could have granted.
    /// `None` on every database home never leased for, a database of one shard included: its annex uses the v4 body.
    /// A ledger stamp namespace set may prefix that body with v6.
    pub version_ceiling: Option<Version>,
    /// Namespaces for which this database is a ledger with a started stamp append.
    pub lineage_stamps: BTreeSet<[u8; 32]>,
}

impl HeadAnnex {
    pub fn decode(bytes: &[u8]) -> Option<Self> {
        if let Some(body) = bounded::body(bytes) {
            return bounded::decode(body);
        }
        if bytes.is_empty() {
            return Some(Self::default());
        }
        let (floor_lsn, bytes) = if let Some(remaining) = bytes.strip_prefix(TAG_V7) {
            let (at, remaining) = remaining.split_first_chunk::<8>()?;
            (Some(Lsn(u64::from_be_bytes(*at))), remaining)
        } else {
            (None, bytes)
        };
        let mut lineage_stamps = BTreeSet::new();
        let bytes = if let Some(remaining) = bytes.strip_prefix(TAG_V6) {
            let (count, remaining) = remaining.split_first_chunk::<2>()?;
            let length = step::namespace_bytes(u16::from_be_bytes(*count), remaining.len())?;
            let (namespaces, remaining) = remaining.split_at_checked(length)?;
            for entry in namespaces.chunks_exact(32) {
                let namespace: [u8; 32] = entry.try_into().ok()?;
                if lineage_stamps.last().is_some_and(|last| !step::namespace_before(last, &namespace)) {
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
        let row_deadline_append = match step::read_tag(order)? {
            false => None,
            true => {
                let (at, rest) = remaining.split_first_chunk::<8>()?;
                let (commitment, rest) = rest.split_first_chunk::<32>()?;
                remaining = rest;
                let at = Lsn(u64::from_be_bytes(*at));
                let next = read_roots(&mut remaining)?;
                Some(RowDeadlineAppend::new(at, *commitment, next)?)
            }
        };
        let (control_len, rest) = remaining.split_first_chunk::<2>()?;
        let control_len = u16::from_be_bytes(*control_len) as usize;
        let (control, rest) = rest.split_at_checked(control_len)?;
        let (rest, retained) = rest.split_at_checked(step::collection_prefix(rest.len())?)?;
        let retained_deadline_slots = match retained {
            [] => None,
            digest => Some(digest.try_into().ok()?),
        };
        let (collected_before, collection_candidate) = collection::inline(rest, position)?;
        if !control::complete(0, position, floor_lsn.is_some(), time_micros.is_some()) {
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
            control_digest: None,
            neutral_digest: None,
            end_order: None,
        };
        (value != Self::default()).then_some(value)
    }

    pub fn has_pending_row_deadline_append(&self) -> bool {
        step::pending_append(self.row_deadline_append.is_some(), self.neutral_digest.map(|neutral| neutral.pending_append))
    }

    pub(crate) fn append_neutral(&self, out: &mut Vec<u8>) {
        out.push(step::append_tag(self.row_deadline_append.is_some()));
        if let Some(append) = self.row_deadline_append {
            out.extend_from_slice(&append.at().0.to_be_bytes());
            out.extend_from_slice(&append.commitment());
            put_roots(out, append.next());
        }
        for namespace in &self.lineage_stamps {
            out.extend_from_slice(namespace);
        }
    }

    pub(crate) fn open_neutral(&mut self, body: &[u8]) -> Option<()> {
        let (&kind, mut body) = body.split_first()?;
        self.row_deadline_append = match step::read_tag(kind)? {
            false => None,
            true => {
                let (at, rest) = body.split_first_chunk::<8>()?;
                let (commitment, rest) = rest.split_first_chunk::<32>()?;
                body = rest;
                Some(RowDeadlineAppend::new(Lsn(u64::from_be_bytes(*at)), *commitment, read_roots(&mut body)?)?)
            }
        };
        while step::namespace_chunk(body.len())? {
            let (namespace, rest) = body.split_first_chunk::<32>()?;
            if self.lineage_stamps.last().is_some_and(|last| !step::namespace_before(last, namespace)) { return None; }
            self.lineage_stamps.insert(*namespace);
            body = rest;
        }
        step::neutral_present(self.row_deadline_append.is_some(), self.lineage_stamps.len()).then_some(())
    }

    /// The control record selected by this annex for the required kind.
    pub fn selected_control(&self, kind: ControlKind) -> Option<ControlDigest> {
        self.control_digest.filter(|control| step::selects(control.kind.wire(), kind.wire()))
    }

    /// The annex's bytes. `TooLarge` when the inline control section or the lineage stamps exceed the `u16` their
    /// lengths are written in, and `InvalidBasis` for an order on a head that no drop ended: an annex that cannot be read back
    /// is never written.
    pub fn encode(&self) -> Result<Bytes, logkeeper_contract::Refusal> {
        if let Some(control) = self.control_digest {
            if !control::valid_order(control.kind, self.end_order.is_some(), self.row_deadlines.slots.is_some()) {
                return Err(logkeeper_contract::Refusal::InvalidBasis);
            }
            return Ok(bounded::encode(self, control));
        }
        if self.end_order.is_some() {
            return Err(logkeeper_contract::Refusal::InvalidBasis);
        }
        if *self == Self::default() {
            return Ok(Bytes::new());
        }
        let too_large = || logkeeper_contract::Refusal::TooLarge { max: usize::from(u16::MAX) };
        let control_len = u16::try_from(self.control.len()).map_err(|_| too_large())?;
        let mut bytes = Vec::new();
        if let Some(at) = self.floor_lsn {
            bytes.extend_from_slice(TAG_V7);
            bytes.extend_from_slice(&at.0.to_be_bytes());
        }
        if !self.lineage_stamps.is_empty() {
            let count = u16::try_from(self.lineage_stamps.len()).map_err(|_| too_large())?;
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
        bytes.push(step::append_tag(self.row_deadline_append.is_some()));
        if let Some(append) = self.row_deadline_append {
            bytes.extend_from_slice(&append.at().0.to_be_bytes());
            bytes.extend_from_slice(&append.commitment());
            put_roots(&mut bytes, append.next());
        }
        bytes.extend_from_slice(&control_len.to_be_bytes());
        bytes.extend_from_slice(&self.control);
        collection::append(&mut bytes, self.collected_before, self.collection_candidate);
        if let Some(retained) = self.retained_deadline_slots {
            bytes.extend_from_slice(&retained);
        }
        Ok(bytes.into())
    }
}

fn read_roots(input: &mut &[u8]) -> Option<RowDeadlineRoots> {
    Some(RowDeadlineRoots { slots: read_optional(input)?, fired: read_optional(input)? })
}

fn put_roots(bytes: &mut Vec<u8>, roots: RowDeadlineRoots) {
    put_optional(bytes, roots.slots);
    put_optional(bytes, roots.fired);
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn inline_collection_lengths_separate_the_claim_from_the_retained_digest() {
        for (before, claim, width) in [(0, None, 0), (7, None, 8), (0, Some((8, WitnessedDeadline::from_micros(-5))), 24)] {
            for digest in [None, Some([17; 32])] {
                let annex = HeadAnnex {
                    collected_before: before,
                    collection_candidate: claim,
                    retained_deadline_slots: digest,
                    ..full()
                };
                let bytes = annex.encode().unwrap();
                assert_eq!(bytes.len(), v4_bytes().len() + width + if digest.is_some() { 32 } else { 0 });
                assert_eq!(HeadAnnex::decode(&bytes), Some(annex));
                assert_eq!(HeadAnnex::decode(&bytes[..bytes.len() - 1]), None);
            }
        }
        for width in 0..=64 {
            assert_eq!(step::collection_prefix(width).is_some(), matches!(width, 0 | 8 | 24 | 32 | 40 | 56));
        }
    }

    #[test]
    fn both_annexes_keep_signed_collection_deadlines_and_reject_invalid_claims() {
        for control_digest in [None, Some(ControlDigest { kind: ControlKind::Move, digest: [1; 32] })] {
            for micros in [i64::MIN, -1, 0, i64::MAX] {
                let deadline = WitnessedDeadline::from_micros(micros);
                let mut annex = HeadAnnex {
                    floor: RestorableFloor { position: 9, time_micros: None },
                    collection_candidate: Some((9, deadline)),
                    retained_deadline_slots: Some([2; 32]),
                    control_digest,
                    ..HeadAnnex::default()
                };
                assert_eq!(HeadAnnex::decode(&annex.encode().unwrap()), Some(annex.clone()));
                annex.collected_before = 9;
                assert_eq!(HeadAnnex::decode(&annex.encode().unwrap()), None);
                annex.collection_candidate = Some((10, deadline));
                assert_eq!(HeadAnnex::decode(&annex.encode().unwrap()), None);
            }
        }
    }

    #[test]
    fn an_annex_whose_sections_exceed_their_length_field_refuses_to_encode() {
        let control = HeadAnnex { control: Bytes::from(vec![0; usize::from(u16::MAX) + 1]), ..HeadAnnex::default() };
        assert_eq!(control.encode(), Err(logkeeper_contract::Refusal::TooLarge { max: usize::from(u16::MAX) }));
        let stamps = (0..=u32::from(u16::MAX)).map(|n| {
            let mut namespace = [0; 32];
            namespace[..4].copy_from_slice(&n.to_be_bytes());
            namespace
        }).collect();
        let stamped = HeadAnnex { lineage_stamps: stamps, ..HeadAnnex::default() };
        assert_eq!(stamped.encode(), Err(logkeeper_contract::Refusal::TooLarge { max: usize::from(u16::MAX) }));
    }

    #[test]
    fn a_raised_floor_round_trips_its_physical_archive_bound_separately() {
        let mut annex = full();
        let legacy = HeadAnnex::decode(&annex.encode().unwrap()).unwrap();
        assert_eq!(legacy.floor.position, 9);
        assert_eq!(legacy.floor_lsn, None);

        annex.floor_lsn = Some(Lsn(5));
        let encoded = annex.encode().unwrap();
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
        let terminal = retired.encode().unwrap();
        assert!(terminal.len() <= logkeeper_contract::MAX_HEAD_ANNEX);
        assert_eq!(HeadAnnex::decode(&terminal), Some(retired));

        let encoded = value.encode().unwrap();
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
        assert_eq!(HeadAnnex::decode(&annex.encode().unwrap()), Some(annex.clone()));
        annex.collected_before = 10;
        assert_eq!(HeadAnnex::decode(&annex.encode().unwrap()), None);
        annex.collected_before = 0;
        assert_eq!(HeadAnnex::decode(&annex.encode().unwrap()), Some(annex));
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
            ..HeadAnnex::default()
        }
    }

    #[test]
    fn an_annex_without_a_version_ceiling_encodes_the_v4_bytes_unchanged() {
        assert_eq!(full().encode().unwrap().as_ref(), v4_bytes().as_slice());
        assert_eq!(HeadAnnex::decode(&v4_bytes()), Some(full()));
        let floor_only = HeadAnnex { floor: RestorableFloor { position: 3, time_micros: None }, ..HeadAnnex::default() };
        let mut v4 = b"rtdb/head-annex/v4\0".to_vec();
        v4.extend_from_slice(&3u64.to_be_bytes());
        v4.extend_from_slice(&[0, 0, 0, 0, 0, 0]);
        assert_eq!(floor_only.encode().unwrap().as_ref(), v4.as_slice());
        assert!(HeadAnnex::default().encode().unwrap().is_empty(), "an empty annex stays empty");
    }

    #[test]
    fn the_head_annex_v5_round_trips_the_version_ceiling_over_the_v4_body() {
        let ceiling = Version(1 << 32);
        let value = HeadAnnex { version_ceiling: Some(ceiling), ..full() };
        let encoded = value.encode().unwrap();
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
        assert_eq!(HeadAnnex::decode(&ceiling_only.encode().unwrap()), Some(ceiling_only));
        let dropped = HeadAnnex { version_ceiling: None, ..value };
        assert_eq!(dropped.encode().unwrap().as_ref(), v4_bytes().as_slice());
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
            assert_eq!(stamped.encode().unwrap().as_ref(), expected.as_slice());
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
            assert!(!original.encode().unwrap().starts_with(TAG_V6));
        }
    }

    #[test]
    fn retired_v8_prefix_is_refused_over_a_valid_annex() {
        let surviving = full().encode().unwrap();
        let retired = b"rtdb/head-annex/v8\0\0\x01\0\0\0\0\0\0\0\x01\0\x08external";
        assert!(HeadAnnex::decode(&[retired.as_slice(), surviving.as_ref()].concat()).is_none());
    }

    #[test]
    fn retired_v9_prefix_is_refused_over_a_valid_annex() {
        let surviving = full().encode().unwrap();
        let retired = [
            b"rtdb/head-annex/v9\0\0\x01".as_slice(),
            &[2; 16],
            &4u64.to_be_bytes(),
            &[3; 32],
            surviving.as_ref(),
        ].concat();
        assert_eq!(HeadAnnex::decode(&retired), None);
    }
}

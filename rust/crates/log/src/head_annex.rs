use std::collections::BTreeSet;

use bytes::Bytes;
use logkeeper_contract::{Digest32, Lsn, MAX_HEAD_ANNEX, Refusal};
use {rtdb_value::{coord::Version, field, format_tag}, rtdb_domain::end_order::EndOrder};
use sha2::{Digest, Sha256};
use uuid::Uuid;

use rtdb_history::row_deadline::RowDeadlineRoots;
use crate::{WitnessedDeadline, deadline::{RowDeadlineAppend}, restorable_floor::RestorableFloor, scoped_head::EvidenceDigest, succession::Succession};

#[allow(clippy::indexing_slicing, reason = "The namespace comparison proves every index is in bounds.")]
#[path = "head_annex_step.rs"]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod head_annex_step;
use head_annex_step as step;

#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod collection;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
pub(crate) mod control;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod optional;
use optional::{put_optional, read_optional};
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod head_annex_w39_step;
use head_annex_w39_step::{Stamp, stamp, told_length};
mod standing;
mod succession;
pub use control::ControlKind;
pub use standing::{STANDING_TAG, quarantined, suspension_fence};

/// The tag of the one annex layout. Any other tag is refused.
const TAG: &[u8] = format_tag::named(b"rtdb/head-annex/v11\0");
const CONTROL: &[u8] = format_tag::named(b"rtdb/annex-control/v1\0");
/// The most lineage namespaces that one head lists. Callers choose the names of lineages, so without a bound one of them could
/// fill the annex, and then no park, suspension, move, quarantine or End could be written. At this bound the largest control
/// or the largest succession still fits beside every other section at its largest.
pub const MAX_LINEAGE_STAMPS: usize = 16;
/// The bytes that every annex has left for the body of its control, whatever its other sections hold. The crate that owns a
/// body tests its largest value against this.
pub const CONTROL_ROOM: usize = 3_200;
/// The kind of an annex without a control.
const NO_CONTROL: u8 = 0;

/// The control section of a head: what the cell decided over it.
///
/// The bytes belong to whichever crate owns their type. Standing and Resume are `cell-records`' `Standing`, and Move is
/// `cell`'s `MoveFence` behind its id ([`Control::moving`]).
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum Control {
    Standing(Bytes),
    Move(Bytes),
    Resume(Bytes),
    /// The record that the End selected, by its digest ([`crate::DatabaseLog::terminal_evidence`]). It never lies in the
    /// annex, because the evidence of a loss does not fit one.
    Terminal { digest: EvidenceDigest },
}

impl Control {
    /// The standing that `body` encodes. `None` for the default one, which an annex leaves out.
    pub fn standing(body: Bytes) -> Option<Self> { (!body.is_empty()).then_some(Self::Standing(body)) }

    /// The Move that has `id`.
    pub fn moving(id: Uuid, body: &[u8]) -> Self { Self::Move([id.as_bytes().as_slice(), body].concat().into()) }

    /// The id and the body of a Move.
    pub fn as_move(&self) -> Option<(Uuid, Bytes)> {
        let Self::Move(bytes) = self else { return None };
        let (id, _) = bytes.split_first_chunk::<16>()?;
        Some((Uuid::from_bytes(*id), bytes.slice(16..)))
    }

    pub fn kind(&self) -> ControlKind {
        match self {
            Self::Standing(_) => ControlKind::Standing,
            Self::Move(_) => ControlKind::Move,
            Self::Resume(_) => ControlKind::Resume,
            Self::Terminal { .. } => ControlKind::Terminal,
        }
    }

    /// What follows the kind in the annex.
    fn bytes(&self) -> &[u8] {
        match self {
            Self::Standing(body) | Self::Move(body) | Self::Resume(body) => body,
            Self::Terminal { digest } => digest.bytes(),
        }
    }

    /// Names this control in a register input.
    pub fn digest(&self) -> Digest32 {
        let mut digest = Sha256::new();
        digest.update(CONTROL);
        digest.update([self.kind().wire()]);
        digest.update(self.bytes());
        digest.finalize().into()
    }
}

/// Owner-sectioned head annex carried by Logkeeper heads (Pass C §3.1, §4; Amendment 7 keeps
/// row-deadline roots alongside `RestorableFloor` and the opaque control-plane `Standing` section).
///
/// Every section lies in the annex itself, so one write of a head changes them together. `rtdb-log` frames and transports
/// `control`, and interprets only its quarantine mark ([`quarantined`]) and the fence of its suspension
/// ([`suspension_fence`]).
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct HeadAnnex {
    pub floor: RestorableFloor,
    pub(crate) floor_lsn: Option<Lsn>,
    /// Collection settled every historical copy strictly below this database position.
    pub collected_before: u64,
    /// A clean pass has released the copies below this bound. Previously issued leases can still be active.
    pub collection_candidate: Option<(u64, WitnessedDeadline)>,
    pub row_deadlines: RowDeadlineRoots,
    pub row_deadline_append: Option<RowDeadlineAppend>,
    /// The final slot root of an ended head, available only as retained fork evidence.
    pub retained_deadline_slots: Option<[u8; 32]>,
    /// `None` is the default standing.
    pub control: Option<Control>,
    /// The order that made the End, in the write that ended the database. `None` on a head that lives, and where no drop order
    /// ended it. An ended head takes no other write, so no later order changes it.
    pub end_order: Option<EndOrder>,
    /// R60 RV2: no version of the database's line above it was ever granted. Home raises it by compare-and-set, in strides
    /// of [`crate::version_ceiling::VERSION_CEILING_STRIDE`], before any version lease passes it, and a home-loss successor
    /// reads it from the ended head to place its first version above every version the lost home could have granted.
    /// `None` on every database home never leased for, a database of one shard included.
    pub version_ceiling: Option<Version>,
    /// Namespaces for which this database is a ledger with a started stamp append, at most [`MAX_LINEAGE_STAMPS`].
    /// [`Self::stamp_lineage`] adds one.
    pub lineage_stamps: BTreeSet<[u8; 32]>,
    /// The last record of the log that masks earlier ones, as the write that parked or ended the head knew it. It can pass
    /// the mark of the root that the head stands on. While a segment is open, the fold of its records knows a later one.
    pub last_masking: Lsn,
    /// Which databases continue this one. Only the write that ends a head states it.
    pub succession: Option<Succession>,
}

impl Default for HeadAnnex {
    fn default() -> Self {
        Self {
            floor: RestorableFloor::default(), floor_lsn: None, collected_before: 0, collection_candidate: None,
            row_deadlines: RowDeadlineRoots::default(), row_deadline_append: None, retained_deadline_slots: None,
            control: None, end_order: None, version_ceiling: None, lineage_stamps: BTreeSet::new(),
            last_masking: Lsn(0), succession: None,
        }
    }
}

impl HeadAnnex {
    /// The annex that [`Self::encode`] wrote as `bytes`, and `None` for any other bytes.
    pub fn decode(bytes: &[u8]) -> Option<Self> {
        if bytes.is_empty() { return Some(Self::default()); }
        if bytes.len() > MAX_HEAD_ANNEX { return None; }
        let input = &mut bytes.strip_prefix(TAG)?;
        let position = read_word(input)?;
        let floor_lsn = read_optional(input)?.map(u64::from_be_bytes).map(Lsn);
        let time_micros = read_optional(input)?.map(i64::from_be_bytes);
        let row_deadlines = read_roots(input)?;
        let row_deadline_append = read_append(input)?;
        let retained_deadline_slots = read_optional(input)?;
        let version_ceiling = read_optional(input)?.map(u64::from_be_bytes).map(Version);
        let last_masking = Lsn(read_word(input)?);
        let [flags] = field::array::<1>(input)?;
        let flags = u16::from(flags);
        if flags & !(collection::COLLECTED | collection::CANDIDATE) != 0 { return None; }
        let (collected_before, collection_candidate, rest) = collection::read(input, position, flags)?;
        *input = rest;
        let end_order = read_optional(input)?.map(EndOrder::named);
        let lineage_stamps = read_namespaces(input)?;
        let control = read_control(input)?;
        let succession = succession::read(input)?;
        if !control::complete(input.len(), position, floor_lsn.is_some(), time_micros.is_some()) { return None; }
        let value = Self {
            floor: RestorableFloor { position, time_micros }, floor_lsn, collected_before, collection_candidate, row_deadlines,
            row_deadline_append, retained_deadline_slots, control, end_order, version_ceiling, lineage_stamps, last_masking,
            succession,
        };
        (value.admissible() && value != Self::default()).then_some(value)
    }

    /// Adds `namespace` to the ledger's marks, and answers whether it was absent. A full set refuses one more for good, with
    /// [`crate::errors::LINEAGE_STAMPS_FULL`], and nothing else of the database is refused by it.
    pub fn stamp_lineage(&mut self, namespace: [u8; 32]) -> Result<bool, Refusal> {
        match stamp(self.lineage_stamps.contains(&namespace), self.lineage_stamps.len(), MAX_LINEAGE_STAMPS) {
            Stamp::Stands => Ok(false),
            Stamp::Full => Err(Refusal::JudgeRefused {
                code: crate::errors::LINEAGE_STAMPS_FULL.name.to_owned(),
                detail: format!("This database already keeps the fences of {MAX_LINEAGE_STAMPS} lineages"),
            }),
            Stamp::Added => Ok(self.lineage_stamps.insert(namespace)),
        }
    }

    pub fn has_pending_row_deadline_append(&self) -> bool { self.row_deadline_append.is_some() }

    /// The control of this annex, where it is of the required kind.
    pub fn selected_control(&self, kind: ControlKind) -> Option<&Control> {
        self.control.as_ref().filter(|control| step::selects(control.kind().wire(), kind.wire()))
    }

    /// The body of the control of the required kind. An annex without a control has the default standing, whose body is empty.
    /// A Terminal has no body here.
    pub fn control_body(&self, kind: ControlKind) -> Result<Bytes, Refusal> {
        match (&self.control, kind) {
            (None, ControlKind::Standing) => Ok(Bytes::new()),
            (Some(Control::Standing(body)), ControlKind::Standing) | (Some(Control::Move(body)), ControlKind::Move)
            | (Some(Control::Resume(body)), ControlKind::Resume) => Ok(body.clone()),
            _ => Err(Refusal::Corrupted),
        }
    }

    /// Whether the sections agree. Only the end of a drop shows an order, and only an end names successors.
    fn admissible(&self) -> bool {
        let ending = self.selected_control(ControlKind::Terminal).is_some();
        let ordered = match &self.control {
            None => self.end_order.is_none(),
            Some(control) => control::valid_order(control.kind(), self.end_order.is_some(), self.row_deadlines.slots.is_some()),
        };
        let default_standing = matches!(&self.control, Some(Control::Standing(body)) if body.is_empty());
        ordered && !default_standing && self.succession.as_ref().is_none_or(|next| ending && succession::admissible(next))
    }

    /// The annex's bytes. [`Refusal::TooLarge`] where they pass [`MAX_HEAD_ANNEX`], and [`Refusal::InvalidBasis`] where the
    /// sections disagree: an annex that cannot be read back is never written.
    pub fn encode(&self) -> Result<Bytes, Refusal> {
        if !self.admissible() { return Err(Refusal::InvalidBasis); }
        if *self == Self::default() { return Ok(Bytes::new()); }
        let too_large = || Refusal::TooLarge { max: MAX_HEAD_ANNEX };
        if self.lineage_stamps.len() > MAX_LINEAGE_STAMPS { return Err(too_large()); }
        let mut out = TAG.to_vec();
        out.extend_from_slice(&self.floor.position.to_be_bytes());
        put_optional(&mut out, self.floor_lsn.map(|at| at.0.to_be_bytes()));
        put_optional(&mut out, self.floor.time_micros.map(i64::to_be_bytes));
        put_roots(&mut out, self.row_deadlines);
        put_append(&mut out, self.row_deadline_append);
        put_optional(&mut out, self.retained_deadline_slots);
        put_optional(&mut out, self.version_ceiling.map(|ceiling| ceiling.0.to_be_bytes()));
        out.extend_from_slice(&self.last_masking.0.to_be_bytes());
        let mut collected = Vec::new();
        // The two flags are the bits 5 and 6.
        out.push(collection::append(&mut collected, self.collected_before, self.collection_candidate) as u8);
        out.extend_from_slice(&collected);
        put_optional(&mut out, self.end_order.map(|order| *order.bytes()));
        out.extend_from_slice(&u16::try_from(self.lineage_stamps.len()).map_err(|_| too_large())?.to_be_bytes());
        for namespace in &self.lineage_stamps { out.extend_from_slice(namespace); }
        match &self.control {
            None => out.push(NO_CONTROL),
            Some(control) => put_control(&mut out, control).ok_or_else(too_large)?,
        }
        succession::put(&mut out, self.succession.as_ref());
        if out.len() > MAX_HEAD_ANNEX { return Err(too_large()); }
        Ok(out.into())
    }
}

fn read_word(input: &mut &[u8]) -> Option<u64> { field::array(input).map(u64::from_be_bytes) }

fn read_roots(input: &mut &[u8]) -> Option<RowDeadlineRoots> {
    Some(RowDeadlineRoots { slots: read_optional(input)?, fired: read_optional(input)? })
}

fn put_roots(bytes: &mut Vec<u8>, roots: RowDeadlineRoots) {
    put_optional(bytes, roots.slots);
    put_optional(bytes, roots.fired);
}

fn read_append(input: &mut &[u8]) -> Option<Option<RowDeadlineAppend>> {
    let [tag] = field::array::<1>(input)?;
    if !step::read_tag(tag)? { return Some(None); }
    let at = Lsn(read_word(input)?);
    let commitment = field::array(input)?;
    Some(Some(RowDeadlineAppend::new(at, commitment, read_roots(input)?)?))
}

fn put_append(out: &mut Vec<u8>, append: Option<RowDeadlineAppend>) {
    out.push(step::append_tag(append.is_some()));
    let Some(append) = append else { return };
    out.extend_from_slice(&append.at().0.to_be_bytes());
    out.extend_from_slice(&append.commitment());
    put_roots(out, append.next());
}

fn read_namespaces(input: &mut &[u8]) -> Option<BTreeSet<[u8; 32]>> {
    let count = u16::from_be_bytes(field::array(input)?);
    if usize::from(count) > MAX_LINEAGE_STAMPS { return None; }
    let namespaces = field::take(input, step::namespace_bytes(count, input.len())?)?;
    let mut read = BTreeSet::new();
    for entry in namespaces.chunks_exact(32) {
        let namespace: [u8; 32] = entry.try_into().ok()?;
        if read.last().is_some_and(|last| !step::namespace_before(last, &namespace)) { return None; }
        read.insert(namespace);
    }
    Some(read)
}

/// `None` for a control that its two bytes of length cannot name.
fn put_control(out: &mut Vec<u8>, control: &Control) -> Option<()> {
    let length = told_length(control.bytes().len())?;
    out.push(control.kind().wire());
    out.extend_from_slice(&length.to_be_bytes());
    out.extend_from_slice(control.bytes());
    Some(())
}

fn read_control(input: &mut &[u8]) -> Option<Option<Control>> {
    let [kind] = field::array::<1>(input)?;
    if kind == NO_CONTROL { return Some(None); }
    let kind = control::decode(kind)?;
    let length = u16::from_be_bytes(field::array(input)?);
    let body = field::take(input, usize::from(length))?;
    Some(Some(match kind {
        ControlKind::Standing => Control::Standing(Bytes::copy_from_slice(body)),
        ControlKind::Move => Control::Move(Bytes::copy_from_slice(body)),
        ControlKind::Resume => Control::Resume(Bytes::copy_from_slice(body)),
        ControlKind::Terminal => Control::Terminal { digest: EvidenceDigest::stored(body.try_into().ok()?) },
    }))
}

#[cfg(test)]
mod tests {
    use rtdb_domain::placement::PoolId;

    use super::*;
    use crate::succession::{MAX_SPLIT_SUCCESSORS, SplitChild, Successor};

    fn full() -> HeadAnnex {
        HeadAnnex {
            floor: RestorableFloor { position: 9, time_micros: Some(-1) },
            floor_lsn: Some(Lsn(5)),
            collected_before: 7,
            collection_candidate: Some((8, WitnessedDeadline::from_micros(-5))),
            row_deadlines: RowDeadlineRoots { slots: Some([1; 32]), fired: Some([2; 32]) },
            row_deadline_append: RowDeadlineAppend::new(
                Lsn(10), [3; 32], RowDeadlineRoots { slots: Some([4; 32]), fired: Some([5; 32]) },
            ),
            retained_deadline_slots: Some([6; 32]),
            control: Control::standing(Bytes::from_static(b"standing-payload")),
            end_order: None,
            version_ceiling: Some(Version(1 << 32)),
            lineage_stamps: BTreeSet::from([[2; 32], [7; 32]]),
            last_masking: Lsn(4),
            succession: None,
        }
    }

    fn child(db: u128, name: &str) -> SplitChild {
        let pool = PoolId::new("a".repeat(63).try_into().unwrap(), name.to_owned().try_into().unwrap());
        SplitChild { successor: Successor { pool, db: Uuid::from_u128(db) }, filter: [9; 32] }
    }

    fn split(children: usize) -> Succession {
        Succession::Split { children: (1..=children as u128).map(|db| child(db, &"p".repeat(63))).collect() }
    }

    fn ended(succession: Succession) -> HeadAnnex {
        HeadAnnex {
            row_deadlines: RowDeadlineRoots { slots: None, fired: Some([2; 32]) }, row_deadline_append: None,
            control: Some(Control::Terminal { digest: EvidenceDigest::stored([8; 32]) }), end_order: Some(EndOrder::named([6; 32])), succession: Some(succession),
            ..full()
        }
    }

    #[test]
    fn every_section_round_trips_and_no_prefix_or_suffix_of_an_annex_is_one() {
        let lost = |successor| Succession::Lost { successor };
        for annex in [
            full(), ended(split(2)), ended(split(MAX_SPLIT_SUCCESSORS)), ended(lost(None)), ended(lost(Some(child(3, "orders").successor))),
            HeadAnnex { last_masking: Lsn(3), ..HeadAnnex::default() }, HeadAnnex { control: Some(Control::moving(Uuid::from_u128(4), b"fence")), ..full() },
        ] {
            let bytes = annex.encode().unwrap();
            assert_eq!(HeadAnnex::decode(&bytes), Some(annex));
            for end in 1..bytes.len() { assert_eq!(HeadAnnex::decode(&bytes[..end]), None, "{end}"); }
            assert_eq!(HeadAnnex::decode(&[&bytes[..], &[0]].concat()), None);
        }
        assert!(HeadAnnex::default().encode().unwrap().is_empty(), "an empty annex stays empty");
        assert_eq!(HeadAnnex::decode(&[]), Some(HeadAnnex::default()));
    }

    #[test]
    fn an_annex_of_another_tag_is_refused() {
        let body = full().encode().unwrap().slice(TAG.len()..);
        for tag in [b"rtdb/head-annex/v4\0".as_slice(), b"rtdb/head-annex/v7\0", b"rtdb/head-annex/v10", b"rtdb/head-annex/v12\0", b""] {
            assert_eq!(HeadAnnex::decode(&[tag, &body].concat()), None);
        }
    }

    #[test]
    fn an_annex_that_passes_the_limit_of_a_head_is_refused_and_not_shortened() {
        let too_large = Err(Refusal::TooLarge { max: MAX_HEAD_ANNEX });
        let room = MAX_HEAD_ANNEX - HeadAnnex { control: Control::standing(Bytes::from_static(b"s")), ..HeadAnnex::default() }.encode().unwrap().len() + 1;
        let with = |length: usize| HeadAnnex { control: Control::standing(vec![1; length].into()), ..HeadAnnex::default() };
        assert_eq!(with(room).encode().unwrap().len(), MAX_HEAD_ANNEX);
        assert_eq!(HeadAnnex::decode(&with(room).encode().unwrap()), Some(with(room)));
        for length in [room + 1, usize::from(u16::MAX) + 1] { assert_eq!(with(length).encode(), too_large); }
    }

    fn stamps(count: usize) -> BTreeSet<[u8; 32]> { (0..count).map(|n| [n as u8; 32]).collect() }

    #[test]
    fn a_full_set_of_stamps_refuses_one_more_and_keeps_the_ones_it_has() {
        let mut annex = HeadAnnex { lineage_stamps: stamps(MAX_LINEAGE_STAMPS - 1), ..HeadAnnex::default() };
        assert_eq!(annex.stamp_lineage([99; 32]), Ok(true));
        let full = annex.clone();
        assert_eq!(annex.stamp_lineage([99; 32]), Ok(false), "a stamp that stands is no new one");
        let refused = annex.stamp_lineage([98; 32]).unwrap_err();
        assert_eq!(crate::log_error(refused).code, crate::errors::LINEAGE_STAMPS_FULL);
        assert_eq!(annex, full);

        let bytes = annex.encode().unwrap();
        assert_eq!(HeadAnnex::decode(&bytes), Some(annex));
        let over = HeadAnnex { lineage_stamps: stamps(MAX_LINEAGE_STAMPS + 1), ..HeadAnnex::default() };
        assert_eq!(over.encode(), Err(Refusal::TooLarge { max: MAX_HEAD_ANNEX }));
        let at = bytes.windows(2).rposition(|count| count == (MAX_LINEAGE_STAMPS as u16).to_be_bytes()).unwrap();
        let last = at + 2 + 32 * MAX_LINEAGE_STAMPS;
        let more = [&bytes[..at], &(MAX_LINEAGE_STAMPS as u16 + 1).to_be_bytes(), &bytes[at + 2..last], &[255; 32], &bytes[last..]].concat();
        assert_eq!(HeadAnnex::decode(&more), None);
    }

    /// Every section but the control and the succession at its largest.
    fn largest() -> HeadAnnex { HeadAnnex { lineage_stamps: stamps(MAX_LINEAGE_STAMPS), ..full() } }

    #[test]
    fn the_largest_control_fits_beside_every_other_section_at_its_largest() {
        let body = Bytes::from(vec![255; CONTROL_ROOM]);
        for control in [Control::Standing(body.clone()), Control::Move(body.clone()), Control::Resume(body)] {
            let annex = HeadAnnex { control: Some(control), ..largest() };
            assert_eq!(HeadAnnex::decode(&annex.encode().unwrap()), Some(annex));
        }
    }

    #[test]
    fn the_largest_split_fits_beside_every_other_section_at_its_largest() {
        let end = HeadAnnex { lineage_stamps: stamps(MAX_LINEAGE_STAMPS), ..ended(split(MAX_SPLIT_SUCCESSORS)) };
        assert_eq!(HeadAnnex::decode(&end.encode().unwrap()), Some(end));
    }

    #[test]
    fn a_collection_claim_lies_between_the_collected_position_and_the_floor() {
        for micros in [i64::MIN, -1, 0, i64::MAX] {
            let deadline = WitnessedDeadline::from_micros(micros);
            let mut annex = HeadAnnex {
                floor: RestorableFloor { position: 9, time_micros: None }, collection_candidate: Some((9, deadline)), ..HeadAnnex::default()
            };
            assert_eq!(HeadAnnex::decode(&annex.encode().unwrap()), Some(annex.clone()));
            annex.collected_before = 9;
            assert_eq!(HeadAnnex::decode(&annex.encode().unwrap()), None);
            annex.collection_candidate = Some((10, deadline));
            assert_eq!(HeadAnnex::decode(&annex.encode().unwrap()), None);
        }
        let mut collected = HeadAnnex {
            floor: RestorableFloor { position: 9, time_micros: Some(19) }, collected_before: 7, ..HeadAnnex::default()
        };
        assert_eq!(HeadAnnex::decode(&collected.encode().unwrap()), Some(collected.clone()));
        collected.collected_before = 10;
        assert_eq!(HeadAnnex::decode(&collected.encode().unwrap()), None);
    }

    #[test]
    fn a_raised_floor_keeps_its_physical_archive_bound() {
        let head = logkeeper_contract::Versioned {
            owner: logkeeper_testkit::test_group("pool"),
            version: logkeeper_contract::HeadVersion(10),
            annex: full().encode().unwrap(),
            value: logkeeper_contract::Head::Sealed {
                cut: logkeeper_contract::SealedCut::empty([1; 32]), proof: logkeeper_contract::DurablePoint::Empty,
            },
        };
        assert_eq!(RestorableFloor::recorded_lsn(&head), Ok(Some(Lsn(5))));
    }

    #[test]
    fn namespaces_stand_in_one_order_only() {
        let annex = HeadAnnex { lineage_stamps: BTreeSet::from([[2; 32], [7; 32]]), ..HeadAnnex::default() };
        let bytes = annex.encode().unwrap();
        let first = bytes.windows(32).position(|word| word == [2; 32]).unwrap();
        for byte in [7, 8] {
            let mut other = bytes.to_vec();
            other[first..first + 32].fill(byte);
            assert_eq!(HeadAnnex::decode(&other), None);
        }
    }

    #[test]
    fn only_an_end_names_an_order_or_a_successor() {
        let end = ended(split(2));
        let slots = RowDeadlineRoots { slots: Some([1; 32]), fired: None };
        let named_twice = Succession::Split { children: vec![child(1, "p"), child(1, "q")] };
        for annex in [
            HeadAnnex { control: full().control, ..end.clone() },
            HeadAnnex { control: None, ..end.clone() },
            HeadAnnex { end_order: None, control: full().control, ..end.clone() },
            HeadAnnex { row_deadlines: slots, ..end.clone() },
            HeadAnnex { succession: Some(split(1)), ..end.clone() },
            HeadAnnex { succession: Some(split(MAX_SPLIT_SUCCESSORS + 1)), ..end.clone() },
            HeadAnnex { succession: Some(named_twice), ..end },
        ] {
            assert_eq!(annex.encode(), Err(Refusal::InvalidBasis));
        }
    }

    #[test]
    fn the_default_standing_has_one_encoding_and_a_control_answers_only_for_its_kind() {
        assert_eq!(Control::standing(Bytes::new()), None);
        let explicit = Control::Standing(Bytes::new());
        assert_eq!(HeadAnnex { control: Some(explicit), ..HeadAnnex::default() }.encode(), Err(Refusal::InvalidBasis));
        assert_eq!(HeadAnnex::default().control_body(ControlKind::Standing), Ok(Bytes::new()));
        assert_eq!(HeadAnnex::default().control_body(ControlKind::Resume), Err(Refusal::Corrupted));
        let moving = Control::moving(Uuid::from_u128(4), b"fence");
        let annex = HeadAnnex { control: Some(moving.clone()), ..HeadAnnex::default() };
        assert_eq!(annex.selected_control(ControlKind::Move).and_then(Control::as_move), Some((Uuid::from_u128(4), Bytes::from_static(b"fence"))));
        assert_eq!(annex.control_body(ControlKind::Standing), Err(Refusal::Corrupted));
        let resume = Control::Resume(annex.control_body(ControlKind::Move).unwrap());
        assert_eq!(resume.as_move(), None);
        assert_ne!(resume.digest(), moving.digest(), "the digest names the kind");
    }
}

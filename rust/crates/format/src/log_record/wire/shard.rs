//! The wire messages of the placed-only shard operations in the record envelope.

use prost::{Message, Oneof};
use rtdb_value::{coord::{Lsn, Version}, error::{Anomaly, Result}, object::{ObjectName, ObjectRef, ObjectSpace}, reservation::Requirement, schema::{Framed, SchemaId}, timestamp::Timestamp};

use super::{Kind, invalid};
use crate::log_record::shard::{
    AdoptedTail, CopyKind, FlushedGiver, HoldSpec, HolderSlots, LastGrant, LossBatchOwner as BatchOwner, LossDecision, LossRefutation, MarkGrant, MarkIssued, PlaceRange, ReservationEvent, ScopedErase, Share, ShareKind, ShardId, ShardRecord,
    XactOutcome,
};

const COMMIT: u32 = 1;
const REFUSE: u32 = 2;
const VOID: u32 = 3;

/// SHARD-v2 §4 X3: the coordinator's one record of a cross-shard transaction at version `v`: its outcome and every
/// participant's writes (an empty payload for a participant that writes nothing).
#[derive(Message)]
pub(super) struct Xact {
    #[prost(uint64, tag = "1")]
    v: u64,
    #[prost(bytes = "vec", tag = "2")]
    transaction: Vec<u8>,
    #[prost(uint32, tag = "3")]
    outcome: u32,
    #[prost(message, repeated, tag = "4")]
    writes: Vec<WireShare>,
    #[prost(uint32, tag = "5")]
    coordinator: u32,
    /// SHARD-v2 §5.1, R56, additive: the erase by unit a scoped `Xact` carries. Absent from every other `Xact`, whose bytes
    /// are unchanged; a reader that predates it reads a scoped `Xact` as unscoped, and no such reader runs a placed database,
    /// which is scoped from its first `Place`.
    #[prost(message, optional, tag = "6")]
    scoped: Option<WireScoped>,
}

/// The erase by unit a scoped `Xact` or a `ScopedGrant` carries: the units' digests, the frozen plan, and the family erase a
/// member's derived erase resolves (the issuer's id and the erase's position), absent for one the database issued.
#[derive(Message)]
struct WireScoped {
    #[prost(bytes = "vec", repeated, tag = "1")]
    units: Vec<Vec<u8>>,
    #[prost(bytes = "vec", tag = "2")]
    plan: Vec<u8>,
    #[prost(bytes = "vec", optional, tag = "3")]
    issuer: Option<Vec<u8>>,
    #[prost(uint64, optional, tag = "4")]
    position: Option<u64>,
    #[prost(uint64, repeated, tag = "5")]
    unit_cells: Vec<u64>,
}

/// SHARD-v2 §5.1 K5: home's write-ahead record of a scoped erase's grant at `v`, its participants and scope.
#[derive(Message)]
pub(super) struct ScopedGrant {
    #[prost(uint64, tag = "1")]
    v: u64,
    #[prost(uint32, tag = "2")]
    coordinator: u32,
    #[prost(uint32, repeated, tag = "3")]
    participants: Vec<u32>,
    #[prost(message, optional, tag = "4")]
    scope: Option<WireScoped>,
    #[prost(uint64, tag = "5")]
    marked: u64,
}


#[derive(Message)]
struct WireShare {
    #[prost(uint32, tag = "1")]
    shard: u32,
    #[prost(bytes = "vec", tag = "2")]
    payload: Vec<u8>,
    #[prost(message, repeated, tag = "3")]
    sections: Vec<WireSection>,
    #[prost(message, optional, tag = "4")]
    kind: Option<WireShareKind>,
    #[prost(message, optional, tag = "5")]
    hold: Option<WireHoldSpec>,
}

#[derive(Message)]
struct WireHoldSpec {
    #[prost(string, optional, tag = "1")]
    name: Option<String>,
    #[prost(uint64, optional, tag = "2")]
    cut: Option<u64>,
    #[prost(int64, optional, tag = "3")]
    time: Option<i64>,
    #[prost(bytes = "vec", optional, tag = "4")]
    selection: Option<Vec<u8>>,
}

impl From<&HoldSpec> for WireHoldSpec {
    fn from(hold: &HoldSpec) -> Self {
        Self {
            name: Some(hold.name.clone()),
            cut: Some(hold.cut.0),
            time: Some(hold.time.0),
            selection: Some(hold.selection.clone()),
        }
    }
}

impl TryFrom<WireHoldSpec> for HoldSpec {
    type Error = Anomaly;

    fn try_from(hold: WireHoldSpec) -> Result<Self> {
        Ok(Self {
            name: hold.name.ok_or_else(|| invalid("A placed history hold requires its name"))?,
            cut: Version(hold.cut.ok_or_else(|| invalid("A placed history hold requires its cut"))?),
            time: Timestamp(hold.time.ok_or_else(|| invalid("A placed history hold requires its time"))?),
            selection: hold.selection.ok_or_else(|| invalid("A placed history hold requires its selection"))?,
        })
    }
}

#[derive(Message)]
struct WireShareKind {
    #[prost(oneof = "WireShareRole", tags = "1, 2, 3")]
    role: Option<WireShareRole>,
}

#[derive(Oneof)]
enum WireShareRole {
    #[prost(message, tag = "1")]
    Coordinator(Empty),
    #[prost(message, tag = "2")]
    Holder(WireHolderSlots),
    #[prost(message, tag = "3")]
    Guard(Empty),
}

#[derive(Message)]
struct WireHolderSlots {
    #[prost(uint64, tag = "1")]
    held_at: u64,
    #[prost(uint64, tag = "2")]
    terminal_at: u64,
}

/// The `reason` of the `format-unsupported` refusal of an `Xact` share without a kind: pre-cutover bytes (R87 X.37.1).
pub const SHARE_KIND_ABSENT: &str = "xact-share-kind-absent";
/// The `reason` of the `format-unsupported` refusal of an `Xact` share kind with no role this build knows: an empty oneof or
/// a newer tag, which prost cannot tell apart. Mixed versions are unsupported, so this is behind-schema, never corruption.
pub const SHARE_KIND_UNKNOWN: &str = "xact-share-kind-unknown";

fn kind_unsupported(reason: &'static str, message: &str) -> Anomaly {
    Anomaly::from_code(crate::errors::FORMAT_UNSUPPORTED, message).with_context("reason", reason.into())
}

fn corrupted(message: &str) -> Anomaly { Anomaly::from_code(crate::errors::LOG_CORRUPTED, message) }

impl Xact {
    /// R87 X.37.1: each share's kind, checked against the role table, `None` where the kind is absent. Only the cutover scan
    /// reads an absent kind ([`scan_xact`]); every other decoder refuses it ([`read_xact`]).
    /// - A kind with no role this build knows is `format-unsupported` (`xact-share-kind-unknown`).
    /// - A share that breaks its role (a Coordinator not naming the coordinator, a Holder naming it or whose slots do not lie
    ///   around the decision, a Guard naming it or carrying a payload, sections or a hold), a participant named twice, or a
    ///   record without exactly one Coordinator share naming its coordinator, is `LOG_CORRUPTED`.
    pub(super) fn share_kinds(&self) -> Result<Vec<Option<ShareKind>>> {
        let mut named = std::collections::BTreeSet::new();
        let mut coordinator = false;
        let mut kinds = Vec::with_capacity(self.writes.len());
        for share in &self.writes {
            if !named.insert(share.shard) {
                return Err(corrupted("An Xact names each participant once"));
            }
            let Some(kind) = &share.kind else {
                kinds.push(None);
                continue;
            };
            let role = kind.role.as_ref()
                .ok_or_else(|| kind_unsupported(SHARE_KIND_UNKNOWN, "An Xact share kind names a role this build does not know"))?;
            let content = !share.payload.is_empty() || !share.sections.is_empty() || share.hold.is_some();
            let kind = match role {
                WireShareRole::Coordinator(_) if share.shard == self.coordinator => {
                    coordinator = true;
                    ShareKind::Coordinator
                }
                WireShareRole::Holder(slots) if share.shard != self.coordinator => {
                    let slots = HolderSlots { held_at: Version(slots.held_at), terminal_at: Version(slots.terminal_at) };
                    if !slots.around(self.v) {
                        return Err(corrupted("An Xact holder's slots lie around its decision: 0 < held_at < v and terminal_at > v + 1"));
                    }
                    ShareKind::Holder(slots)
                }
                WireShareRole::Guard(_) if share.shard != self.coordinator && !content => ShareKind::Guard,
                _ => return Err(corrupted("An Xact share violates its coordinator, holder or guard role")),
            };
            kinds.push(Some(kind));
        }
        let absent = kinds.iter().any(Option::is_none);
        if !named.contains(&self.coordinator) || (!absent && !coordinator) {
            return Err(corrupted("An Xact holds exactly one Coordinator share, its coordinator's"));
        }
        Ok(kinds)
    }
}

#[cfg(test)]
mod cutover_tests {
    use super::*;
    use crate::log_record::XactCutoverScan;
    use rtdb_value::schema::Schema;

    fn xact() -> Xact {
        let share = |shard, role| WireShare {
            shard, payload: vec![], sections: vec![], kind: Some(WireShareKind { role: Some(role) }), hold: None,
        };
        Xact {
            v: 10, coordinator: 1, transaction: vec![4; 32], outcome: COMMIT, scoped: None,
            writes: vec![
                share(1, WireShareRole::Coordinator(Empty {})),
                share(2, WireShareRole::Holder(WireHolderSlots { held_at: 9, terminal_at: 12 })),
                share(3, WireShareRole::Guard(Empty {})),
            ],
        }
    }

    fn section(xact: Xact, schema: SchemaId) -> Framed {
        let wire = super::super::Record { kind: Some(Kind::Xact(xact)) };
        Framed::from_parts(ShardRecord::NAME.into(), schema, wire.encode_to_vec())
    }

    #[test]
    fn cutover_distinguishes_tagged_shares_from_kind_absence() {
        let ready = section(xact(), ShardRecord::ID);
        assert_eq!(ShardRecord::scan_xact_cutover(&ready).unwrap(),
            XactCutoverScan::Decision { coordinator: ShardId(1), v: 10 });

        let mut legacy = xact();
        for share in &mut legacy.writes {
            share.kind = None;
        }
        let legacy = section(legacy, ShardRecord::ID);
        assert_eq!(ShardRecord::scan_xact_cutover(&legacy).unwrap(), XactCutoverScan::KindAbsent {
            coordinator: ShardId(1), v: 10,
        });
    }

    #[test]
    fn cutover_preserves_decode_errors_even_when_a_share_kind_is_absent() {
        let mut bad_payload = xact();
        bad_payload.writes[0].kind = None;
        bad_payload.writes[2].payload.push(1);
        let mut bad_kind = xact();
        bad_kind.writes[0].kind = None;
        bad_kind.writes[2].kind.as_mut().unwrap().role = None;
        let mut bad_transaction = xact();
        bad_transaction.writes[0].kind = None;
        bad_transaction.transaction.clear();
        // R87 X.37.1: a broken role is corruption, an unknown one behind-schema, and a bad field keeps its own code.
        let error = ShardRecord::scan_xact_cutover(&section(bad_payload, ShardRecord::ID)).unwrap_err();
        assert_eq!(error.code, crate::errors::LOG_CORRUPTED);
        let error = ShardRecord::scan_xact_cutover(&section(bad_kind, ShardRecord::ID)).unwrap_err();
        assert_eq!(error.code, crate::errors::FORMAT_UNSUPPORTED);
        assert_eq!(error.context.get("reason"), Some(&SHARE_KIND_UNKNOWN.into()));
        let error = ShardRecord::scan_xact_cutover(&section(bad_transaction, ShardRecord::ID)).unwrap_err();
        assert_eq!(error.code, crate::errors::INVALID_LOG_ENVELOPE);

        let behind = section(xact(), SchemaId([0; 32]));
        assert_eq!(ShardRecord::scan_xact_cutover(&behind).unwrap_err().code, rtdb_value::errors::BEHIND_SCHEMA);
    }

    #[test]
    fn cutover_validates_a_kindless_xacts_sections_and_outcome() {
        let mut malformed = xact();
        malformed.writes[0].kind = None;
        malformed.writes[1].payload.push(1);
        malformed.writes[1].sections.push(WireSection {
            family: "placed".into(), schema: vec![0; 31], body: Vec::new(),
        });
        let mut void_with_payload = xact();
        void_with_payload.writes[0].kind = None;
        void_with_payload.writes[1].payload.push(1);
        void_with_payload.outcome = VOID;
        let mut void_without_kind = xact();
        void_without_kind.writes[0].kind = None;
        void_without_kind.outcome = VOID;
        for record in [malformed, void_with_payload, void_without_kind] {
            assert_eq!(ShardRecord::scan_xact_cutover(&section(record, ShardRecord::ID)).unwrap_err().code,
                crate::errors::INVALID_LOG_ENVELOPE);
        }
    }

    fn decode(xact: Xact) -> Result<ShardRecord> {
        ShardRecord::try_decode(&super::super::Record { kind: Some(Kind::Xact(xact)) }.encode_to_vec())
    }

    /// R87 X.37.1 (shell share-kind-strict): every decoder reads each share's one kind, and refuses an absent or unknown kind
    /// as `format-unsupported` with its reason, and a broken role as `LOG_CORRUPTED`.
    #[test]
    fn strict_decoding_reads_one_kind_per_share_and_refuses_each_violation_with_its_code() {
        let slots = HolderSlots { held_at: Version(9), terminal_at: Version(12) };
        let kinds = |record: ShardRecord| match record {
            ShardRecord::Xact { writes, .. } => writes.into_iter().map(|share| share.kind).collect::<Vec<_>>(),
            other => panic!("expected an Xact, got {other:?}"),
        };
        // Each kind with each content class it admits: empty (a receipt-only commit), a write, and a hold.
        let mut written = xact();
        written.writes[0].payload = vec![1];
        written.writes[1].payload = vec![2];
        let mut held = xact();
        held.writes[1].hold = Some(WireHoldSpec { name: Some("history".into()), cut: Some(2), time: Some(0), selection: Some(vec![1]) });
        let mut refused = xact();
        refused.outcome = REFUSE;
        let mut void = xact();
        void.outcome = VOID;
        for valid in [xact(), written, held, refused, void] {
            assert_eq!(kinds(decode(valid).unwrap()), vec![ShareKind::Coordinator, ShareKind::Holder(slots), ShareKind::Guard]);
        }

        let unsupported = |xact: Xact, reason: &str| {
            let error = decode(xact).unwrap_err();
            assert_eq!(error.code, crate::errors::FORMAT_UNSUPPORTED);
            assert_eq!(error.context.get("reason"), Some(&reason.into()));
        };
        for absent in 0..3 {
            let mut kindless = xact();
            kindless.writes[absent].kind = None;
            unsupported(kindless, SHARE_KIND_ABSENT);
        }
        let mut unknown = xact();
        unknown.writes[2].kind = Some(WireShareKind { role: None });
        unsupported(unknown, SHARE_KIND_UNKNOWN);

        let role = |shard: usize, role: WireShareRole| {
            let mut broken = xact();
            broken.writes[shard].kind = Some(WireShareKind { role: Some(role) });
            broken
        };
        let holder = |held_at, terminal_at| WireShareRole::Holder(WireHolderSlots { held_at, terminal_at });
        let mut guard_payload = xact();
        guard_payload.writes[2].payload = vec![1];
        let mut guard_hold = xact();
        guard_hold.writes[2].hold = Some(WireHoldSpec { name: Some("history".into()), cut: Some(2), time: Some(0), selection: Some(vec![1]) });
        let mut twice = xact();
        twice.writes[2].shard = 2;
        let mut no_coordinator = xact();
        no_coordinator.writes.remove(0);
        for corrupt in [
            guard_payload, guard_hold, twice, no_coordinator,
            role(0, WireShareRole::Guard(Empty {})),
            role(0, holder(9, 12)),
            role(1, WireShareRole::Coordinator(Empty {})),
            role(2, WireShareRole::Coordinator(Empty {})),
            role(1, holder(0, 12)),
            role(1, holder(10, 12)),
            role(1, holder(9, 11)),
        ] {
            assert_eq!(decode(corrupt).unwrap_err().code, crate::errors::LOG_CORRUPTED);
        }
    }

    /// R87 X.37.1: the encoder writes every share's kind, and checks the role table as every decoder does.
    #[test]
    fn the_encoder_writes_each_kind_and_refuses_a_broken_role() {
        let slots = HolderSlots { held_at: Version(9), terminal_at: Version(12) };
        let share = |kind, shard, payload: Vec<u8>| Share { kind, hold: None, shard: ShardId(shard), payload, sections: Vec::new() };
        let record = |writes| ShardRecord::Xact { v: 10, transaction: [4; 32], coordinator: ShardId(1), outcome: XactOutcome::Commit, writes, scoped: None };
        let valid = record(vec![
            share(ShareKind::Coordinator, 1, vec![1]), share(ShareKind::Holder(slots), 2, vec![2]), share(ShareKind::Guard, 3, Vec::new()),
        ]);
        let Kind::Xact(wire) = encode(&valid).unwrap() else { panic!("an Xact encodes as an Xact") };
        assert!(wire.writes.iter().all(|share| share.kind.as_ref().is_some_and(|kind| kind.role.is_some())));
        assert_eq!(xact_of_wire(wire), valid);
        for broken in [
            record(vec![share(ShareKind::Coordinator, 1, vec![]), share(ShareKind::Guard, 3, vec![1])]),
            record(vec![share(ShareKind::Holder(slots), 2, vec![])]),
            record(vec![share(ShareKind::Coordinator, 1, vec![]), share(ShareKind::Holder(HolderSlots { held_at: Version(10), terminal_at: Version(12) }), 2, vec![])]),
        ] {
            assert_eq!(encode(&broken).unwrap_err().code, crate::errors::LOG_CORRUPTED);
        }
    }

    fn xact_of_wire(wire: Xact) -> ShardRecord { super::xact(wire).unwrap() }
}

#[derive(Message)]
struct WireSection {
    #[prost(string, tag = "1")]
    family: String,
    #[prost(bytes = "vec", tag = "2")]
    schema: Vec<u8>,
    #[prost(bytes = "vec", tag = "3")]
    body: Vec<u8>,
}

impl From<&Framed> for WireSection {
    fn from(section: &Framed) -> Self {
        Self { family: section.family().to_owned(), schema: section.schema().0.to_vec(), body: section.bytes().to_vec() }
    }
}

impl TryFrom<WireSection> for Framed {
    type Error = Anomaly;

    fn try_from(section: WireSection) -> Result<Self> {
        if section.family.is_empty() {
            return Err(invalid("A framed section has a nonempty family"));
        }
        let id = section.schema.try_into().map_err(|_| invalid("A framed section names a 32-byte schema"))?;
        Ok(Self::from_parts(section.family, SchemaId(id), section.body))
    }
}

fn wire_sections(sections: &[Framed]) -> Vec<WireSection> {
    sections.iter().map(WireSection::from).collect()
}

fn read_sections(payload: &[u8], sections: Vec<WireSection>) -> Result<Vec<Framed>> {
    if payload.is_empty() && !sections.is_empty() {
        return Err(invalid("A share's sections require a transaction record"));
    }
    let mut families = std::collections::BTreeSet::new();
    sections.into_iter().map(|section| {
        if section.family.is_empty() || !families.insert(section.family.clone()) {
            return Err(invalid("A share's section families are nonempty and unique"));
        }
        let id = section.schema.try_into().map_err(|_| invalid("A share's section names a 32-byte schema"))?;
        Ok(Framed::from_parts(section.family, SchemaId(id), section.body))
    }).collect()
}

#[derive(Message)]
pub(super) struct Held {
    #[prost(uint64, tag = "1")]
    v: u64,
    #[prost(uint32, tag = "2")]
    coordinator: u32,
    #[prost(uint64, tag = "3")]
    coordinator_epoch: u64,
    #[prost(bytes = "vec", tag = "4")]
    transaction: Vec<u8>,
    #[prost(uint64, tag = "5")]
    terminal_at: u64,
    #[prost(int64, optional, tag = "6")]
    terminal_time: Option<i64>,
    #[prost(message, optional, tag = "7")]
    hold: Option<WireHoldSpec>,
}

/// SHARD-v2 §4 X4: a participant's copy of the decision at `v`, keyed by `v`.
#[derive(Message)]
pub(super) struct XactCopy {
    #[prost(uint64, tag = "1")]
    v: u64,
    #[prost(oneof = "WireCopy", tags = "2, 3, 4")]
    copy: Option<WireCopy>,
}

#[derive(Oneof)]
enum WireCopy {
    #[prost(message, tag = "2")]
    Xact(CopyShare),
    #[prost(message, tag = "3")]
    Refuse(Empty),
    #[prost(message, tag = "4")]
    Void(Empty),
}

#[derive(Message)]
struct CopyShare {
    #[prost(bytes = "vec", tag = "1")]
    share: Vec<u8>,
    #[prost(message, repeated, tag = "2")]
    sections: Vec<WireSection>,
}

#[derive(Message)]
struct Empty {}

#[derive(Message)]
pub(super) struct Place {
    #[prost(message, repeated, tag = "1")]
    places: Vec<WirePlaceRange>,
    #[prost(uint32, tag = "2")]
    shard: u32,
    #[prost(uint64, tag = "3")]
    epoch: u64,
    #[prost(string, optional, tag = "4")]
    seat: Option<String>,
}

#[derive(Message)]
pub(super) struct FlushedPlace {
    #[prost(message, optional, tag = "1")]
    placement: Option<Place>,
    #[prost(message, repeated, tag = "2")]
    givers: Vec<WireFlushedGiver>,
}

#[derive(Message)]
pub(super) struct AdoptedRoots {
    #[prost(uint64, tag = "1")]
    place: u64,
    #[prost(message, repeated, tag = "2")]
    givers: Vec<WireFlushedGiver>,
}

#[derive(Message)]
struct WireFlushedGiver {
    #[prost(uint32, tag = "1")]
    shard: u32,
    #[prost(message, repeated, tag = "2")]
    places: Vec<WirePlaceRange>,
    #[prost(bytes = "vec", tag = "3")]
    space: Vec<u8>,
    #[prost(uint64, tag = "4")]
    sequence: u64,
    #[prost(bytes = "vec", tag = "5")]
    digest: Vec<u8>,
    #[prost(uint64, tag = "6")]
    frontier: u64,
    #[prost(uint64, tag = "7")]
    through: u64,
}

#[derive(Message)]
struct WirePlaceRange {
    #[prost(oneof = "PlaceSpan", tags = "1, 2, 3")]
    span: Option<PlaceSpan>,
}

#[derive(Oneof)]
enum PlaceSpan {
    #[prost(message, tag = "1")]
    Home(HomePlace),
    #[prost(message, tag = "2")]
    Prefixes(PrefixRange),
    /// SHARD-v2 R57: a range of eight-byte cells, additive. A node that predates it refuses the record, whose span it cannot read.
    #[prost(message, tag = "3")]
    Cells(CellRange),
}

#[derive(Message)]
struct HomePlace {}

#[derive(Message)]
struct PrefixRange {
    #[prost(bytes = "vec", tag = "1")]
    start: Vec<u8>,
    #[prost(bytes = "vec", optional, tag = "2")]
    end: Option<Vec<u8>>,
}

#[derive(Message)]
struct CellRange {
    #[prost(bytes = "vec", tag = "1")]
    start: Vec<u8>,
    #[prost(bytes = "vec", optional, tag = "2")]
    end: Option<Vec<u8>>,
}

#[derive(Message)]
pub(super) struct Adopted {
    #[prost(uint64, tag = "1")]
    place: u64,
    #[prost(uint32, tag = "2")]
    from: u32,
    #[prost(bytes = "vec", optional, tag = "3")]
    root: Option<Vec<u8>>,
    #[prost(oneof = "WireAdoptedTail", tags = "4, 5, 6")]
    tail: Option<WireAdoptedTail>,
    #[prost(message, optional, tag = "7")]
    giver_cover: Option<WireSection>,
}

#[derive(Oneof)]
enum WireAdoptedTail {
    #[prost(message, tag = "4")]
    Reference(TailReference),
    #[prost(message, tag = "5")]
    Copied(CopiedTail),
    /// SHARD-v2 R60 L8, additive: the giver was lost before the receiver adopted, so there is no tail. Absent from every other
    /// `Adopted`, whose bytes are unchanged.
    #[prost(message, tag = "6")]
    Lost(Empty),
}

/// SHARD-v2 R63: home's record that `shard` holds the `Adopted` of the `Place` at version `place`.
#[derive(Message)]
pub(super) struct Adoption {
    #[prost(uint64, tag = "1")]
    place: u64,
    #[prost(uint32, tag = "2")]
    shard: u32,
}

/// SHARD-v2 R40: one event of home's reservation book, for the turn `sequence`.
#[derive(Message)]
pub(super) struct Reservation {
    #[prost(uint64, tag = "1")]
    sequence: u64,
    #[prost(oneof = "WireReservation", tags = "2, 3, 4, 5")]
    event: Option<WireReservation>,
}

#[derive(Oneof)]
enum WireReservation {
    #[prost(message, tag = "2")]
    Reserved(WireReserved),
    #[prost(message, tag = "3")]
    Ended(Empty),
    #[prost(message, tag = "4")]
    Lapsed(Empty),
    #[prost(message, tag = "5")]
    Redeemed(WireRedeemed),
}

#[derive(Message)]
struct WireReserved {
    #[prost(bytes = "vec", tag = "1")]
    principal: Vec<u8>,
    // Reserved under R68: tag 2, "class".
    #[prost(int64, tag = "3")]
    lapse: i64,
    #[prost(bytes = "vec", tag = "4")]
    footprint: Vec<u8>,
    #[prost(bytes = "vec", tag = "5")]
    requirement: Vec<u8>,
}

#[derive(Message)]
struct WireRedeemed {
    #[prost(message, optional, tag = "1")]
    turn: Option<WireReserved>,
    #[prost(uint64, tag = "2")]
    predecessor: u64,
    #[prost(bytes = "vec", tag = "3")]
    attempt: Vec<u8>,
    #[prost(uint64, tag = "4")]
    lease_micros: u64,
}

#[derive(Message)]
struct TailReference {
    #[prost(uint64, tag = "1")]
    first: u64,
    #[prost(uint64, tag = "2")]
    last: u64,
}

#[derive(Message)]
struct CopiedTail {
    #[prost(bytes = "vec", repeated, tag = "1")]
    frames: Vec<Vec<u8>>,
}

/// `Prepare` also records the capacity of the logical database's Home runtime.
#[derive(Message)]
pub(super) struct Prepare {
    #[prost(uint32, tag = "1")]
    shard: u32,
    #[prost(bytes = "vec", tag = "2")]
    database: Vec<u8>,
    #[prost(uint32, optional, tag = "3")]
    capacity: Option<u32>,
}

/// `Stream`: a shard and the database that holds its own stream.
#[derive(Message)]
pub(super) struct ShardDatabase {
    #[prost(uint32, tag = "1")]
    shard: u32,
    #[prost(bytes = "vec", tag = "2")]
    database: Vec<u8>,
}

/// SHARD-v2 §3: home's Mark. `full` says the grants list every shard; otherwise they are the ones that changed.
#[derive(Message)]
pub(super) struct Mark {
    #[prost(uint64, tag = "1")]
    w: u64,
    #[prost(uint64, tag = "2")]
    lease_v: u64,
    #[prost(int64, tag = "3")]
    lease_t: i64,
    #[prost(bool, tag = "4")]
    full: bool,
    #[prost(message, repeated, tag = "5")]
    last_grant: Vec<WireMarkGrant>,
    /// SHARD-v2 R40: the reservation sequence bound. Additive: an older Mark reads as 0, no bound.
    #[prost(uint64, tag = "6")]
    lease_r: u64,
    /// SHARD-v2 R60 §1 F1: the issued bounds the Mark raises. Additive: absent, as in every older Mark, it writes no byte.
    #[prost(message, repeated, tag = "7")]
    issued: Vec<WireMarkIssued>,
    /// R79 §3.1: the writer epoch of the home that wrote the Mark.
    #[prost(uint64, tag = "8")]
    home_epoch: u64,
    /// R79 §3.1: the digest of the Mark's fold of home's log, exactly 32 bytes. Hard cut (R79 §8): every Mark carries it.
    #[prost(bytes = "vec", tag = "9")]
    fold: Vec<u8>,
    #[prost(int64, optional, tag = "10")]
    time_floor: Option<i64>,
    #[prost(uint64, optional, tag = "11")]
    tenure_from: Option<u64>,
}

#[derive(Message)]
pub(super) struct Lease {
    #[prost(uint64, tag = "1")]
    lease_v: u64,
    #[prost(int64, tag = "2")]
    lease_t: i64,
    #[prost(uint64, tag = "3")]
    lease_r: u64,
    #[prost(message, repeated, tag = "4")]
    issued: Vec<WireMarkIssued>,
    #[prost(uint64, tag = "5")]
    home_epoch: u64,
    #[prost(uint64, optional, tag = "6")]
    tenure_from: Option<u64>,
}

#[derive(Message)]
struct WireMarkIssued {
    #[prost(uint32, tag = "1")]
    shard: u32,
    #[prost(uint64, tag = "2")]
    version: u64,
}

#[derive(Message)]
struct WireMarkGrant {
    #[prost(uint32, tag = "1")]
    shard: u32,
    #[prost(uint64, tag = "2")]
    version: u64,
    #[prost(uint32, optional, tag = "3")]
    owed: Option<u32>,
}

#[derive(Message)]
pub(super) struct ScanCovered {
    #[prost(message, repeated, tag = "1")]
    places: Vec<WirePlaceRange>,
}

fn wire_place_range(place: &PlaceRange) -> WirePlaceRange {
    WirePlaceRange { span: Some(match place {
        PlaceRange::Home => PlaceSpan::Home(HomePlace {}),
        PlaceRange::Prefixes { start, end } => PlaceSpan::Prefixes(PrefixRange {
            start: start.to_vec(), end: end.map(|end| end.to_vec()),
        }),
        PlaceRange::Cells { start, end } => PlaceSpan::Cells(CellRange {
            start: start.to_vec(), end: end.map(|end| end.to_vec()),
        }),
    }) }
}

pub(super) fn scan_covered(covered: ScanCovered) -> Result<ShardRecord> {
    let places = covered.places.into_iter().map(place).collect::<Result<Vec<_>>>()?;
    if places.is_empty() {
        return Err(invalid("A first-split coverage record names one or more ranges"));
    }
    Ok(ShardRecord::ScanCovered { places })
}

pub(super) fn encode(record: &ShardRecord) -> Result<Kind> {
    Ok(match record {
        ShardRecord::Xact { v, transaction, coordinator, outcome, writes, scoped } => {
            let xact = Xact {
            v: *v, transaction: transaction.to_vec(), coordinator: coordinator.0,
            outcome: match outcome {
                XactOutcome::Commit => COMMIT,
                XactOutcome::Refuse => REFUSE,
                XactOutcome::Void => VOID,
            },
            writes: writes.iter().map(|share| WireShare {
                shard: share.shard.0, payload: share.payload.clone(), sections: wire_sections(&share.sections),
                kind: Some(WireShareKind { role: Some(match share.kind {
                    ShareKind::Coordinator => WireShareRole::Coordinator(Empty {}),
                    ShareKind::Holder(slots) => WireShareRole::Holder(WireHolderSlots {
                        held_at: slots.held_at.0, terminal_at: slots.terminal_at.0,
                    }),
                    ShareKind::Guard => WireShareRole::Guard(Empty {}),
                }) }),
                hold: share.hold.as_ref().map(WireHoldSpec::from),
            }).collect(),
            scoped: scoped.as_ref().map(wire_scoped),
            };
            // R87 X.37.1: the role table is checked on encode as on every decode.
            xact.share_kinds()?;
            Kind::Xact(xact)
        }
        ShardRecord::Held { v, coordinator, coordinator_epoch, transaction, terminal_at, terminal_time, hold } => Kind::Held(Held {
            v: *v, coordinator: coordinator.0, coordinator_epoch: *coordinator_epoch,
            transaction: transaction.to_vec(), terminal_at: *terminal_at, terminal_time: Some(terminal_time.0),
            hold: hold.as_ref().map(WireHoldSpec::from),
        }),
        ShardRecord::ScopedGrant { v, coordinator, participants, scope, marked } => Kind::ScopedGrant(ScopedGrant {
            v: *v, coordinator: coordinator.0, participants: participants.iter().map(|shard| shard.0).collect(),
            scope: Some(wire_scoped(scope)), marked: *marked,
        }),
        ShardRecord::Copy { v, kind } => Kind::XactCopy(XactCopy {
            v: *v,
            copy: Some(match kind {
                CopyKind::Xact { share, sections } => WireCopy::Xact(CopyShare { share: share.clone(), sections: wire_sections(sections) }),
                CopyKind::Refuse => WireCopy::Refuse(Empty {}),
                CopyKind::Void => WireCopy::Void(Empty {}),
            }),
        }),
        ShardRecord::Place { places, shard, epoch, seat } => Kind::Place(Place {
            places: places.iter().map(wire_place_range).collect(),
            shard: shard.0, epoch: *epoch, seat: seat.clone(),
        }),
        ShardRecord::FlushedPlace { places, shard, epoch, givers } => Kind::FlushedPlace(FlushedPlace {
            placement: Some(Place {
                places: places.iter().map(wire_place_range).collect(), shard: shard.0, epoch: *epoch, seat: None,
            }),
            givers: givers.iter().map(wire_flushed_giver).collect(),
        }),
        ShardRecord::AdoptedRoots { place, givers } => Kind::AdoptedRoots(AdoptedRoots {
            place: *place, givers: givers.iter().map(wire_flushed_giver).collect(),
        }),
        ShardRecord::Adopted { place, from, root, tail, giver_cover } => {
            if root.is_none() && giver_cover.is_some() {
                return Err(invalid("A final giver cover requires a merge root"));
            }
            Kind::Adopted(Adopted {
                place: *place, from: from.0, root: root.map(|root| root.to_vec()),
                giver_cover: giver_cover.as_ref().map(WireSection::from),
                tail: Some(match tail {
                    AdoptedTail::Reference { first, last } => WireAdoptedTail::Reference(TailReference { first: *first, last: *last }),
                    AdoptedTail::Copied(frames) => WireAdoptedTail::Copied(CopiedTail { frames: frames.clone() }),
                    AdoptedTail::Lost => WireAdoptedTail::Lost(Empty {}),
                }),
            })
        }
        ShardRecord::Adoption { place, shard } => Kind::Adoption(Adoption { place: *place, shard: shard.0 }),
        ShardRecord::Reservation { sequence, event } => Kind::Reservation(Reservation {
            sequence: *sequence,
            event: Some(match event {
                ReservationEvent::Reserved { principal, requirement, lapse, footprint } => WireReservation::Reserved(WireReserved {
                    principal: principal.to_vec(), requirement: requirement.encode(), lapse: *lapse, footprint: footprint.clone(),
                }),
                ReservationEvent::Redeemed { principal, requirement, lapse, footprint, predecessor, attempt, lease_micros } => {
                    WireReservation::Redeemed(WireRedeemed {
                        turn: Some(WireReserved { principal: principal.to_vec(), requirement: requirement.encode(), lapse: *lapse, footprint: footprint.clone() }),
                        predecessor: *predecessor, attempt: attempt.to_vec(), lease_micros: *lease_micros,
                    })
                }
                ReservationEvent::Ended => WireReservation::Ended(Empty {}),
                ReservationEvent::Lapsed => WireReservation::Lapsed(Empty {}),
            }),
        }),
        ShardRecord::ShardLossDeclared { shard, lost, successor, c0, batch } => Kind::ShardLossDeclared(ShardLossDeclared {
            shard: shard.0, lost: lost.as_bytes().to_vec(), successor: successor.as_bytes().to_vec(), c0: *c0, batch: batch.map(|id| id.into_bytes().to_vec()),
        }),
        ShardRecord::ShardSuccession { shard, database, epoch, cut } => Kind::ShardSuccession(ShardSuccession {
            shard: shard.0, database: database.as_bytes().to_vec(), epoch: *epoch, cut: *cut,
        }),
        ShardRecord::OwnerSegment { shard, epoch, segment, genesis_digest, base_lsn } => Kind::OwnerSegment(OwnerSegment {
            shard: shard.0, epoch: *epoch, segment: segment.to_vec(), genesis_digest: genesis_digest.to_vec(), base_lsn: *base_lsn,
        }),
        ShardRecord::FenceIntent { shard, epoch, batch } => Kind::FenceIntent(FenceIntent {
            shard: shard.0, epoch: *epoch, batch: batch.map(|id| id.into_bytes().to_vec()),
        }),
        ShardRecord::LossBatch { batch, owners } => Kind::LossBatch(LossBatch {
            batch: batch.into_bytes().to_vec(),
            owners: owners.iter().map(|owner| LossBatchOwner {
                shard: owner.shard.0, epoch: owner.epoch, successor: owner.successor.into_bytes().to_vec(),
                keepers: owner.keepers.iter().map(|keeper| keeper.to_be_bytes().to_vec()).collect(),
                statement: owner.statement.clone(),
            }).collect(),
        }),
        ShardRecord::LossOwnerDecided { batch, shard, outcome } => Kind::LossOwnerDecided(LossOwnerDecided {
            batch: batch.into_bytes().to_vec(), shard: shard.0,
            outcome: match outcome { LossDecision::Sealed => 1, LossDecision::Refuted(_) => 2 },
            cause: match outcome {
                LossDecision::Sealed => None,
                LossDecision::Refuted(LossRefutation::Quorum) => Some(1),
                LossDecision::Refuted(LossRefutation::EvidenceStale) => Some(2),
            },
        }),
        ShardRecord::ScanCovered { places } => Kind::ScanCovered(ScanCovered { places: places.iter().map(wire_place_range).collect() }),
        ShardRecord::CutoverChecked { time } => Kind::CutoverChecked(CutoverChecked { time: Some(time.0) }),
        ShardRecord::Prepare { shard, database, capacity } => Kind::Prepare(Prepare {
            shard: shard.0, database: database.as_bytes().to_vec(), capacity: Some(*capacity),
        }),
        ShardRecord::Stream { shard, database } => Kind::Stream(ShardDatabase { shard: shard.0, database: database.as_bytes().to_vec() }),
        ShardRecord::Mark { w, lease_v, lease_t, lease_r, last_grant, issued, home_epoch, fold, time_floor, tenure_from } => Kind::Mark(Mark {
            w: *w, lease_v: *lease_v, lease_t: *lease_t, lease_r: *lease_r, full: last_grant.is_full(),
            last_grant: last_grant.grants().iter().map(|grant| WireMarkGrant {
                shard: grant.shard.0, version: grant.version, owed: grant.owed.map(|coordinator| coordinator.0),
            }).collect(),
            issued: issued.iter().map(|issued| WireMarkIssued { shard: issued.shard.0, version: issued.version }).collect(),
            home_epoch: *home_epoch, fold: fold.to_vec(), time_floor: *time_floor, tenure_from: *tenure_from,
        }),
        ShardRecord::Lease { lease_v, lease_t, lease_r, issued, home_epoch, tenure_from } => Kind::Lease(Lease {
            lease_v: *lease_v, lease_t: *lease_t, lease_r: *lease_r, home_epoch: *home_epoch, tenure_from: *tenure_from,
            issued: issued.iter().map(|issued| WireMarkIssued { shard: issued.shard.0, version: issued.version }).collect(),
        }),
    })
}

/// SHARD-v2 R60 L1: home's record of `shard`'s declared loss: the lost database, its successor and the bound `c0`.
#[derive(Message)]
pub(super) struct ShardLossDeclared {
    #[prost(uint32, tag = "1")]
    shard: u32,
    #[prost(bytes = "vec", tag = "2")]
    lost: Vec<u8>,
    #[prost(bytes = "vec", tag = "3")]
    successor: Vec<u8>,
    #[prost(uint64, tag = "4")]
    c0: u64,
    #[prost(bytes = "vec", optional, tag = "5")]
    batch: Option<Vec<u8>>,
}

/// SHARD-v2 R60 L2: home's record of `shard`'s succession: its successor database, its epoch and the cut.
#[derive(Message)]
pub(super) struct ShardSuccession {
    #[prost(uint32, tag = "1")]
    shard: u32,
    #[prost(bytes = "vec", tag = "2")]
    database: Vec<u8>,
    #[prost(uint64, tag = "3")]
    epoch: u64,
    #[prost(uint64, tag = "4")]
    cut: u64,
}

/// Refuses a declaration of home itself, and one whose successor is the lost database.
pub(super) fn loss_declared(declared: ShardLossDeclared) -> Result<ShardRecord> {
    let (lost, successor) = (uuid(&declared.lost)?, uuid(&declared.successor)?);
    if declared.shard == ShardId::HOME.0 || lost == successor {
        return Err(invalid("A declared loss names a shard other than home and a successor other than the lost database"));
    }
    Ok(ShardRecord::ShardLossDeclared { shard: ShardId(declared.shard), lost, successor, c0: declared.c0, batch: declared.batch.as_deref().map(uuid).transpose()? })
}

/// Refuses a succession of home itself, and one under epoch 0.
/// R79 §3.2: home's registration of an owner's segment.
#[derive(Message)]
pub(super) struct OwnerSegment {
    #[prost(uint32, tag = "1")]
    shard: u32,
    #[prost(uint64, tag = "2")]
    epoch: u64,
    #[prost(bytes = "vec", tag = "3")]
    segment: Vec<u8>,
    #[prost(bytes = "vec", tag = "4")]
    genesis_digest: Vec<u8>,
    #[prost(uint64, tag = "5")]
    base_lsn: u64,
}

/// Refuses a registration of home's own segment (home's segments are not indexed, R79 §3.3 step 4), one under no epoch, at
/// log position 0, or whose segment id or genesis digest has the wrong length.
#[derive(Clone, PartialEq, Message)]
pub(super) struct FenceIntent {
    #[prost(uint32, tag = "1")]
    shard: u32,
    #[prost(uint64, tag = "2")]
    epoch: u64,
    #[prost(bytes = "vec", optional, tag = "3")]
    batch: Option<Vec<u8>>,
}

pub(super) fn fence_intent(intent: FenceIntent) -> Result<ShardRecord> {
    if intent.shard == ShardId::HOME.0 || intent.shard == u32::MAX || intent.epoch == 0 {
        return Err(invalid("A FenceIntent requires an independent shard and a positive placement epoch"));
    }
    Ok(ShardRecord::FenceIntent { shard: ShardId(intent.shard), epoch: intent.epoch, batch: intent.batch.as_deref().map(uuid).transpose()? })
}

#[derive(Message)]
pub(super) struct LossBatch {
    #[prost(bytes = "vec", tag = "1")]
    batch: Vec<u8>,
    #[prost(message, repeated, tag = "2")]
    owners: Vec<LossBatchOwner>,
}

#[derive(Message)]
struct LossBatchOwner {
    #[prost(uint32, tag = "1")]
    shard: u32,
    #[prost(uint64, tag = "2")]
    epoch: u64,
    #[prost(bytes = "vec", tag = "3")]
    successor: Vec<u8>,
    #[prost(bytes = "vec", repeated, tag = "4")]
    keepers: Vec<Vec<u8>>,
    #[prost(bytes = "vec", tag = "5")]
    statement: Vec<u8>,
}

pub(super) fn loss_batch(record: LossBatch) -> Result<ShardRecord> {
    let mut shards = std::collections::BTreeSet::new();
    if record.owners.is_empty() {
        return Err(invalid("A loss batch requires at least one independent owner"));
    }
    let owners = record.owners.into_iter().map(|owner| {
        if owner.shard == ShardId::HOME.0 || owner.shard == u32::MAX || owner.epoch == 0
            || !shards.insert(owner.shard) || owner.statement.len() > 4096
        {
            return Err(invalid("A loss roster requires distinct independent owner epochs and statements of at most 4 KiB"));
        }
        Ok(BatchOwner {
            shard: ShardId(owner.shard), epoch: owner.epoch, successor: uuid(&owner.successor)?,
            keepers: owner.keepers.iter().map(|keeper| uuid(keeper).map(|id| id.as_u128())).collect::<Result<_>>()?,
            statement: owner.statement,
        })
    }).collect::<Result<_>>()?;
    Ok(ShardRecord::LossBatch { batch: uuid(&record.batch)?, owners })
}

#[derive(Message)]
pub(super) struct LossOwnerDecided {
    #[prost(bytes = "vec", tag = "1")]
    batch: Vec<u8>,
    #[prost(uint32, tag = "2")]
    shard: u32,
    #[prost(uint32, tag = "3")]
    outcome: u32,
    #[prost(uint32, optional, tag = "4")]
    cause: Option<u32>,
}

pub(super) fn loss_owner_decided(record: LossOwnerDecided) -> Result<ShardRecord> {
    if record.shard == ShardId::HOME.0 || record.shard == u32::MAX {
        return Err(invalid("A loss outcome requires an independent owner"));
    }
    let outcome = match (record.outcome, record.cause) {
        (1, None) => LossDecision::Sealed,
        (2, None | Some(1)) => LossDecision::Refuted(LossRefutation::Quorum),
        (2, Some(2)) => LossDecision::Refuted(LossRefutation::EvidenceStale),
        _ => return Err(invalid("A loss outcome must be sealed or refuted with a known cause")),
    };
    Ok(ShardRecord::LossOwnerDecided { batch: uuid(&record.batch)?, shard: ShardId(record.shard), outcome })
}

#[derive(Message)]
pub(super) struct CutoverChecked {
    #[prost(sint64, optional, tag = "1")]
    time: Option<i64>,
}

pub(super) fn cutover_checked(checked: CutoverChecked) -> Result<ShardRecord> {
    let time = checked.time.ok_or_else(|| invalid("A CutoverChecked names its signed time"))?;
    Ok(ShardRecord::CutoverChecked { time: Timestamp(time) })
}

pub(super) fn owner_segment(registered: OwnerSegment) -> Result<ShardRecord> {
    if registered.shard == ShardId::HOME.0 || registered.epoch == 0 || registered.base_lsn == 0 {
        return Err(invalid("An owner segment names a shard other than home, an epoch and a log position above zero"));
    }
    let segment = registered.segment.as_slice().try_into().map_err(|_| invalid("An owner segment's id is 16 bytes"))?;
    let genesis_digest = registered.genesis_digest.as_slice().try_into().map_err(|_| invalid("An owner segment's genesis digest is 32 bytes"))?;
    Ok(ShardRecord::OwnerSegment { shard: ShardId(registered.shard), epoch: registered.epoch, segment, genesis_digest, base_lsn: registered.base_lsn })
}

pub(super) fn succession(succession: ShardSuccession) -> Result<ShardRecord> {
    if succession.shard == ShardId::HOME.0 || succession.epoch == 0 {
        return Err(invalid("A succession names a shard other than home under a successor epoch"));
    }
    Ok(ShardRecord::ShardSuccession {
        shard: ShardId(succession.shard), database: uuid(&succession.database)?, epoch: succession.epoch, cut: succession.cut,
    })
}

fn wire_scoped(scoped: &ScopedErase) -> WireScoped {
    WireScoped {
        units: scoped.digests().map(|unit| unit.to_vec()).collect(),
        unit_cells: scoped.units.iter().map(|unit| unit.cell_number()).collect(),
        plan: scoped.plan.to_vec(),
        issuer: scoped.resolves.map(|(issuer, _)| issuer.to_vec()),
        position: scoped.resolves.map(|(_, position)| position),
    }
}

/// Refuses a scope that names no unit, a digest or plan that is not 32 bytes, a unit named twice, and a family erase named
/// by half.
fn scoped_erase(wire: WireScoped) -> Result<ScopedErase> {
    use rtdb_value::unit_digest::{UnitAnchorKey, UnitDigest};
    if wire.units.len() != wire.unit_cells.len() {
        return Err(invalid("A scoped erase needs an R97 cell for each unit"));
    }
    let mut seen = std::collections::BTreeSet::new();
    let mut units = Vec::with_capacity(wire.units.len());
    for (unit, cell) in wire.units.into_iter().zip(wire.unit_cells) {
        let unit: [u8; 32] = unit.try_into().map_err(|_| invalid("A scoped erase names each unit by its 32-byte digest"))?;
        if !seen.insert(unit) {
            return Err(invalid("A scoped erase names each unit once"));
        }
        units.push(UnitAnchorKey::from_parts(cell, UnitDigest(unit)));
    }
    if units.is_empty() {
        return Err(invalid("A scoped erase names at least one unit"));
    }
    let plan = wire.plan.try_into().map_err(|_| invalid("A scoped erase names its plan by 32 bytes"))?;
    let resolves = match (wire.issuer, wire.position) {
        (None, None) => None,
        (Some(issuer), Some(position)) => Some((
            issuer.try_into().map_err(|_| invalid("A derived erase names its issuer by a 16-byte id"))?, position,
        )),
        _ => return Err(invalid("A derived erase names its family erase's issuer and position both")),
    };
    Ok(ScopedErase { units, plan, resolves })
}

pub(super) fn scoped_grant(grant: ScopedGrant) -> Result<ShardRecord> {
    let mut participants: Vec<ShardId> = Vec::with_capacity(grant.participants.len());
    for shard in grant.participants.into_iter().map(ShardId) {
        if participants.contains(&shard) {
            return Err(invalid("A scoped grant names each participant once"));
        }
        participants.push(shard);
    }
    if !participants.contains(&ShardId(grant.coordinator)) {
        return Err(invalid("A scoped grant names its coordinator among its participants"));
    }
    if grant.marked >= grant.v {
        return Err(invalid("A scoped grant is written above the masking mark home had raised"));
    }
    let scope = scoped_erase(grant.scope.ok_or_else(|| invalid("A scoped grant carries its scope"))?)?;
    Ok(ShardRecord::ScopedGrant { v: grant.v, coordinator: ShardId(grant.coordinator), participants, scope, marked: grant.marked })
}

fn transaction(bytes: Vec<u8>) -> Result<[u8; 32]> {
    bytes.try_into().map_err(|_| invalid("A cross-shard record names its transaction by 32 bytes"))
}

fn prefix(bytes: Vec<u8>) -> Result<[u8; 4]> {
    bytes.try_into().map_err(|_| invalid("A place range is bounded by 4-byte prefixes"))
}

fn cell(bytes: Vec<u8>) -> Result<[u8; 8]> {
    bytes.try_into().map_err(|_| invalid("A cell range is bounded by 8-byte cells"))
}

fn place(place: WirePlaceRange) -> Result<PlaceRange> {
    match place.span.ok_or_else(|| invalid("A place range is home, a prefix range or a cell range"))? {
        PlaceSpan::Home(_) => Ok(PlaceRange::Home),
        PlaceSpan::Prefixes(range) => {
            let start = prefix(range.start)?;
            let end = range.end.map(prefix).transpose()?;
            if end.is_some_and(|end| end <= start) {
                return Err(invalid("A place range ends after it starts"));
            }
            Ok(PlaceRange::Prefixes { start, end })
        }
        PlaceSpan::Cells(range) => {
            let start = cell(range.start)?;
            let end = range.end.map(cell).transpose()?;
            if end.is_some_and(|end| end <= start) {
                return Err(invalid("A cell range ends after it starts"));
            }
            Ok(PlaceRange::Cells { start, end })
        }
    }
}

struct DecodedXact {
    v: u64,
    transaction: [u8; 32],
    coordinator: ShardId,
    outcome: XactOutcome,
    writes: Vec<Share>,
    scoped: Option<ScopedErase>,
}

/// One share's content as decoded, before its kind is joined to it.
struct ShareContent {
    shard: ShardId,
    payload: Vec<u8>,
    sections: Vec<Framed>,
    hold: Option<HoldSpec>,
}

/// The `Xact`'s fields and each share's content, with each share's kind as [`Xact::share_kinds`] checked it.
struct XactContent {
    v: u64,
    transaction: [u8; 32],
    coordinator: ShardId,
    outcome: XactOutcome,
    writes: Vec<(Option<ShareKind>, ShareContent)>,
    scoped: Option<ScopedErase>,
}

fn read_content(mut xact: Xact) -> Result<XactContent> {
    let outcome = match xact.outcome {
        COMMIT => XactOutcome::Commit,
        REFUSE => XactOutcome::Refuse,
        VOID => XactOutcome::Void,
        _ => return Err(invalid("A cross-shard Xact has an unknown outcome")),
    };
    if outcome == XactOutcome::Void
        && (xact.scoped.is_some() || xact.writes.iter().any(|share| !share.payload.is_empty() || !share.sections.is_empty() || share.hold.is_some()))
    {
        return Err(invalid("An Xact Void carries no writes or erase scope"));
    }
    // The record's own fields keep their codes; the role table is checked next (R87 X.37.1).
    let transaction = transaction(std::mem::take(&mut xact.transaction))?;
    let kinds = xact.share_kinds()?;
    Ok(XactContent {
        v: xact.v, transaction, coordinator: ShardId(xact.coordinator), outcome,
        writes: kinds.into_iter().zip(xact.writes).map(|(kind, share)| {
            let sections = read_sections(&share.payload, share.sections)?;
            Ok((kind, ShareContent {
                shard: ShardId(share.shard), payload: share.payload, sections,
                hold: share.hold.map(HoldSpec::try_from).transpose()?,
            }))
        }).collect::<Result<_>>()?,
        scoped: xact.scoped.map(scoped_erase).transpose()?,
    })
}

/// R87 X.37.1: every decoder reads an `Xact` through here, so every share carries exactly one kind its role table admits. An
/// absent kind is refused `format-unsupported` (`xact-share-kind-absent`): only the cutover scan reads one ([`scan_xact`]).
fn read_xact(xact: Xact) -> Result<DecodedXact> {
    let XactContent { v, transaction, coordinator, outcome, writes, scoped } = read_content(xact)?;
    let writes = writes.into_iter().map(|(kind, ShareContent { shard, payload, sections, hold })| {
        let kind = kind.ok_or_else(|| kind_unsupported(SHARE_KIND_ABSENT, "An Xact share carries no participant kind"))?;
        Ok(Share { kind, hold, shard, payload, sections })
    }).collect::<Result<_>>()?;
    Ok(DecodedXact { v, transaction, coordinator, outcome, writes, scoped })
}

pub(super) fn xact(xact: Xact) -> Result<ShardRecord> {
    let DecodedXact { v, transaction, coordinator, outcome, writes, scoped } = read_xact(xact)?;
    Ok(ShardRecord::Xact { v, transaction, coordinator, outcome, writes, scoped })
}

/// Validate the common Xact fields without constructing a replayable decision. The only reader of an absent share kind: it
/// maps it to [`XactCutoverScan::KindAbsent`](super::super::XactCutoverScan::KindAbsent), and every other error keeps its code.
pub(super) fn scan_xact(xact: Xact) -> Result<super::super::XactCutoverScan> {
    use super::super::XactCutoverScan;
    let XactContent { v, coordinator, outcome, writes, .. } = read_content(xact)?;
    if writes.iter().any(|(kind, _)| kind.is_none()) {
        if outcome == XactOutcome::Void {
            return Err(invalid("A Void decision requires all its share kinds"));
        }
        return Ok(XactCutoverScan::KindAbsent { coordinator, v });
    }
    Ok(XactCutoverScan::Decision { coordinator, v })
}

pub(super) fn held(held: Held) -> Result<ShardRecord> {
    if held.v.checked_add(1).is_none_or(|decision| held.terminal_at <= decision) {
        return Err(invalid("A Held terminal slot follows the coordinator's decision slot"));
    }
    Ok(ShardRecord::Held {
        v: held.v, coordinator: ShardId(held.coordinator), coordinator_epoch: held.coordinator_epoch,
        transaction: transaction(held.transaction)?, terminal_at: held.terminal_at,
        terminal_time: Timestamp(held.terminal_time.ok_or_else(|| invalid("A Held names its granted terminal time"))?),
        hold: held.hold.map(HoldSpec::try_from).transpose()?,
    })
}

pub(super) fn copy(copy: XactCopy) -> Result<ShardRecord> {
    let kind = match copy.copy.ok_or_else(|| invalid("A cross-shard copy is an xact, a refuse or a void"))? {
        WireCopy::Xact(share) => CopyKind::Xact { sections: read_sections(&share.share, share.sections)?, share: share.share },
        WireCopy::Refuse(_) => CopyKind::Refuse,
        WireCopy::Void(_) => CopyKind::Void,
    };
    Ok(ShardRecord::Copy { v: copy.v, kind })
}

pub(super) fn placed(record: Place) -> Result<ShardRecord> {
    if record.places.is_empty() {
        return Err(invalid("A placement names at least one place"));
    }
    Ok(ShardRecord::Place {
        places: record.places.into_iter().map(place).collect::<Result<_>>()?,
        shard: ShardId(record.shard), epoch: record.epoch, seat: record.seat,
    })
}

fn wire_flushed_giver(giver: &FlushedGiver) -> WireFlushedGiver {
    WireFlushedGiver {
        shard: giver.shard.0, places: giver.places.iter().map(wire_place_range).collect(),
        space: giver.root.name.space.bytes().to_vec(), sequence: giver.root.name.seq,
        digest: giver.root.digest.to_vec(), frontier: giver.frontier.0, through: giver.through.0,
    }
}

fn flushed_givers(wire: Vec<WireFlushedGiver>) -> Result<Vec<FlushedGiver>> {
    if wire.is_empty() || wire.windows(2).any(|pair| pair[0].shard >= pair[1].shard) {
        return Err(invalid("A flushed handoff requires distinct givers in shard order"));
    }
    wire.into_iter().map(|giver| {
        let places: Vec<_> = giver.places.into_iter().map(place).collect::<Result<_>>()?;
        if places.is_empty() || places.iter().any(|place| place.cell_bounds().is_none()) {
            return Err(invalid("A flushed giver must name at least one cell range"));
        }
        let root = ObjectRef {
            name: ObjectName {
                space: ObjectSpace::from_bytes(giver.space.try_into().map_err(|_| invalid("A flushed root space has 32 bytes"))?),
                seq: giver.sequence,
            },
            digest: giver.digest.try_into().map_err(|_| invalid("A flushed root digest has 32 bytes"))?,
        };
        Ok(FlushedGiver { shard: ShardId(giver.shard), places, root, frontier: Version(giver.frontier), through: Lsn(giver.through) })
    }).collect()
}

pub(super) fn flushed_place(record: FlushedPlace) -> Result<ShardRecord> {
    let placement = record.placement.ok_or_else(|| invalid("A flushed Place requires its placement"))?;
    if placement.seat.is_some() || placement.places.is_empty() {
        return Err(invalid("A flushed Place moves cells to an existing seat"));
    }
    let places: Vec<_> = placement.places.into_iter().map(place).collect::<Result<_>>()?;
    if places.iter().any(|place| place.cell_bounds().is_none()) {
        return Err(invalid("A flushed Place can move only cell ranges"));
    }
    let shard = ShardId(placement.shard);
    let givers = flushed_givers(record.givers)?;
    if givers.iter().any(|giver| giver.shard == shard) {
        return Err(invalid("A flushed Place cannot give cells to their current owner"));
    }
    Ok(ShardRecord::FlushedPlace { places, shard, epoch: placement.epoch, givers })
}

pub(super) fn adopted_roots(record: AdoptedRoots) -> Result<ShardRecord> {
    let givers = flushed_givers(record.givers)?;
    if record.place == 0 || givers.iter().any(|giver| giver.frontier.0 >= record.place) {
        return Err(invalid("An Adopted names the Place above each flushed giver root"));
    }
    Ok(ShardRecord::AdoptedRoots { place: record.place, givers })
}

pub(super) fn adopted(adopted: Adopted) -> Result<ShardRecord> {
    if adopted.root.is_none() && adopted.giver_cover.is_some() {
        return Err(invalid("A final giver cover requires a merge root"));
    }
    Ok(ShardRecord::Adopted {
        place: adopted.place, from: ShardId(adopted.from),
        giver_cover: adopted.giver_cover.map(Framed::try_from).transpose()?,
        root: adopted.root.map(|root| root.try_into().map_err(|_| invalid("An adopted root digest has 32 bytes"))).transpose()?,
        tail: match adopted.tail.ok_or_else(|| invalid("An adoption carries its tail"))? {
            WireAdoptedTail::Reference(range) if range.first <= range.last =>
                AdoptedTail::Reference { first: range.first, last: range.last },
            WireAdoptedTail::Reference(_) => return Err(invalid("An adopted tail ends before it starts")),
            WireAdoptedTail::Copied(copied) => AdoptedTail::Copied(copied.frames),
            WireAdoptedTail::Lost(_) => AdoptedTail::Lost,
        },
    })
}

pub(super) fn adoption(adoption: Adoption) -> ShardRecord {
    ShardRecord::Adoption { place: adoption.place, shard: ShardId(adoption.shard) }
}

pub(super) fn reservation(reservation: Reservation) -> Result<ShardRecord> {
    if reservation.sequence == 0 {
        return Err(invalid("A reservation turn has a sequence above 0"));
    }
    let event = match reservation.event.ok_or_else(|| invalid("A reservation record must contain an event"))? {
        WireReservation::Reserved(reserved) => ReservationEvent::Reserved {
            principal: reserved.principal.try_into().map_err(|_| invalid("A reservation's principal has 32 bytes"))?,
            requirement: Requirement::decode(&reserved.requirement).map_err(|_| invalid("A reservation requires a canonical R68 requirement"))?,
            lapse: reserved.lapse,
            footprint: reserved.footprint,
        },
        WireReservation::Ended(_) => ReservationEvent::Ended,
        WireReservation::Lapsed(_) => ReservationEvent::Lapsed,
        WireReservation::Redeemed(redeemed) => {
            let turn = redeemed.turn.ok_or_else(|| invalid("A redemption carries its granted turn"))?;
            if redeemed.lease_micros == 0 { return Err(invalid("A redemption grants a positive lease")); }
            ReservationEvent::Redeemed {
                principal: turn.principal.try_into().map_err(|_| invalid("A reservation's principal has 32 bytes"))?,
                requirement: Requirement::decode(&turn.requirement).map_err(|_| invalid("A redemption requires a canonical R68 requirement"))?,
                lapse: turn.lapse, footprint: turn.footprint, predecessor: redeemed.predecessor,
                attempt: redeemed.attempt.try_into().map_err(|_| invalid("A redemption's attempt has 32 bytes"))?,
                lease_micros: redeemed.lease_micros,
            }
        }
    };
    Ok(ShardRecord::Reservation { sequence: reservation.sequence, event })
}

pub(super) fn prepare(prepare: Prepare) -> Result<ShardRecord> {
    let capacity = prepare.capacity.filter(|&capacity| prepare.shard != 0 && prepare.shard < capacity)
        .ok_or_else(|| invalid("A Prepare requires a capacity that includes its receiver"))?;
    Ok(ShardRecord::Prepare { shard: ShardId(prepare.shard), database: uuid(&prepare.database)?, capacity })
}

pub(super) fn stream(stream: ShardDatabase) -> Result<ShardRecord> {
    Ok(ShardRecord::Stream { shard: ShardId(stream.shard), database: uuid(&stream.database)? })
}

pub(super) fn mark(mark: Mark) -> Result<ShardRecord> {
    let grants: Vec<MarkGrant> = mark.last_grant.into_iter()
        .map(|grant| MarkGrant { shard: ShardId(grant.shard), version: grant.version, owed: grant.owed.map(ShardId) }).collect();
    if grants.iter().any(|grant| grant.version > mark.w) {
        return Err(invalid("A Mark lists no grant above the version it was written at"));
    }
    let issued: Vec<MarkIssued> = mark.issued.into_iter().map(|issued| MarkIssued { shard: ShardId(issued.shard), version: issued.version }).collect();
    let named: std::collections::BTreeSet<ShardId> = issued.iter().map(|issued| issued.shard).collect();
    if named.len() != issued.len() || named.contains(&ShardId::HOME) {
        return Err(invalid("A Mark names each shard's issued bound once, and none of home's"));
    }
    let fold: [u8; 32] = mark.fold.as_slice().try_into().map_err(|_| invalid("A Mark carries the 32-byte digest of its fold"))?;
    Ok(ShardRecord::Mark {
        w: mark.w, lease_v: mark.lease_v, lease_t: mark.lease_t, lease_r: mark.lease_r,
        last_grant: if mark.full { LastGrant::Full(grants) } else { LastGrant::Delta(grants) },
        issued, home_epoch: mark.home_epoch, fold, time_floor: mark.time_floor, tenure_from: mark.tenure_from,
    })
}

pub(super) fn lease(lease: Lease) -> Result<ShardRecord> {
    let issued: Vec<MarkIssued> = lease.issued.into_iter()
        .map(|bound| MarkIssued { shard: ShardId(bound.shard), version: bound.version }).collect();
    let named: std::collections::BTreeSet<ShardId> = issued.iter().map(|issued| issued.shard).collect();
    if named.len() != issued.len() || issued.iter().any(|bound| bound.shard == ShardId::HOME
        || bound.shard.0 == u32::MAX)
    {
        return Err(invalid("A Lease lists each owner's issued bound once"));
    }
    if lease.lease_v == 0 || lease.home_epoch == 0 || lease.tenure_from.is_some_and(|from| from == 0 || from > lease.lease_v) {
        return Err(invalid("A Lease names an epoch and a nonempty version bound covering its tenure start"));
    }
    Ok(ShardRecord::Lease {
        lease_v: lease.lease_v, lease_t: lease.lease_t, lease_r: lease.lease_r, issued,
        home_epoch: lease.home_epoch, tenure_from: lease.tenure_from,
    })
}

fn uuid(bytes: &[u8]) -> Result<uuid::Uuid> {
    uuid::Uuid::from_slice(bytes).map_err(|err| invalid(err.to_string()))
}

#[cfg(test)]
mod tests {
    use super::*;

    /// The Mark as every writer before R79 encoded it: tags 1 to 7, no home epoch and no fold.
    #[derive(Message)]
    struct MarkBeforeFold {
        #[prost(uint64, tag = "1")]
        w: u64,
        #[prost(uint64, tag = "2")]
        lease_v: u64,
        #[prost(int64, tag = "3")]
        lease_t: i64,
        #[prost(bool, tag = "4")]
        full: bool,
        #[prost(message, repeated, tag = "5")]
        last_grant: Vec<WireMarkGrant>,
        #[prost(uint64, tag = "6")]
        lease_r: u64,
    }

    fn record(issued: Vec<MarkIssued>) -> ShardRecord {
        ShardRecord::Mark { tenure_from: None,
            w: 41, lease_v: 100, lease_t: 150, lease_r: 12,
            last_grant: LastGrant::Full(vec![MarkGrant { shard: ShardId(1), version: 9, owed: Some(ShardId(2)) }]), issued,
            home_epoch: 3, fold: [5; 32], time_floor: None,
        }
    }

    /// R79 §3.1, §8: a Mark carries its home epoch and its fold's digest, and round-trips them; a Mark without a 32-byte fold,
    /// as every writer before R79 encoded one, is refused (no placed database predates R79, so none is ever read).
    #[test]
    fn a_mark_carries_its_home_epoch_and_fold_and_one_without_a_fold_is_refused() {
        let Ok(Kind::Mark(mark)) = encode(&record(Vec::new())) else { panic!("a Mark encodes as a Mark") };
        assert_eq!(super::mark(Mark::decode(mark.encode_to_vec().as_slice()).unwrap()).unwrap(), record(Vec::new()));
        let before = MarkBeforeFold {
            w: 41, lease_v: 100, lease_t: 150, full: true, lease_r: 12,
            last_grant: vec![WireMarkGrant { shard: 1, version: 9, owed: Some(2) }],
        };
        assert!(super::mark(Mark::decode(before.encode_to_vec().as_slice()).unwrap()).is_err(), "no fold, no Mark");
        let mut short = Mark::decode(mark.encode_to_vec().as_slice()).unwrap();
        short.fold.pop();
        assert!(super::mark(short).is_err(), "a fold of 31 bytes");
    }

    #[test]
    fn mark_time_floor_is_additive_and_keeps_a_zero_timestamp() {
        let old = record(Vec::new());
        let Ok(Kind::Mark(mut wire)) = encode(&old) else { panic!("a Mark encodes as a Mark") };
        let old_bytes = wire.encode_to_vec();
        assert_eq!(super::mark(Mark::decode(old_bytes.as_slice()).unwrap()).unwrap(), old);

        wire.time_floor = Some(0);
        let new_bytes = wire.encode_to_vec();
        assert_eq!(new_bytes.strip_prefix(old_bytes.as_slice()), Some([0x50, 0].as_slice()));
        let new = super::mark(Mark::decode(new_bytes.as_slice()).unwrap()).unwrap();
        assert!(matches!(new, ShardRecord::Mark { time_floor: Some(0), .. }));
        let Ok(Kind::Mark(encoded)) = encode(&new) else { panic!("a Mark encodes as a Mark") };
        assert_eq!(encoded.encode_to_vec(), new_bytes);
    }

    /// SHARD-v2 R60 §1 F1: the issued bounds round-trip, and a Mark naming a shard twice, or home, is refused.
    #[test]
    fn issued_bounds_round_trip_and_a_shard_named_twice_or_home_is_refused() {
        let raised = record(vec![MarkIssued { shard: ShardId(1), version: 400 }, MarkIssued { shard: ShardId(3), version: 900 }]);
        let Ok(Kind::Mark(mark)) = encode(&raised) else { panic!("a Mark encodes as a Mark") };
        assert_eq!(super::mark(Mark::decode(mark.encode_to_vec().as_slice()).unwrap()).unwrap(), raised);
        for refused in [
            vec![MarkIssued { shard: ShardId(1), version: 400 }, MarkIssued { shard: ShardId(1), version: 500 }],
            vec![MarkIssued { shard: ShardId::HOME, version: 400 }],
        ] {
            let Ok(Kind::Mark(mark)) = encode(&record(refused)) else { panic!("a Mark encodes as a Mark") };
            assert!(super::mark(Mark::decode(mark.encode_to_vec().as_slice()).unwrap()).is_err());
        }
    }

    #[test]
    fn lease_round_trips_its_bounds_without_a_fold() {
        use crate::log_record::Record;
        let lease = Record::Shard(ShardRecord::Lease {
            lease_v: 80, lease_t: 90, lease_r: 10, home_epoch: 3, tenure_from: Some(51),
            issued: vec![MarkIssued { shard: ShardId(1), version: 52 }],
        });
        let bytes = lease.encode().unwrap();
        assert_eq!(Record::decode(&bytes).unwrap(), lease);
        let invalid = Lease {
            lease_v: 50, lease_t: 90, lease_r: 10, home_epoch: 3, tenure_from: Some(51), issued: vec![],
        };
        assert!(super::lease(invalid).is_err());
    }

    /// R79 §3.2: an owner segment round-trips, and one of home, under no epoch, at position 0, or with a short id or digest is
    /// refused.
    #[test]
    fn an_owner_segment_round_trips_and_a_malformed_one_is_refused() {
        let registered = ShardRecord::OwnerSegment { shard: ShardId(2), epoch: 3, segment: [5; 16], genesis_digest: [6; 32], base_lsn: 40 };
        let Ok(Kind::OwnerSegment(wire)) = encode(&registered) else { panic!("an owner segment encodes as one") };
        assert_eq!(super::owner_segment(OwnerSegment::decode(wire.encode_to_vec().as_slice()).unwrap()).unwrap(), registered);
        let refused = |shard, epoch, segment: Vec<u8>, digest: Vec<u8>, base_lsn| {
            super::owner_segment(OwnerSegment { shard, epoch, segment, genesis_digest: digest, base_lsn }).is_err()
        };
        assert!(refused(0, 3, vec![5; 16], vec![6; 32], 40), "home's segments are not indexed");
        assert!(refused(2, 0, vec![5; 16], vec![6; 32], 40), "an owner's epoch is never 0");
        assert!(refused(2, 3, vec![5; 16], vec![6; 32], 0), "no segment starts at position 0");
        assert!(refused(2, 3, vec![5; 15], vec![6; 32], 40), "a segment id is 16 bytes");
        assert!(refused(2, 3, vec![5; 16], vec![6; 31], 40), "a genesis digest is 32 bytes");
    }
}

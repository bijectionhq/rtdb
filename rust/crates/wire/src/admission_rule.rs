//! Verified admission wire rules for [`crate::admission`].
//!
//! Decides proof-variant requirements for proved vs development-rule origins and exact fixed-width byte extraction.
//! Mounted by Verus area `wire_rules`.

#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// Wire discriminant of `rtdb.admission.v1.Proof::Proved`.
#[cfg_attr(verus_keep_ghost, verus_verify)]
pub const PROOF_PROVED: i32 = 1;
/// Wire discriminant of `rtdb.admission.v1.Proof::Named`.
#[cfg_attr(verus_keep_ghost, verus_verify)]
pub const PROOF_NAMED: i32 = 2;

/// Which authority arm a recorded admission carries.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
// lean-link: wire_permit
pub enum AuthorityArm {
    ConfiguredGrant,
    ChainMember,
    DevelopmentRule,
}

/// Which wire proof level an actor carries.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub enum ActorProof {
    Proved,
    Named,
}

#[cfg(verus_keep_ghost)]
verus! {

pub open spec fn proof_wire_spec(actor_proof: ActorProof) -> i32 {
    match actor_proof {
        ActorProof::Proved => PROOF_PROVED,
        ActorProof::Named => PROOF_NAMED,
    }
}

// lean-link: wire_permit = RTDB.Trust.WirePermit.proofFits
pub open spec fn authority_admits_spec(arm: AuthorityArm, wire_proof: int, is_local: bool) -> bool {
    match arm {
        AuthorityArm::ConfiguredGrant => wire_proof == 1,
        AuthorityArm::ChainMember => wire_proof == 1,
        AuthorityArm::DevelopmentRule => wire_proof == 2 && is_local,
    }
}

// lean-link: wire_permit = RTDB.Trust.WirePermit.authorityFrame
pub open spec fn read_authority_spec(arm: AuthorityArm, number: int, is_local: bool, width: nat) -> bool {
    authority_admits_spec(arm, number, is_local) && width == 32
}

// lean-link: wire_permit = RTDB.Trust.WirePermit.positionFrame
pub open spec fn read_position_spec(source: nat, incarnation: nat, version: Option<u64>) -> bool {
    version is Some && source == 32 && incarnation == 16
}

}

/// Wire discriminant for `actor_proof`.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == proof_wire_spec(actor_proof)))]
pub fn proof_wire_number(actor_proof: ActorProof) -> i32 {
    match actor_proof {
        ActorProof::Proved => PROOF_PROVED,
        ActorProof::Named => PROOF_NAMED,
    }
}

/// Whether `wire_proof` is the proved actor arm (`PROOF_PROVED`).
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> wire_proof == PROOF_PROVED))]
pub fn is_proved_wire(wire_proof: i32) -> bool {
    wire_proof == PROOF_PROVED
}

/// Unspecified and unrecognized numbers carry no proof.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out == if wire_proof == PROOF_PROVED { Some(ActorProof::Proved) }
        else if wire_proof == PROOF_NAMED { Some(ActorProof::Named) }
        else { None },
))]
pub fn read_proof(wire_proof: i32) -> Option<ActorProof> {
    if is_proved_wire(wire_proof) {
        Some(ActorProof::Proved)
    } else if wire_proof == PROOF_NAMED {
        Some(ActorProof::Named)
    } else {
        None
    }
}

/// Whether `wire_proof` and `is_local` satisfy the admission requirements of `arm`.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == authority_admits_spec(arm, wire_proof as int, is_local)))]
pub fn authority_admits(arm: AuthorityArm, wire_proof: i32, is_local: bool) -> bool {
    match arm {
        AuthorityArm::ConfiguredGrant | AuthorityArm::ChainMember => wire_proof == PROOF_PROVED,
        AuthorityArm::DevelopmentRule => wire_proof == PROOF_NAMED && is_local,
    }
}

/// The wire image retains every byte, including leading and trailing zeros.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out@ == id@))]
pub fn identifier_bytes<const N: usize>(id: &[u8; N]) -> &[u8] {
    id.as_slice()
}

/// A route accepts only its complete identifier. A prefix cannot select it.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> (requested@ =~= bound@)))]
pub fn identifies<const N: usize>(requested: &[u8], bound: &[u8; N]) -> bool {
    requested == identifier_bytes(bound)
}

/// A mismatch gives the caller the complete bound identifier to use on reissue.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out is Ok <==> (requested@ =~= bound@),
    out matches Err(redirect) ==> redirect == bound,
))]
pub fn route_identifier<const N: usize>(requested: &[u8], bound: [u8; N]) -> Result<(), [u8; N]> {
    if identifies(requested, &bound) { Ok(()) } else { Err(bound) }
}

/// Copies `bytes` into a fixed-size array iff `bytes.len() == N`.
#[allow(clippy::indexing_slicing, reason = "Verus proves every index in bounds.")]
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    match out {
        Some(arr) => bytes@.len() == N && arr@ == bytes@,
        None => bytes@.len() != N,
    },
))]
pub fn exact_bytes<const N: usize>(bytes: &[u8]) -> Option<[u8; N]> {
    if bytes.len() != N {
        return None;
    }
    let mut arr = [0u8; N];
    let mut i = 0usize;
    #[cfg_attr(verus_keep_ghost, verus_spec(
        invariant
            i <= N,
            bytes@.len() == N,
            forall|j: int| 0 <= j < i ==> arr@[j] == bytes@[j],
        decreases N - i,
    ))]
    while i < N {
        arr[i] = bytes[i];
        i += 1;
    }
    #[cfg(verus_keep_ghost)]
    proof! { assert(arr@ =~= bytes@); }
    Some(arr)
}

/// The actor proof and the authority oneof travel in separate protobuf messages.
#[derive(Clone, Copy)]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(crate) struct AuthorityForm<'a> {
    pub arm: AuthorityArm,
    pub proof: i32,
    pub identifier: &'a [u8],
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out.arm == arm,
    out.identifier@ == identifier@,
    out.proof == if arm is DevelopmentRule { PROOF_NAMED } else { PROOF_PROVED },
))]
pub(crate) fn authority_form(arm: AuthorityArm, identifier: &[u8; 32]) -> AuthorityForm<'_> {
    let level = match arm {
        AuthorityArm::ConfiguredGrant | AuthorityArm::ChainMember => ActorProof::Proved,
        AuthorityArm::DevelopmentRule => ActorProof::Named,
    };
    AuthorityForm { arm, proof: proof_wire_number(level), identifier: identifier.as_slice() }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out is Some <==> read_authority_spec(form.arm, form.proof as int, is_local, form.identifier@.len()),
    out matches Some(pair) ==> pair.0 == form.arm && pair.1@ == form.identifier@,
))]
pub(crate) fn read_authority(form: AuthorityForm<'_>, is_local: bool) -> Option<(AuthorityArm, [u8; 32])> {
    if !authority_admits(form.arm, form.proof, is_local) {
        return None;
    }
    Some((form.arm, exact_bytes(form.identifier)?))
}

/// The four fields carried by the authority position in a write admission.
#[derive(Clone, Copy)]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(crate) struct PositionForm<'a> {
    pub epoch: u64,
    pub source: &'a [u8],
    pub incarnation: &'a [u8],
    pub version: Option<u64>,
}

/// Complete coordinates, before the domain checks the epoch and both identities for zero.
#[derive(Clone, Copy)]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(crate) struct PositionFields {
    pub epoch: u64,
    pub source: [u8; 32],
    pub incarnation: [u8; 16],
    pub version: u64,
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out.epoch == epoch,
    out.source@ == source@,
    out.incarnation@ == incarnation@,
    out.version == Some(version),
))]
pub(crate) fn position_form<'a>(
    epoch: u64, source: &'a [u8; 32], incarnation: &'a [u8; 16], version: u64,
) -> PositionForm<'a> {
    PositionForm { epoch, source: source.as_slice(), incarnation: incarnation.as_slice(), version: Some(version) }
}

/// A lost version must be refused even when the stream can start at zero.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out is Some <==> read_position_spec(form.source@.len(), form.incarnation@.len(), form.version),
    out matches Some(fields) ==> fields.epoch == form.epoch && fields.source@ == form.source@
        && fields.incarnation@ == form.incarnation@ && Some(fields.version) == form.version,
))]
pub(crate) fn read_position(form: PositionForm<'_>) -> Option<PositionFields> {
    let version = form.version?;
    let source = exact_bytes::<32>(form.source)?;
    let incarnation = exact_bytes::<16>(form.incarnation)?;
    Some(PositionFields { epoch: form.epoch, source, incarnation, version })
}

#[derive(Clone, Copy)]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
// lean-link: wire_evidence
pub enum LimitClass {
    Unknown,
    PageBytes,
    Other,
}

#[cfg(verus_keep_ghost)]
verus! {
// lean-link: wire_evidence = RTDB.Read.WireEvidence.ordinaryBound
pub open spec fn ordinary_bound(kind: LimitClass, coordinate: bool) -> bool {
    match kind {
        LimitClass::Unknown => false,
        LimitClass::PageBytes => !coordinate,
        LimitClass::Other => !coordinate,
    }
}
}

/// Only a positive page byte ceiling can explain why a feed item did not fit.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub enum DeliveryLimit<T> {
    UnknownClass,
    Ordinary,
    NonPage,
    MissingBytes,
    Bytes(T, u64),
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out is UnknownClass <==> class is Unknown,
        (out is Ordinary) == ordinary_bound(class, item is Some),
        out is Ordinary <==> !(class is Unknown) && item is None,
        out is NonPage <==> class is Other && item is Some,
        out is MissingBytes <==> class is PageBytes && item is Some && (limit is None || limit == Some(0u64)),
        out is Bytes <==> class is PageBytes && item is Some && limit is Some && limit != Some(0u64),
        out matches DeliveryLimit::Bytes(value, n) ==> item == Some(value) && limit == Some(n) && n > 0,
))]
pub fn delivery_limit<T>(class: LimitClass, item: Option<T>, limit: Option<u64>) -> DeliveryLimit<T> {
    let page = match class {
        LimitClass::Unknown => return DeliveryLimit::UnknownClass,
        LimitClass::PageBytes => true,
        LimitClass::Other => false,
    };
    let value = match item {
        None => return DeliveryLimit::Ordinary,
        Some(value) => value,
    };
    if !page {
        return DeliveryLimit::NonPage;
    }
    match limit {
        None | Some(0) => DeliveryLimit::MissingBytes,
        Some(n) => DeliveryLimit::Bytes(value, n),
    }
}

/// A recipe and a contributor page are evidence even without recorded answer bytes.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (0 < answer || 0 < recipe || contributors),
))]
// lean-link: wire_evidence = RTDB.Read.WireEvidence.reusable
pub fn has_record(answer: usize, recipe: usize, contributors: bool) -> bool {
    answer != 0 || recipe != 0 || contributors
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (!unwitnessed || !recorded),
))]
// lean-link: wire_evidence = RTDB.Read.WireEvidence.permitted
pub fn permits_record(unwitnessed: bool, recorded: bool) -> bool {
    !(unwitnessed && recorded)
}

/// The dependency arm in a read footprint, before validating its contents.
#[derive(Clone, Copy)]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
// lean-link: wire_evidence
pub enum FootprintEvidence {
    Derived,
    PlaceWide,
    Unwitnessed,
}

/// Only an explicit unwitnessed marker agrees with an unwitnessed request.
/// Absence carries no such marker and leaves validation of required fields to the reader.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (unwitnessed == (dependency == Some(FootprintEvidence::Unwitnessed))),
))]
// lean-link: wire_evidence = RTDB.Read.WireEvidence.footprintPermitted
pub fn permits_footprint(unwitnessed: bool, dependency: Option<FootprintEvidence>) -> bool {
    match dependency {
        Some(FootprintEvidence::Unwitnessed) => unwitnessed,
        None | Some(FootprintEvidence::Derived) | Some(FootprintEvidence::PlaceWide) => !unwitnessed,
    }
}

/// The complete coordinate of the indivisible item that exceeded the transport ceiling.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub enum Delivery {
    Row { database: [u8; 16], position: u64, time_micros: i64, event_key: [u8; 32], interest: u64 },
    Cell { database: [u8; 16], head_version: u64, source_id: u64, source_sequence: u64 },
}

#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub enum Malformed {
    UnknownClass,
    NonPage,
    MissingBytes,
    MissingPosition,
    InvalidCommit,
    InvalidEvent,
    InvalidDatabase,
}

/// Genesis has no event. For later positions, report a missing event before a missing time.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out == Err(Malformed::InvalidCommit) <==> position == 0 || (event is Some && time is None),
        out == Err(Malformed::InvalidEvent) <==> position > 0 && match event {
            None => true,
            Some((bytes, _)) => time is Some && bytes@.len() != 32,
        },
        out is Ok <==> position > 0 && time is Some && match event {
            None => false,
            Some((bytes, _)) => bytes@.len() == 32,
        },
        out matches Ok(item) ==> match item {
            Delivery::Row { database: db, position: at, time_micros, event_key, interest } =>
                db == database && at == position && time == Some(time_micros) && match event {
                    None => false,
                    Some((bytes, id)) => event_key@ == bytes@ && interest == id,
                },
            Delivery::Cell { .. } => false,
        },
))]
pub fn row_delivery(
    database: [u8; 16], position: u64, time: Option<i64>, event: Option<(&[u8], u64)>,
) -> Result<Delivery, Malformed> {
    if position == 0 {
        return Err(Malformed::InvalidCommit);
    }
    let (bytes, interest) = match event {
        Some(pair) => pair,
        None => return Err(Malformed::InvalidEvent),
    };
    let time_micros = match time {
        Some(t) => t,
        None => return Err(Malformed::InvalidCommit),
    };
    match exact_bytes::<32>(bytes) {
        Some(event_key) => Ok(Delivery::Row { database, position, time_micros, event_key, interest }),
        None => Err(Malformed::InvalidEvent),
    }
}

/// A Cell item names its head and source independently, even when either is zero.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out == Err(Malformed::InvalidDatabase) <==> bytes@.len() != 16,
        out is Ok <==> bytes@.len() == 16,
        out matches Ok(item) ==> match item {
            Delivery::Row { .. } => false,
            Delivery::Cell { database, head_version: head, source_id: id, source_sequence: sequence } =>
                database@ == bytes@ && head == head_version && id == source_id && sequence == source_sequence,
        },
))]
pub fn cell_delivery(
    bytes: &[u8], head_version: u64, source_id: u64, source_sequence: u64,
) -> Result<Delivery, Malformed> {
    match exact_bytes::<16>(bytes) {
        Some(database) => Ok(Delivery::Cell { database, head_version, source_id, source_sequence }),
        None => Err(Malformed::InvalidDatabase),
    }
}

/// Only the exact feature followed by '=' introduces a revision set.
/// Even an empty payload belongs to the revision parser, which must refuse it.
#[allow(clippy::indexing_slicing, reason = "The name extends past the feature before indexing the separator.")]
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    (out is Some) <==> (name@.len() > feature@.len()
        && name@.take(feature@.len() as int) == feature@
        && name@[feature@.len() as int] == 61),
    out matches Some(offset) ==> offset == feature@.len() + 1 && offset <= name@.len(),
))]
pub(crate) fn revision_offset(name: &[u8], feature: &[u8]) -> Option<usize> {
    if name.len() <= feature.len() || !name.starts_with(feature) {
        return None;
    }
    #[cfg(verus_keep_ghost)]
    proof! { assert(name@.take(feature@.len() as int) =~= feature@); }
    if name[feature.len()] == b'=' { Some(feature.len() + 1) } else { None }
}

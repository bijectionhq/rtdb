//! The messages of `rtdb.shard.v1` and the shard runtime's own types, each into the other. A record travels as the log
//! record's own wire bytes and a section list as the history entry's, so a frame is the bytes the shard appends.

use std::{collections::{BTreeMap, BTreeSet}, num::NonZeroU64, time::Duration};

use logkeeper_contract::Lsn;
use rtdb_format::log_record::{Record, shard::{HolderSlots, PlaceRange, ShardId}};
use rtdb_value::object::{ObjectName, ObjectRef, ObjectSpace};
use rtdb_value::schema::Schema;
use rtdb_history::Entry;
use rtdb_tx::{system_time::{TimeReq, TimeRefusal}, time_window::{TimeWindow, WindowFit}};
use rtdb_value::{coord::{Version, WriterEpoch}, error::{Anomaly, ReservationLimit, ReservationStock, ReservationStockExhaustion, Result}, timestamp::Timestamp};
use rtdb_wire::shard::v1 as pb;
use rtdb_shard::{
    AskEraseTurn, AwaitEraseTurn, EraseDeferred, EraseGrant, ErasePlan, EraseTicket, EraseTurn, EraseTurnAnswer, EraseXactAsk, FrozenErase,
    reservation::{AfterConflict, Check, Footprint, Grant, InvalidDescriptor, Refusal, Requirement, Rival, Standing, Ticket, Turn},
    AppendTerms, Ask, BatchGranted, Report, ReserveAsk, SubmitAnswer, TurnCheckAsk, CommittedFrame, FenceGrant, Forwarded, FrameBatch, GlobalRecord, GrantAsk, Granted, Owing, ReadLeaseGrant, Registration, ShardFrame,
    ShardGrant, ShardRoot, StagingWork, StreamRound, XactAsk, XactEnd,
};

use crate::errors::{MALFORMED, RETIRED_GRANT_ASK_FIELD};

fn malformed(what: &str) -> Anomaly { Anomaly::from_code(MALFORMED, format!("A shard peer message names no valid {what}")) }

pub fn versions(from: &[Version]) -> Vec<u64> { from.iter().map(|version| version.0).collect() }

pub fn versions_from(from: &[u64]) -> Vec<Version> { from.iter().map(|version| Version(*version)).collect() }

fn record_bytes(record: &Record) -> Result<Vec<u8>> { record.encode() }

fn sections_bytes(sections: &Entry) -> Result<Vec<u8>> { Schema::encode(sections) }

fn sections_from(bytes: &[u8]) -> Result<Entry> { <Entry as Schema>::try_decode(bytes) }

fn place_range(range: &PlaceRange) -> pb::PlaceRange {
    match range {
        PlaceRange::Home => pb::PlaceRange { home: true, start: Vec::new(), end: None, cell_start: Vec::new(), cell_end: None },
        PlaceRange::Prefixes { start, end } => pb::PlaceRange {
            home: false, start: start.to_vec(), end: end.map(|end| end.to_vec()), cell_start: Vec::new(), cell_end: None,
        },
        PlaceRange::Cells { start, end } => pb::PlaceRange {
            home: false, start: Vec::new(), end: None, cell_start: start.to_vec(), cell_end: end.map(|end| end.to_vec()),
        },
    }
}

fn prefix(bytes: &[u8]) -> Result<[u8; 4]> { <[u8; 4]>::try_from(bytes).map_err(|_| malformed("place prefix")) }

fn cell(bytes: &[u8]) -> Result<[u8; 8]> { <[u8; 8]>::try_from(bytes).map_err(|_| malformed("place cell")) }

fn place_range_from(wire: &pb::PlaceRange) -> Result<PlaceRange> {
    if wire.home {
        return Ok(PlaceRange::Home);
    }
    if !wire.cell_start.is_empty() {
        if !wire.start.is_empty() || wire.end.is_some() {
            return Err(malformed("place range naming both prefixes and cells"));
        }
        let end = wire.cell_end.as_deref().map(cell).transpose()?;
        return Ok(PlaceRange::Cells { start: cell(&wire.cell_start)?, end });
    }
    let end = wire.end.as_deref().map(prefix).transpose()?;
    Ok(PlaceRange::Prefixes { start: prefix(&wire.start)?, end })
}

/// A shard's root as the root of roots lists it, for `PublishShardRoot`.
pub fn shard_root(root: &ShardRoot) -> pb::ShardRoot {
    pb::ShardRoot {
        shard: root.shard.0,
        places: root.places.iter().map(place_range).collect(),
        root: Some(pb::PageRef { space: root.root.name.space.bytes().to_vec(), seq: root.root.name.seq, digest: root.root.digest.to_vec() }),
        frontier: root.frontier.0,
        through: root.through.0,
    }
}

pub fn shard_root_from(wire: &pb::ShardRoot) -> Result<ShardRoot> {
    let page = wire.root.as_ref().ok_or_else(|| malformed("root page"))?;
    let space = <[u8; 32]>::try_from(page.space.as_slice()).map_err(|_| malformed("root space"))?;
    let digest = <[u8; 32]>::try_from(page.digest.as_slice()).map_err(|_| malformed("root digest"))?;
    Ok(ShardRoot {
        shard: ShardId(wire.shard),
        places: wire.places.iter().map(place_range_from).collect::<Result<_>>()?,
        root: ObjectRef { name: ObjectName { space: ObjectSpace::from_bytes(space), seq: page.seq }, digest },
        frontier: Version(wire.frontier),
        through: rtdb_value::coord::Lsn(wire.through),
    })
}

pub fn ask(ask: &Ask) -> pb::Ask {
    let time = match ask.time {
        TimeReq::Observed(observed) => pb::ask::Time::Observed(observed),
        TimeReq::Hint { hint, observed } => pb::ask::Time::Hint(pb::Hint { hint, observed }),
    };
    pb::Ask {
        floor: ask.floor.0, time: Some(time), global: ask.global,
        not_before: ask.window.not_before.map(|time| time.0), before: ask.window.before.map(|time| time.0),
    }
}

pub fn ask_from(wire: &pb::Ask) -> Result<Ask> {
    let time = match wire.time.as_ref().ok_or_else(|| malformed("time request"))? {
        pb::ask::Time::Observed(observed) => TimeReq::Observed(*observed),
        pb::ask::Time::Hint(hint) => TimeReq::Hint { hint: hint.hint, observed: hint.observed },
    };
    let window = TimeWindow { not_before: wire.not_before.map(Timestamp), before: wire.before.map(Timestamp) };
    Ok(Ask { floor: Timestamp(wire.floor), time, window, global: wire.global })
}

/// Both Grant and GrantBatch carry their GrantAsk at field 2.
/// Return retired-field refusals as anomalies for the reply, and malformed protobuf as a decode failure.
pub(crate) fn decode_grant_request<M: prost::Message + Default>(frame: &[u8]) -> std::result::Result<Result<M>, tonic::Status> {
    use prost::encoding::{DecodeContext, WireType, decode_key, decode_varint, skip_field};

    let malformed = |error: prost::DecodeError| tonic::Status::invalid_argument(error.to_string());
    let mut fields = frame;
    while !fields.is_empty() {
        let (tag, wire) = decode_key(&mut fields).map_err(malformed)?;
        if tag != 2 || wire != WireType::LengthDelimited {
            skip_field(wire, tag, &mut fields, DecodeContext::default()).map_err(malformed)?;
            continue;
        }
        let length = usize::try_from(decode_varint(&mut fields).map_err(malformed)?)
            .map_err(|_| tonic::Status::invalid_argument("Invalid GrantAsk length"))?;
        let (mut ask, rest) = fields.split_at_checked(length)
            .ok_or_else(|| tonic::Status::invalid_argument("Truncated GrantAsk"))?;
        fields = rest;
        while !ask.is_empty() {
            let (tag, wire) = decode_key(&mut ask).map_err(malformed)?;
            if tag == 13 {
                return Ok(Err(Anomaly::from_code(RETIRED_GRANT_ASK_FIELD, "GrantAsk.adopt_place is retired")));
            }
            skip_field(wire, tag, &mut ask, DecodeContext::default()).map_err(malformed)?;
        }
    }
    M::decode(frame).map(Ok).map_err(malformed)
}

pub fn grant_ask(ask_: &GrantAsk) -> pb::GrantAsk {
    pb::GrantAsk {
        shard: ask_.shard.0, epoch: ask_.epoch, home_epoch: ask_.home_epoch.0, globals_through: ask_.globals_through.0,
        applied_through: ask_.applied_through.0, vector_seen: ask_.vector_seen, asks: ask_.asks.iter().map(ask).collect(),
    }
}

pub fn grant_ask_from(wire: &pb::GrantAsk) -> Result<GrantAsk> {
    Ok(GrantAsk {
        shard: ShardId(wire.shard), epoch: wire.epoch, home_epoch: WriterEpoch(wire.home_epoch),
        globals_through: Version(wire.globals_through), applied_through: Version(wire.applied_through), vector_seen: wire.vector_seen,
        asks: wire.asks.iter().map(ask_from).collect::<Result<_>>()?,
    })
}

pub fn xact_ask(ask_: &XactAsk) -> pb::XactAsk {
    pb::XactAsk {
        shard: ask_.shard.0, epoch: ask_.epoch, home_epoch: ask_.home_epoch.0, globals_through: ask_.globals_through.0,
        applied_through: ask_.applied_through.0, vector_seen: ask_.vector_seen, ask: Some(ask(&ask_.ask)), joined: ask_.joined.iter().map(ask).collect(),
        transaction: ask_.transaction.to_vec(),
        participants: ask_.participants.iter().map(|shard| shard.0).collect(),
        guards: ask_.guards.iter().map(|shard| shard.0).collect(),
        scoped: ask_.scoped.as_ref().map(scoped_ask),
        erase_turn: None,
        span: ask_.span.map(|grant| pb::SpanAsk { principal: grant.principal.to_vec(), ticket: grant.ticket }),
    }
}

/// SHARD-v2 §5.1 K5, additive: a scoped erase's grant ask.
fn scoped_ask(scoped: &rtdb_shard::ScopedAsk) -> pb::ScopedAsk {
    pb::ScopedAsk {
        units: scoped.scope.digests().map(|unit| unit.to_vec()).collect(),
        plan: scoped.scope.plan.to_vec(),
        issuer: scoped.scope.resolves.map(|(issuer, _)| issuer.to_vec()),
        position: scoped.scope.resolves.map(|(_, position)| position),
        places: scoped.places.iter().map(|place| match place {
            rtdb_value::id::Place::Home => Vec::new(),
            rtdb_value::id::Place::At(prefix) => prefix.to_vec(),
        }).collect(),
        anchors: scoped.scope.units.iter().map(|unit| unit.cell_number()).collect::<BTreeSet<_>>().into_iter().collect(),
        unit_cells: scoped.scope.units.iter().map(|unit| unit.cell_number()).collect(),
        freeze_attempt: None, since: None,
    }
}

fn scoped_ask_from(wire: &pb::ScopedAsk) -> Result<rtdb_shard::ScopedAsk> {
    use rtdb_value::unit_digest::{UnitAnchorKey, UnitDigest};
    let mut seen = BTreeSet::new();
    if wire.units.is_empty() || wire.units.len() != wire.unit_cells.len()
        || wire.anchors.iter().copied().collect::<BTreeSet<_>>() != wire.unit_cells.iter().copied().collect()
    {
        return Err(malformed("scoped unit cells"));
    }
    let digest = |bytes: &Vec<u8>| -> Result<[u8; 32]> { bytes.as_slice().try_into().map_err(|_| malformed("scoped unit or plan")) };
    let resolves = match (&wire.issuer, wire.position) {
        (None, None) => None,
        (Some(issuer), Some(position)) => Some((issuer.as_slice().try_into().map_err(|_| malformed("scoped issuer"))?, position)),
        _ => return Err(malformed("scoped family erase")),
    };
    Ok(rtdb_shard::ScopedAsk {
        scope: rtdb_format::log_record::shard::ScopedErase {
            units: wire.units.iter().zip(&wire.unit_cells).map(|(unit, &cell)| {
                let unit = digest(unit)?;
                if !seen.insert(unit) { return Err(malformed("duplicate scoped unit")); }
                Ok(UnitAnchorKey::from_parts(cell, UnitDigest(unit)))
            }).collect::<Result<_>>()?,
            plan: digest(&wire.plan)?,
            resolves,
        },
        places: wire.places.iter().map(|place| match place.len() {
            0 => Ok(rtdb_value::id::Place::Home),
            4 => Ok(rtdb_value::id::Place::At(place.as_slice().try_into().expect("four bytes"))),
            _ => Err(malformed("scoped place")),
        }).collect::<Result<_>>()?,
    })
}

pub fn xact_ask_from(wire: &pb::XactAsk) -> Result<XactAsk> {
    let transaction: [u8; 32] = wire.transaction.as_slice().try_into().map_err(|_| malformed("transaction id"))?;
    let span = wire.span.as_ref().map(|span| -> Result<_> {
        if span.ticket == 0 {
            return Err(malformed("SPAN ticket"));
        }
        let principal = span.principal.as_slice().try_into().map_err(|_| malformed("SPAN principal"))?;
        Ok(rtdb_tx::transact::SpanGrant { principal, ticket: span.ticket })
    }).transpose()?;
    Ok(XactAsk {
        shard: ShardId(wire.shard), epoch: wire.epoch, home_epoch: WriterEpoch(wire.home_epoch),
        globals_through: Version(wire.globals_through), applied_through: Version(wire.applied_through), vector_seen: wire.vector_seen,
        ask: ask_from(wire.ask.as_ref().ok_or_else(|| malformed("ask"))?)?,
        joined: wire.joined.iter().map(ask_from).collect::<Result<_>>()?, transaction,
        participants: wire.participants.iter().map(|shard| ShardId(*shard)).collect::<BTreeSet<_>>(),
        guards: wire.guards.iter().map(|&shard| ShardId(shard)).collect(),
        scoped: wire.scoped.as_ref().map(scoped_ask_from).transpose()?,
        span,
    })
}

pub fn ask_erase_turn(key: Option<pb::Call>, ask: AskEraseTurn) -> pb::AskEraseTurnRequest {
    pb::AskEraseTurnRequest {
        key, plan: ask.run.plan.to_vec(), shard: ask.run.coordinator.0, epoch: ask.coordinator_epoch, home_epoch: ask.home_epoch.0,
        units: ask.units.into_iter().map(|unit| pb::EraseUnit { digest: unit.digest().0.to_vec(), cell: unit.cell_number() }).collect(),
        places_hint: ask.places_hint.into_iter().map(|place| match place {
            rtdb_value::id::Place::Home => Vec::new(),
            rtdb_value::id::Place::At(prefix) => prefix.to_vec(),
        }).collect(),
        participants: ask.participants.into_iter().map(|shard| shard.0).collect(),
        holds: ask.holds,
    }
}

pub fn ask_erase_turn_from(wire: pb::AskEraseTurnRequest) -> Result<AskEraseTurn> {
    use rtdb_value::{id::Place, unit_digest::{UnitAnchorKey, UnitDigest}};
    let mut seen = BTreeSet::new();
    if wire.units.is_empty() {
        return Err(malformed("erase units"));
    }
    let units = wire.units.into_iter().map(|unit| {
        let digest: [u8; 32] = unit.digest.as_slice().try_into().map_err(|_| malformed("erase unit digest"))?;
        if !seen.insert(digest) {
            return Err(malformed("duplicate erase unit"));
        }
        Ok(UnitAnchorKey::from_parts(unit.cell, UnitDigest(digest)))
    }).collect::<Result<_>>()?;
    Ok(AskEraseTurn {
        run: erase_plan(wire.shard, &wire.plan)?, coordinator_epoch: wire.epoch, home_epoch: WriterEpoch(wire.home_epoch), units,
        places_hint: wire.places_hint.into_iter().map(|hint| match hint.len() {
            0 => Ok(Place::Home),
            4 => Ok(Place::At(hint.as_slice().try_into().expect("four bytes"))),
            _ => Err(malformed("erase place hint")),
        }).collect::<Result<_>>()?,
        participants: wire.participants.into_iter().map(ShardId).collect(),
        holds: wire.holds,
    })
}

fn erase_plan(shard: u32, plan: &[u8]) -> Result<ErasePlan> {
    Ok(ErasePlan { coordinator: ShardId(shard), plan: plan.try_into().map_err(|_| malformed("erase plan"))? })
}

fn erase_ticket(ticket: EraseTicket) -> pb::EraseTicket {
    pb::EraseTicket { home_epoch: ticket.home_epoch.0, seq: ticket.seq }
}

fn erase_ticket_from(wire: pb::EraseTicket) -> Result<EraseTicket> {
    if wire.seq == 0 {
        return Err(malformed("erase ticket sequence"));
    }
    Ok(EraseTicket { home_epoch: WriterEpoch(wire.home_epoch), seq: wire.seq })
}

pub fn await_erase_turn(ask: AwaitEraseTurn) -> pb::AwaitEraseTurnRequest {
    pb::AwaitEraseTurnRequest {
        plan: ask.run.plan.to_vec(), shard: ask.run.coordinator.0, epoch: ask.coordinator_epoch,
        ticket: Some(erase_ticket(ask.ticket)), k_seen: ask.k_seen,
    }
}

pub fn await_erase_turn_from(wire: pb::AwaitEraseTurnRequest) -> Result<AwaitEraseTurn> {
    Ok(AwaitEraseTurn {
        run: erase_plan(wire.shard, &wire.plan)?, coordinator_epoch: wire.epoch,
        ticket: erase_ticket_from(wire.ticket.ok_or_else(|| malformed("erase ticket"))?)?, k_seen: wire.k_seen,
    })
}

pub fn erase_turn_answer(answer: EraseTurnAnswer) -> pb::EraseTurnReply {
    use pb::erase_turn_reply::State;
    let state = match answer {
        EraseTurnAnswer::Turn(turn) => State::Turn(pb::EraseTurn { ticket: Some(erase_ticket(turn.ticket)), k: turn.k }),
        EraseTurnAnswer::Parked(ticket) => State::Parked(erase_ticket(ticket)),
        EraseTurnAnswer::Granted(ticket) => State::Granted(erase_ticket(ticket)),
        EraseTurnAnswer::AskAgain => State::AskAgain(pb::Empty {}),
    };
    pb::EraseTurnReply { state: Some(state), error: None }
}

pub fn erase_turn_answer_from(reply: pb::EraseTurnReply) -> Result<EraseTurnAnswer> {
    use pb::erase_turn_reply::State;
    Ok(match reply.state.ok_or_else(|| malformed("erase turn state"))? {
        State::Turn(turn) if turn.k != 0 => EraseTurnAnswer::Turn(EraseTurn {
            ticket: erase_ticket_from(turn.ticket.ok_or_else(|| malformed("erase turn ticket"))?)?, k: turn.k,
        }),
        State::Turn(_) => return Err(malformed("turn number")),
        State::Parked(ticket) => EraseTurnAnswer::Parked(erase_ticket_from(ticket)?),
        State::Granted(ticket) => EraseTurnAnswer::Granted(erase_ticket_from(ticket)?),
        State::AskAgain(_) => EraseTurnAnswer::AskAgain,
    })
}

fn erase_turn(turn: EraseTurn) -> pb::EraseTurn {
    pb::EraseTurn { ticket: Some(erase_ticket(turn.ticket)), k: turn.k }
}

fn erase_turn_from(wire: pb::EraseTurn) -> Result<EraseTurn> {
    if wire.k == 0 { return Err(malformed("turn number")); }
    let ticket = erase_ticket_from(wire.ticket.ok_or_else(|| malformed("erase ticket"))?)?;
    Ok(EraseTurn { ticket, k: wire.k })
}

pub fn erase_xact_ask(ask: &EraseXactAsk) -> pb::XactAsk {
    let mut wire = xact_ask(&ask.xact);
    wire.erase_turn = Some(pb::EraseXactTurn {
        turn: Some(erase_turn(ask.turn)), plan: ask.run.plan.to_vec(),
        units: ask.units.iter().map(|unit| pb::EraseUnit { digest: unit.digest().0.to_vec(), cell: unit.cell_number() }).collect(),
        holds: ask.holds,
    });
    if let (Some(scope), Some(frozen)) = (&mut wire.scoped, ask.frozen) {
        scope.freeze_attempt = Some(pb::FreezeAttempt {
            coordinator: frozen.attempt.coordinator.0, epoch: frozen.attempt.epoch, h: frozen.attempt.h,
        });
        scope.since = Some(frozen.since.0);
    }
    wire
}

pub fn erase_xact_ask_from(wire: &pb::XactAsk) -> Result<EraseXactAsk> {
    use rtdb_format::log_record::shard::FreezeAttempt;
    use rtdb_value::unit_digest::{UnitAnchorKey, UnitDigest};
    let auth = wire.erase_turn.as_ref().ok_or_else(|| malformed("erase turn"))?;
    let turn = erase_turn_from(auth.turn.clone().ok_or_else(|| malformed("erase turn"))?)?;
    let frozen = wire.scoped.as_ref().map(|scope| {
        let attempt = scope.freeze_attempt.as_ref().ok_or_else(|| malformed("freeze attempt"))?;
        let since = scope.since.ok_or_else(|| malformed("freeze time"))?;
        Ok::<_, Anomaly>(FrozenErase {
            attempt: FreezeAttempt { coordinator: ShardId(attempt.coordinator), epoch: attempt.epoch, h: attempt.h },
            since: Timestamp(since),
        })
    }).transpose()?;
    Ok(EraseXactAsk {
        xact: xact_ask_from(wire)?, run: erase_plan(wire.shard, &auth.plan)?, turn, frozen, holds: auth.holds,
        units: auth.units.iter().map(|unit| {
            let digest: [u8; 32] = unit.digest.as_slice().try_into().map_err(|_| malformed("erase unit digest"))?;
            Ok(UnitAnchorKey::from_parts(unit.cell, UnitDigest(digest)))
        }).collect::<Result<_>>()?,
    })
}

pub fn erase_grant(reply: Option<EraseGrant>) -> Result<pb::GrantReply> {
    use pb::erase_grant_deferred::State;
    match reply {
        None => Ok(pb::GrantReply::default()),
        Some(EraseGrant::Framed(frames)) => Ok(pb::GrantReply { granted: Some(granted(&frames)?), ..pb::GrantReply::default() }),
        Some(EraseGrant::Deferred { disposition, joined }) => {
            let state = match disposition {
                EraseDeferred::Current(EraseTurnAnswer::Turn(turn)) => State::Turn(erase_turn(turn)),
                EraseDeferred::Current(EraseTurnAnswer::Parked(ticket)) => State::Parked(erase_ticket(ticket)),
                EraseDeferred::Refreeze(turn) => State::Refreeze(erase_turn(turn)),
                EraseDeferred::Current(EraseTurnAnswer::AskAgain) => State::AskAgain(pb::Empty {}),
                EraseDeferred::Current(EraseTurnAnswer::Granted(ticket)) => State::GrantOpen(erase_ticket(ticket)),
            };
            Ok(pb::GrantReply {
                granted: Some(granted(&joined)?), erase: Some(pb::EraseGrantDeferred { state: Some(state) }), error: None,
            })
        }
    }
}

pub fn erase_grant_from(wire: pb::GrantReply) -> Result<Option<EraseGrant>> {
    use pb::erase_grant_deferred::State;
    let frames = wire.granted.as_ref().map(granted_from).transpose()?;
    Ok(match (wire.erase, frames) {
        (None, None) => None,
        (None, Some(frames)) => Some(EraseGrant::Framed(frames)),
        (Some(deferred), Some(joined)) => {
            let disposition = match deferred.state.ok_or_else(|| malformed("deferred erase grant"))? {
                State::Turn(turn) => EraseDeferred::Current(EraseTurnAnswer::Turn(erase_turn_from(turn)?)),
                State::Parked(ticket) => EraseDeferred::Current(EraseTurnAnswer::Parked(erase_ticket_from(ticket)?)),
                State::Refreeze(turn) => EraseDeferred::Refreeze(erase_turn_from(turn)?),
                State::AskAgain(_) => EraseDeferred::Current(EraseTurnAnswer::AskAgain),
                State::GrantOpen(ticket) => EraseDeferred::Current(EraseTurnAnswer::Granted(erase_ticket_from(ticket)?)),
            };
            Some(EraseGrant::Deferred { disposition, joined })
        }
        (Some(_), None) => return Err(malformed("joined erase grant")),
    })
}

fn time_refusal(refusal: TimeRefusal) -> pb::TimeRefusal {
    use pb::time_refusal::Kind;
    match refusal {
        TimeRefusal::NotAfterPredecessor { predecessor } => {
            pb::TimeRefusal { kind: Kind::NotAfterPredecessor as i32, predecessor }
        }
        TimeRefusal::LeadsTooFar => pb::TimeRefusal { kind: Kind::LeadsTooFar as i32, predecessor: 0 },
        TimeRefusal::Exhausted => pb::TimeRefusal { kind: Kind::Exhausted as i32, predecessor: 0 },
    }
}

fn time_refusal_from(wire: &pb::TimeRefusal) -> Result<TimeRefusal> {
    use pb::time_refusal::Kind;
    match Kind::try_from(wire.kind).map_err(|_| malformed("time refusal"))? {
        Kind::NotAfterPredecessor => Ok(TimeRefusal::NotAfterPredecessor { predecessor: wire.predecessor }),
        Kind::LeadsTooFar => Ok(TimeRefusal::LeadsTooFar),
        Kind::Exhausted => Ok(TimeRefusal::Exhausted),
        Kind::Unspecified => Err(malformed("time refusal")),
    }
}

fn grant(grant: &ShardGrant) -> pb::Grant {
    let time = match grant.time {
        Ok(time) => pb::grant::Time::Granted(time.0),
        Err(refusal) => pb::grant::Time::Refused(time_refusal(refusal)),
    };
    use pb::grant::FenceEnrollment;
    let fence_enrollment = match grant.fence_enrollment {
        FenceGrant::Pending => None,
        FenceGrant::Unavailable => Some(FenceEnrollment::FenceRegistersUnavailable(pb::Empty {})),
        FenceGrant::FoldedAt(vf) => Some(FenceEnrollment::Vf(vf.get())),
    };
    pb::Grant {
        version: grant.version.0, terminal: grant.terminal.map(|version| version.0), time: Some(time),
        commit_ts: grant.commit_ts.0, witnessed_lo: grant.witnessed_lo.0, shard: grant.shard.0, epoch: grant.epoch,
        home_epoch: grant.home_epoch.0, fit: window_fit(grant.fit) as i32, fence_enrollment,
    }
}

fn window_fit(fit: WindowFit) -> pb::WindowFit {
    match fit {
        WindowFit::Inside => pb::WindowFit::Unspecified,
        WindowFit::Early => pb::WindowFit::Early,
        WindowFit::Late => pb::WindowFit::Late,
    }
}

fn window_fit_from(wire: i32) -> Result<WindowFit> {
    match pb::WindowFit::try_from(wire).map_err(|_| malformed("window fit"))? {
        pb::WindowFit::Unspecified => Ok(WindowFit::Inside),
        pb::WindowFit::Early => Ok(WindowFit::Early),
        pb::WindowFit::Late => Ok(WindowFit::Late),
    }
}

fn grant_from(wire: &pb::Grant) -> Result<ShardGrant> {
    let time = match wire.time.as_ref().ok_or_else(|| malformed("granted time"))? {
        pb::grant::Time::Granted(time) => Ok(Timestamp(*time)),
        pb::grant::Time::Refused(refusal) => Err(time_refusal_from(refusal)?),
    };
    use pb::grant::FenceEnrollment;
    let fence_enrollment = match &wire.fence_enrollment {
        None | Some(FenceEnrollment::Vf(0)) => FenceGrant::Pending,
        Some(FenceEnrollment::FenceRegistersUnavailable(_)) => FenceGrant::Unavailable,
        Some(FenceEnrollment::Vf(vf)) => FenceGrant::FoldedAt(NonZeroU64::new(*vf).ok_or_else(|| malformed("fence enrollment version"))?),
    };
    Ok(ShardGrant {
        version: Version(wire.version), terminal: wire.terminal.map(Version), time, fit: window_fit_from(wire.fit)?,
        commit_ts: Timestamp(wire.commit_ts),
        witnessed_lo: Timestamp(wire.witnessed_lo), shard: ShardId(wire.shard), epoch: wire.epoch,
        home_epoch: WriterEpoch(wire.home_epoch), fence_enrollment,
    })
}

fn global(global: &GlobalRecord) -> Result<pb::GlobalRecord> {
    Ok(pb::GlobalRecord { version: global.version.0, record: record_bytes(&global.record)?, sections: sections_bytes(&global.sections)? })
}

fn global_from(wire: &pb::GlobalRecord) -> Result<GlobalRecord> {
    Ok(GlobalRecord { version: Version(wire.version), record: Record::decode(&wire.record)?, sections: sections_from(&wire.sections)? })
}

pub fn committed(frame: &CommittedFrame) -> Result<pb::CommittedFrame> {
    Ok(pb::CommittedFrame {
        version: frame.version.0, lsn: frame.lsn.0, record: record_bytes(&frame.record)?, sections: sections_bytes(&frame.sections)?,
    })
}

pub fn committed_from(wire: &pb::CommittedFrame) -> Result<CommittedFrame> {
    Ok(CommittedFrame {
        version: Version(wire.version), lsn: Lsn(wire.lsn), record: Record::decode(&wire.record)?,
        sections: sections_from(&wire.sections)?,
    })
}

pub fn committed_all(frames: &[CommittedFrame]) -> Result<Vec<pb::CommittedFrame>> { frames.iter().map(committed).collect() }

pub fn committed_all_from(frames: &[pb::CommittedFrame]) -> Result<Vec<CommittedFrame>> { frames.iter().map(committed_from).collect() }

pub fn granted(granted: &Granted) -> Result<pb::Granted> {
    Ok(pb::Granted {
        grants: granted.grants.iter().map(grant).collect(),
        globals: granted.globals.iter().map(global).collect::<Result<_>>()?,
        stream: committed_all(&granted.stream)?,
        erased_through: granted.erased_through.map(|version| version.0),
        vector: granted.vector.as_ref().map(|vector| pb::GrantVector {
            home_epoch: vector.home_epoch.0, from: vector.from, to: vector.to, top: vector.top.0,
            changed: vector.changed.iter().map(|(shard, grant)| pb::ShardGrant {
                shard: shard.0, last_grant: grant.0,
            }).collect(),
            time_floor: vector.time_floor.map(|floor| floor.0),
        }),
        holders: granted.holders.iter().map(|(shard, slots)| pb::XactHolderSlots {
            shard: shard.0, held_at: slots.held_at.0, terminal_at: slots.terminal_at.0,
        }).collect(),
    })
}

pub fn granted_from(wire: &pb::Granted) -> Result<Granted> {
    Ok(Granted {
        grants: wire.grants.iter().map(grant_from).collect::<Result<_>>()?,
        globals: wire.globals.iter().map(global_from).collect::<Result<_>>()?,
        stream: committed_all_from(&wire.stream)?,
        erased_through: wire.erased_through.map(Version),
        vector: wire.vector.as_ref().map(|vector| rtdb_shard::GrantVector {
            home_epoch: WriterEpoch(vector.home_epoch), from: vector.from, to: vector.to, top: Version(vector.top),
            changed: vector.changed.iter().map(|grant| (ShardId(grant.shard), Version(grant.last_grant))).collect(),
            time_floor: vector.time_floor.map(Timestamp),
        }),
        holders: holders_from(&wire.holders, wire.grants.last())?,
    })
}

/// The holder slots of a framed decision's reply (R87 X1-S, X.37.1): each holder named once, never the deciding shard, its slots
/// around the decision `v` the reply's last grant names. A reply that grants no framed decision carries none.
fn holders_from(wire: &[pb::XactHolderSlots], decision: Option<&pb::Grant>) -> Result<BTreeMap<ShardId, HolderSlots>> {
    let mut holders = BTreeMap::new();
    if wire.is_empty() {
        return Ok(holders);
    }
    let decision = decision.filter(|grant| grant.terminal.is_some()).ok_or_else(|| malformed("framed decision for its holder slots"))?;
    for holder in wire {
        let slots = HolderSlots { held_at: Version(holder.held_at), terminal_at: Version(holder.terminal_at) };
        if holder.shard == decision.shard || !slots.around(decision.version)
            || holders.insert(ShardId(holder.shard), slots).is_some()
        {
            return Err(malformed("holder slots"));
        }
    }
    Ok(holders)
}

/// R87 X.37.5: a coordinator's undecided grants, its V9′ answer, for the wire.
pub fn undecided_grants_to(coordinator: ShardId, grants: &[rtdb_shard::UndecidedGrant]) -> pb::UndecidedGrantsRequest {
    pb::UndecidedGrantsRequest {
        coordinator: coordinator.0,
        grants: grants.iter().map(|grant| pb::UndecidedGrant {
            v: grant.v.0,
            holders: grant.holders.iter().map(|(shard, slots)| pb::XactHolderSlots {
                shard: shard.0, held_at: slots.held_at.0, terminal_at: slots.terminal_at.0,
            }).collect(),
        }).collect(),
    }
}

/// R87 X.37.5: a coordinator's undecided grants from the wire: each decision listed once, each holder named once, never the
/// coordinator, at slots around its decision `v`.
pub fn undecided_grants_from(wire: &pb::UndecidedGrantsRequest) -> Result<(ShardId, Vec<rtdb_shard::UndecidedGrant>)> {
    let coordinator = ShardId(wire.coordinator);
    let mut seen = BTreeSet::new();
    let grants = wire.grants.iter().map(|grant| {
        let v = Version(grant.v);
        if !seen.insert(v) {
            return Err(malformed("undecided grant"));
        }
        let mut holders = BTreeMap::new();
        for holder in &grant.holders {
            let slots = HolderSlots { held_at: Version(holder.held_at), terminal_at: Version(holder.terminal_at) };
            if holder.shard == coordinator.0 || !slots.around(grant.v) || holders.insert(ShardId(holder.shard), slots).is_some() {
                return Err(malformed("undecided grant holder slots"));
            }
        }
        Ok(rtdb_shard::UndecidedGrant { v, holders })
    }).collect::<Result<_>>()?;
    Ok((coordinator, grants))
}

pub fn forwarded(forwarded: &Forwarded) -> Result<pb::ForwardedReply> {
    Ok(pb::ForwardedReply {
        frames: committed_all(&forwarded.frames)?,
        globals: forwarded.globals.iter().map(global).collect::<Result<_>>()?,
        error: None,
    })
}

pub fn forwarded_from(wire: &pb::ForwardedReply) -> Result<Forwarded> {
    Ok(Forwarded {
        frames: committed_all_from(&wire.frames)?,
        globals: wire.globals.iter().map(global_from).collect::<Result<_>>()?,
    })
}

fn frame(frame: &ShardFrame) -> Result<pb::Frame> {
    Ok(pb::Frame {
        version: frame.version.0, record: record_bytes(&frame.record)?, sections: sections_bytes(&frame.sections)?,
        time: frame.time.map(|time| time.0),
    })
}

/// A frame from the wire carries no automatic-expiry delta: only the deciding owner's own append stages one, in process
/// (SHARD-v2 R69), and a participant publishes its copy's delta as it folds the copy.
fn frame_from(wire: &pb::Frame) -> Result<ShardFrame> {
    Ok(ShardFrame::record(Version(wire.version), Record::decode(&wire.record)?).with_sections(sections_from(&wire.sections)?)
        .with_time(wire.time.map(rtdb_value::timestamp::Timestamp)))
}

pub fn batch(batch: &FrameBatch) -> Result<pb::FrameBatch> {
    Ok(pb::FrameBatch {
        shard: batch.shard.0, epoch: batch.epoch, home_epoch: batch.home_epoch.0,
        frames: batch.frames.iter().map(frame).collect::<Result<_>>()?, released: versions(&batch.released),
        admit_before: batch.terms.admit_before.map(|time| time.0),
    })
}

pub fn batch_from(wire: &pb::FrameBatch) -> Result<FrameBatch> {
    Ok(FrameBatch {
        shard: ShardId(wire.shard), epoch: wire.epoch, home_epoch: WriterEpoch(wire.home_epoch),
        frames: wire.frames.iter().map(frame_from).collect::<Result<_>>()?, released: versions_from(&wire.released),
        terms: AppendTerms { admit_before: wire.admit_before.map(Timestamp) },
    })
}

pub fn batches(batches: &[FrameBatch]) -> Result<Vec<pb::FrameBatch>> { batches.iter().map(batch).collect() }

pub fn batches_from(batches: &[pb::FrameBatch]) -> Result<Vec<FrameBatch>> { batches.iter().map(batch_from).collect() }

pub fn report(report: &Report) -> Result<pb::Report> {
    use pb::report::Body;
    let body = match report {
        Report::Landed { frames, released } => {
            Body::Landed(pb::LandedReport { frames: committed_all(frames)?, released: versions(released) })
        }
        Report::Refused(batch_) => Body::Refused(batch(batch_)?),
        Report::Release(list) => Body::Release(pb::Versions { versions: versions(list) }),
        Report::Lost(list) => Body::Lost(pb::Versions { versions: versions(list) }),
        Report::Remail(list) => Body::Remail(pb::Batches { batches: batches(list)? }),
        Report::LostMail(list) => Body::LostMail(pb::Batches { batches: batches(list)? }),
    };
    Ok(pb::Report { body: Some(body) })
}

pub fn report_from(wire: &pb::Report) -> Result<Report> {
    use pb::report::Body;
    Ok(match wire.body.as_ref().ok_or_else(|| malformed("report"))? {
        Body::Landed(landed) => Report::Landed { frames: committed_all_from(&landed.frames)?, released: versions_from(&landed.released) },
        Body::Refused(refused) => Report::Refused(batch_from(refused)?),
        Body::Release(list) => Report::Release(versions_from(&list.versions)),
        Body::Lost(list) => Report::Lost(versions_from(&list.versions)),
        Body::Remail(list) => Report::Remail(batches_from(&list.batches)?),
        Body::LostMail(list) => Report::LostMail(batches_from(&list.batches)?),
    })
}

pub fn reports(list: &[Report]) -> Result<Vec<pb::Report>> { list.iter().map(report).collect() }

pub fn reports_from(list: &[pb::Report]) -> Result<Vec<Report>> { list.iter().map(report_from).collect() }

pub fn batch_granted(answer: &BatchGranted) -> Result<pb::GrantBatchReply> {
    Ok(pb::GrantBatchReply {
        granted: answer.granted.as_ref().map(granted).transpose()?, mail: batches(&answer.mail)?,
        lost_floor: answer.lost_floor.map(|floor| floor.0), error: None,
    })
}

pub fn batch_granted_from(wire: &pb::GrantBatchReply) -> Result<BatchGranted> {
    Ok(BatchGranted {
        granted: wire.granted.as_ref().map(granted_from).transpose()?, mail: batches_from(&wire.mail)?,
        lost_floor: wire.lost_floor.map(Version),
    })
}

pub fn submit_answer(answer: &SubmitAnswer) -> Result<pb::SubmitBatchReply> {
    Ok(pb::SubmitBatchReply { mail: batches(&answer.mail)?, lost_floor: answer.lost_floor.map(|floor| floor.0), error: None })
}

pub fn submit_answer_from(wire: &pb::SubmitBatchReply) -> Result<SubmitAnswer> {
    Ok(SubmitAnswer { mail: batches_from(&wire.mail)?, lost_floor: wire.lost_floor.map(Version) })
}

pub fn round(round: StreamRound) -> pb::StreamRoundReply { pb::StreamRoundReply { head: round.head.map(|head| head.0), error: None } }

pub fn registration(registration: Registration) -> pb::RegisterReply {
    let ttl_nanos = u64::try_from(registration.ttl.as_nanos()).unwrap_or(u64::MAX);
    pb::RegisterReply { id: registration.id, ttl_nanos, error: None }
}

pub fn registration_from(wire: &pb::RegisterReply) -> Registration {
    let ttl = if wire.ttl_nanos == u64::MAX { Duration::MAX } else { Duration::from_nanos(wire.ttl_nanos) };
    Registration { id: wire.id, ttl }
}

pub fn read_lease(grant: ReadLeaseGrant) -> pb::ReadLeaseReply {
    let ttl_nanos = u64::try_from(grant.ttl.as_nanos()).unwrap_or(u64::MAX);
    pb::ReadLeaseReply { id: grant.id, ttl_nanos, error: None }
}

pub fn read_lease_from(wire: &pb::ReadLeaseReply) -> ReadLeaseGrant {
    ReadLeaseGrant { id: wire.id, ttl: Duration::from_nanos(wire.ttl_nanos) }
}

pub fn end(end: XactEnd) -> pb::XactEndReply {
    use pb::xact_end_reply::End;
    let end = match end {
        XactEnd::Commit => End::Commit,
        XactEnd::Refuse => End::Refuse,
        XactEnd::Void => End::Void,
    };
    pb::XactEndReply { end: end as i32, error: None }
}

pub fn end_from(wire: &pb::XactEndReply) -> Result<XactEnd> {
    use pb::xact_end_reply::End;
    match End::try_from(wire.end).map_err(|_| malformed("transaction end"))? {
        End::Commit => Ok(XactEnd::Commit),
        End::Refuse => Ok(XactEnd::Refuse),
        End::Void => Ok(XactEnd::Void),
        End::Unspecified => Err(malformed("transaction end")),
    }
}

pub fn owed(owing: Owing) -> pb::OwedReply { pb::OwedReply { owes: owing.owes, lost_floor: owing.lost_floor.map(|floor| floor.0), error: None } }

pub fn owed_from(wire: &pb::OwedReply) -> Owing { Owing { owes: wire.owes, lost_floor: wire.lost_floor.map(Version) } }

fn array<const N: usize>(bytes: &[u8], what: &str) -> Result<[u8; N]> { bytes.try_into().map_err(|_| malformed(what)) }

/// The number a typed [`Refusal`] travels as in a reserve request whose conflict left no footprint. A restore's or a
/// succession's refusal (SHARD-v2 R60) judges a ticket or a conflict, never why a conflict has no footprint: it has no number.
fn refusal_number(refusal: Refusal) -> Result<u32> {
    Ok(match refusal {
        Refusal::Disabled => 1,
        Refusal::EmptyFootprint => 2,
        Refusal::InvalidFootprint => 3,
        Refusal::StockExhausted(exhausted) => match (exhausted.stock, exhausted.limit) {
            (ReservationStock::Count, ReservationLimit::Tier) => 4,
            (ReservationStock::Count, ReservationLimit::HolderLabel) => 7,
            (ReservationStock::LeaseTime, ReservationLimit::Tier) => 8,
            (ReservationStock::LeaseTime, ReservationLimit::HolderLabel) => 9,
        },
        Refusal::SequenceExhausted => 10,
        Refusal::InvalidTicket => 5,
        Refusal::Expired => 6,
        Refusal::Restored { .. } | Refusal::Succeeded(_) => return Err(malformed("a footprint refusal")),
    })
}

fn refusal_from(number: u32) -> Result<Refusal> {
    Ok(match number {
        1 => Refusal::Disabled,
        2 => Refusal::EmptyFootprint,
        3 => Refusal::InvalidFootprint,
        4 => Refusal::StockExhausted(ReservationStockExhaustion { stock: ReservationStock::Count, limit: ReservationLimit::Tier }),
        7 => Refusal::StockExhausted(ReservationStockExhaustion { stock: ReservationStock::Count, limit: ReservationLimit::HolderLabel }),
        8 => Refusal::StockExhausted(ReservationStockExhaustion { stock: ReservationStock::LeaseTime, limit: ReservationLimit::Tier }),
        9 => Refusal::StockExhausted(ReservationStockExhaustion { stock: ReservationStock::LeaseTime, limit: ReservationLimit::HolderLabel }),
        10 => Refusal::SequenceExhausted,
        5 => Refusal::InvalidTicket,
        6 => Refusal::Expired,
        _ => return Err(malformed("reservation refusal")),
    })
}

pub fn ticket(ticket: &Ticket) -> pb::TurnTicket {
    pb::TurnTicket { database: ticket.database().to_vec(), sequence: ticket.sequence(), lapse: ticket.lapse().0 }
}

pub fn ticket_from(wire: &pb::TurnTicket) -> Result<Ticket> {
    Ok(Ticket::new(array(&wire.database, "ticket database")?, wire.sequence, Timestamp(wire.lapse)))
}

fn wire_sets(sets: &[rtdb_value::reservation::TokenSet]) -> Vec<pb::TokenSet> {
    sets.iter().map(|set| pb::TokenSet { tokens: set.tokens().iter().map(|token| token.to_vec()).collect() }).collect()
}

fn wire_requirement(requirement: &Requirement) -> pb::ReservationRequirement {
    use pb::reservation_requirement::{Clauses, Form, Public};

    let form = match requirement {
        Requirement::Public => Form::Public(Public {}),
        Requirement::Clauses(_) => Form::Clauses(Clauses { sets: wire_sets(requirement.sets()) }),
    };
    pb::ReservationRequirement { form: Some(form) }
}

fn requirement_from(wire: Option<&pb::ReservationRequirement>) -> Result<Requirement> {
    use pb::reservation_requirement::Form;

    match wire.and_then(|requirement| requirement.form.as_ref()) {
        Some(Form::Public(_)) => Ok(Requirement::Public),
        Some(Form::Clauses(clauses)) => Ok(Requirement::clauses(&clauses.sets, |set| &set.tokens)?),
        None => Err(InvalidDescriptor.into()),
    }
}

/// A reserve ask as a request (SHARD-v2 R40): the conflict evidence, with its footprint as the typed layer's canonical bytes.
pub fn reserve_request(ask: &ReserveAsk) -> Result<pb::ReserveRequest> {
    use pb::reserve_request::Footprint as Held;
    let conflict = &ask.conflict;
    let footprint = match conflict.footprint() {
        Ok(held) => Held::Held(Footprint::encode_all(held).map_err(|_| malformed("reservation footprint"))?),
        Err(refusal) => Held::Refusal(refusal_number(refusal)?),
    };
    Ok(pb::ReserveRequest {
        database: conflict.database().to_vec(), principal: conflict.principal().to_vec(), incarnation: conflict.incarnation(),
        footprint: Some(footprint), requirement: Some(wire_requirement(&ask.requirement)), now: ask.now.0, deadline: ask.deadline.0,
        predecessor: conflict.deciding().map(|id| id.predecessor), attempt: conflict.deciding().map(|id| id.attempt.to_vec()),
    })
}

/// The ask a reserve request names. A footprint that does not decode is the evidence of one that cannot be held, which the book
/// refuses as it does any other.
pub fn reserve_ask(wire: &pb::ReserveRequest) -> Result<ReserveAsk> {
    use pb::reserve_request::Footprint as Held;
    let footprint: std::result::Result<Vec<Footprint>, Refusal> = match wire.footprint.as_ref().ok_or_else(|| malformed("reservation footprint"))? {
        Held::Held(bytes) => Footprint::decode_all(bytes),
        Held::Refusal(number) => Err(refusal_from(*number)?),
    };
    let mut conflict = AfterConflict::new(array(&wire.database, "database")?, array(&wire.principal, "principal")?, wire.incarnation, footprint);
    match (wire.predecessor, wire.attempt.as_deref()) {
        (None, None) => {}
        (Some(predecessor), Some(attempt)) => {
            conflict = conflict.redeeming(rtdb_shard::reservation::ConflictId { predecessor, attempt: array(attempt, "deciding attempt")? });
        }
        _ => return Err(malformed("a redemption names its predecessor and its attempt together")),
    }
    Ok(ReserveAsk {
        conflict,
        requirement: requirement_from(wire.requirement.as_ref())?,
        now: Timestamp(wire.now),
        deadline: Timestamp(wire.deadline),
    })
}

pub fn reserve_reply(grant: &Grant) -> pb::ReserveReply {
    pb::ReserveReply { ticket: Some(ticket(&grant.ticket)), count: grant.count, lease_micros: grant.lease_micros, error: None }
}

pub fn reserve_reply_from(wire: &pb::ReserveReply) -> Result<Grant> {
    let ticket = ticket_from(wire.ticket.as_ref().ok_or_else(|| malformed("reservation ticket"))?)?;
    Ok(Grant { lapse: ticket.lapse(), ticket, count: wire.count, lease_micros: wire.lease_micros })
}

/// A turn check as a request: the attempt, its standing, its principal and the ordering instant, never the decision's rows.
pub fn check_request(ask: &TurnCheckAsk<'_>) -> pb::CheckTurnRequest {
    pb::CheckTurnRequest {
        database: ask.database.to_vec(), principal: ask.principal.to_vec(), attempt: ask.turn.attempt.as_ref().map(ticket),
        standing: wire_sets(ask.turn.standing.sets()), now: ask.now.0,
    }
}

/// The database, principal, turn and instant a turn check names.
pub fn check_ask_from(wire: &pb::CheckTurnRequest) -> Result<([u8; 16], [u8; 32], Turn, Timestamp)> {
    let turn = Turn {
        attempt: wire.attempt.as_ref().map(ticket_from).transpose()?,
        standing: Standing::new(&wire.standing, |set| &set.tokens)?,
    };
    Ok((array(&wire.database, "database")?, array(&wire.principal, "principal")?, turn, Timestamp(wire.now)))
}

pub fn check_reply(check: &Check) -> Result<pb::CheckTurnReply> {
    Ok(pb::CheckTurnReply {
        turn: check.turn,
        lapse: check.lapse.map(|lapse| lapse.0),
        rivals: check.rivals.iter().map(|rival| Ok(pb::RivalTurn {
            sequence: rival.sequence, lapse: rival.lapse.0,
            footprint: Footprint::encode_all(&rival.footprint).map_err(|_| malformed("rival footprint"))?,
        })).collect::<Result<_>>()?,
        error: None,
    })
}

pub fn check_from(wire: &pb::CheckTurnReply) -> Result<Check> {
    Ok(Check {
        turn: wire.turn,
        lapse: wire.lapse.map(Timestamp),
        rivals: wire.rivals.iter().map(|rival| Ok(Rival {
            sequence: rival.sequence, lapse: Timestamp(rival.lapse),
            footprint: Footprint::decode_all(&rival.footprint).map_err(|_| malformed("rival footprint"))?,
        })).collect::<Result<_>>()?,
    })
}

pub fn database(wire: &[u8]) -> Result<uuid::Uuid> {
    uuid::Uuid::from_slice(wire).map_err(|_| malformed("database id"))
}

/// One staging-root edit home owes a seat (SHARD-v2 R37, additive `StagingEdit`): its digest, the history entry that carries it, and the bound of its lease (R71) where it has one.
pub fn staging_edit(work: &StagingWork) -> Result<pb::StagingEdit> {
    Ok(pb::StagingEdit { id: work.id.to_vec(), sections: sections_bytes(&work.sections)?, lease_cutoff_micros: work.lease_cutoff.map(|at| at.0) })
}

pub fn staging_edit_from(wire: &pb::StagingEdit) -> Result<StagingWork> {
    Ok(StagingWork {
        id: array(&wire.id, "staging edit id")?, sections: sections_from(&wire.sections)?, lease_cutoff: wire.lease_cutoff_micros.map(Timestamp),
    })
}

pub fn staging_edits(work: &[StagingWork]) -> Result<Vec<pb::StagingEdit>> { work.iter().map(staging_edit).collect() }

pub fn staging_edits_from(wire: &[pb::StagingEdit]) -> Result<Vec<StagingWork>> { wire.iter().map(staging_edit_from).collect() }

/// The digests an acknowledgement names (`StagingDone`).
pub fn staging_ids(ids: &[rtdb_value::hash::Digest]) -> Vec<Vec<u8>> { ids.iter().map(|id| id.to_vec()).collect() }

pub fn staging_ids_from(ids: &[Vec<u8>]) -> Result<Vec<rtdb_value::hash::Digest>> {
    ids.iter().map(|id| array(id, "staging edit id")).collect()
}

/// The named history holds home owes every owner (R76, additive `FloorWorkReply`): the set's stamp, and each hold as the history entry
/// carrying its `HistoryPin`.
pub fn named_floors(floors: &rtdb_shard::NamedFloors) -> Result<pb::FloorWorkReply> {
    let floors_wire = floors.floors.iter().map(|pin| sections_bytes(&Entry::single(pin)?)).collect::<Result<Vec<_>>>()?;
    Ok(pb::FloorWorkReply { through: floors.through.0, floors: floors_wire, error: None })
}

/// The set `wire` carries. An entry that carries no `HistoryPin` is refused, not skipped: a seat that dropped one would keep less than
/// every admitted hold.
pub fn named_floors_from(wire: &pb::FloorWorkReply) -> Result<rtdb_shard::NamedFloors> {
    let floors = wire.floors.iter().map(|bytes| {
        sections_from(bytes)?.decode_section::<rtdb_fold_persisted::sections::HistoryPin>()?.ok_or_else(|| malformed("named floor"))
    }).collect::<Result<Vec<_>>>()?;
    Ok(rtdb_shard::NamedFloors { through: Version(wire.through), floors })
}

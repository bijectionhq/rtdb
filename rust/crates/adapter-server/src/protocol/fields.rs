//! The field checks every verb family shares: database ids, retry keys, tables, cuts, scopes, seal evidence and
//! change pages, each refusing a malformed request `InvalidRequest` and a malformed answer `Internal`.

use std::collections::BTreeSet;

mod shape_step;
pub(crate) use shape_step::Bound;

use rtdb_adapter_api::status::invalid_request_status;
use rtdb_adapter_api::typed as typed_wire;

use logkeeper_contract::Lsn;
use rtdb_cell_records::records::Db;
use prost::Message;
use rtdb_history::writer_evidence::VerifiedSeal;
use rtdb_log::writer_seal::WriterSeal;
use tonic::Status;

use crate::protocol::{
    APPEND_ENVELOPE, RefusalEffect, interests::InterestIndex, proto, seal_evidence,
    status::{internal_status, limit_exceeded_status},
};

pub fn require(valid: bool, message: &'static str) -> Result<(), Status> {
    valid
        .then_some(())
        .ok_or_else(|| invalid_request_status(message))
}

/// Refuses a `size` past `most`, and names `most` as the limit.
pub(crate) fn require_at_most(
    size: usize, most: usize, kind: proto::refusal::LimitKind, message: &'static str,
) -> Result<(), Status> {
    within(shape_step::at_most(size, most), most, kind, message)
}

/// Refuses a `size` of zero or past `most`, and names `most` as the limit.
pub(crate) fn require_one_to(
    size: usize, most: usize, kind: proto::refusal::LimitKind, message: &'static str,
) -> Result<(), Status> {
    within(shape_step::one_to(size, most), most, kind, message)
}

fn within(valid: bool, most: usize, kind: proto::refusal::LimitKind, message: &'static str) -> Result<(), Status> {
    valid
        .then_some(())
        .ok_or_else(|| limit_exceeded_status(kind, Some(most as u64), message))
}

/// A continuation or watermark, which is at most as long as the longest that the server issues.
pub(crate) fn require_token(token: Option<&bytes::Bytes>, most: usize, message: &'static str) -> Result<(), Status> {
    require(shape_step::token(token.map(bytes::Bytes::len), most), message)
}

pub(crate) fn require_pair(first: bool, bound: Bound, second: bool, message: &'static str) -> Result<(), Status> {
    require(shape_step::pair(first, bound, second), message)
}

/// A request's page size, admitted by the verified `rtdb_typed::request_limit::admitted_limit` (Lean
/// `RTDB.Read.Changes.admittedLimit`): zero takes `fallback`, a size within `most` is exact, and a size past `most`
/// is refused with a page-size limit refusal.
pub(crate) fn admit_page_limit(requested: u32, fallback: usize, most: u32, message: &'static str) -> Result<usize, Status> {
    rtdb_typed::request_limit::admitted_limit(requested, fallback, most as usize)
        .ok_or_else(|| limit_exceeded_status(proto::refusal::LimitKind::PageSize, Some(u64::from(most)), message))
}

pub fn internal(message: &'static str) -> Status {
    internal_status(message, RefusalEffect::NotApplied)
}

/// A database id a lifecycle reply names.
pub(crate) fn database_id(bytes: &[u8], context: &'static str) -> Result<(), Status> {
    if bytes.len() != 16 {
        return Err(internal(context));
    }
    Ok(())
}

pub fn retry_key(key: &[u8]) -> Result<(), Status> {
    require(
        (16..=64).contains(&key.len()),
        "adapter retry key must be 16 to 64 bytes",
    )
}

pub fn retry_identity(wire: Option<&proto::RetryKey>) -> Result<rtdb_value::retry_identity::RetryIdentity, Status> {
    rtdb_adapter_api::typed::retry_key_from_wire(wire)
}

pub(crate) fn table(table: Option<&proto::Table>) -> Result<(), Status> {
    require(
        table.is_some_and(|table| !table.schema.is_empty() && !table.name.is_empty()),
        "adapter table requires a schema and name",
    )
}

pub fn outcome_cut(cut: Option<&proto::Cut>, database: &[u8]) -> Result<(), Status> {
    if cut.is_none_or(|cut| cut.database_id.as_ref() != database) {
        return Err(internal(
            "adapter outcome has the wrong database",
        ));
    }
    Ok(())
}

/// Seal evidence a backend returns for a cut at `covers`: a genesis that digests to its segment id, and an exact seal of
/// the batch holding the cut (`previous_last < covers <= last`), or a covering seal of a batch end at or above it, or,
/// while the segment holds no batch, a segment that begins above it.
pub fn sealed(sealed: Option<&proto::SealEvidence>, covers: u64) -> Result<(), Status> {
    let Some(sealed) = sealed else { return Ok(()) };
    let invalid = || internal("adapter seal evidence is malformed or does not cover its cut");
    let (genesis, seal) = crate::protocol::seal_evidence::decode(sealed, None).map_err(|_| invalid())?;
    let exact = sealed.kind() == proto::SealKind::Exact;
    let valid = match seal {
        Some(seal) if VerifiedSeal::verify(&genesis, &seal).is_err() => false,
        Some(seal) if exact => seal.holds(logkeeper_contract::Lsn(covers)),
        Some(seal) => seal.last.0 >= covers,
        None => !exact && genesis.predecessor_end().0 >= covers,
    };
    match valid {
        true => Ok(()),
        false => Err(invalid()),
    }
}

/// The seal evidence of a stated cut. With the frame's opening, the frame is this database's and holds exactly the stated
/// version: a database restored from another region numbers its versions from the cut it began at, so its seals, which name
/// log positions, say nothing of a version by themselves.
pub fn sealed_at(
    evidence: Option<&proto::SealEvidence>, frame: Option<&proto::FrameEvidence>, cut: &proto::Cut,
) -> Result<(), Status> {
    let (Some(evidence), Some(frame)) = (evidence, frame) else { return sealed(evidence, cut.position) };
    let facts = &rtdb_history::frame_facts::AlignedFacts;
    seal_evidence::exact_version_frame(&cut.database_id, rtdb_value::coord::Version(cut.position), evidence, frame, facts)
        .map(|_| ()).map_err(|_| internal("adapter seal evidence is malformed or does not hold its cut"))
}

/// The seal kind a reply carries is the one its verb promises. An exact seal is never absent, never covering, and always
/// inlines its genesis, so a receipt verifies with nothing else.
pub fn seal_kind(sealed: Option<&proto::SealEvidence>, asked: proto::SealKind) -> Result<(), Status> {
    let valid = match asked {
        proto::SealKind::Exact => sealed.is_some_and(|sealed| sealed.kind() == proto::SealKind::Exact && !sealed.genesis.is_empty()),
        proto::SealKind::Covering => sealed.is_none_or(|sealed| sealed.kind() == proto::SealKind::Covering),
    };
    match valid {
        true => Ok(()),
        false => Err(internal("adapter seal evidence is not of the kind asked for")),
    }
}

/// One interest's selection, checked within the request's byte budget.
pub fn interest(interest: &proto::Interest) -> Result<&proto::Selection, Status> {
    let Some(proto::interest::Target::Selection(selection)) = interest.target.as_ref() else {
        return Err(invalid_request_status("an interest names its selection"));
    };
    table(selection.table.as_ref())?;
    Ok(selection)
}

pub fn read_provenance(
    cut: &proto::Cut,
    evidence: Option<&proto::ReadCutEvidence>,
    require_cut: bool,
) -> Result<(), Status> {
    use proto::read_cut_evidence::Anchor;

    let invalid = || internal("invalid adapter read provenance");
    if !valid_read_cut(cut) {
        return Err(invalid());
    }
    let valid_anchor = match evidence {
        None => !require_cut,
        Some(evidence) if evidence.certificate.is_some() && evidence.anchor.is_none() => {
            cut.position != 0 && evidence.sealed.is_none() && evidence.frame.is_none()
        }
        Some(evidence) => match &evidence.anchor {
            Some(Anchor::Record(record)) => cut.position != 0 && record.frame_digest.len() == 32,
            Some(Anchor::Genesis(_)) => cut.position == 0,
            Some(Anchor::Birth(_)) => {
                let database = cut.database_id.as_ref().try_into().map_err(|_| invalid())?;
                return rtdb_adapter_api::evidence::certificate::verify_birth_cut(evidence, cut, database)
                    .map(|_| ()).map_err(|_| invalid());
            }
            None => false,
        },
    };
    if !valid_anchor {
        return Err(invalid());
    }
    sealed_at(
        evidence.and_then(|evidence| evidence.sealed.as_ref()), evidence.and_then(|evidence| evidence.frame.as_ref()), cut,
    )
}

pub fn valid_read_cut(cut: &proto::Cut) -> bool {
    cut.database_id.len() == 16 && (cut.position != 0 || cut.time_micros.is_none())
}

/// Validate the ordered groups and count receipt-and-interest deliveries in positioned mode.
pub fn change_groups<A>(page: &proto::RowChangePage, interests: &InterestIndex<A>, through: u64, event_pages: bool) -> Result<usize, Status> {
    use proto::row_event::Event;

    let invalid = || internal("invalid adapter changes page");
    let database = &page.through.as_ref().ok_or_else(invalid)?.database_id;
    if !page.range_completeness.is_empty() && !interests.range_completeness(through, page.through_event.is_some())
        .eq(page.range_completeness.iter().cloned())
    {
        return Err(invalid());
    }
    let mut previous = None;
    let mut last_position = None;
    let mut deliveries = 0;
    for group in &page.groups {
        if previous.is_some_and(|at| group.at <= at) || group.at > through || group.events.is_empty() {
            return Err(invalid());
        }
        previous = Some(group.at);
        last_position = None;
        for event in &group.events {
            let receipt = event.writer_receipt.as_ref().ok_or_else(invalid)?;
            if receipt.event_key.len() != 32 || receipt.commit.as_ref().is_none_or(|cut| {
                cut.database_id != *database || cut.position != group.at
            }) {
                return Err(invalid());
            }
            let position = (receipt.event_key.as_ref(), event.interest);
            let past = page.after_event.as_ref().map(|after| position > (after.event_key.as_ref(), after.interest));
            if !rtdb_typed::changes::owed(group.at, page.after, past)
                || event_pages && last_position.is_some_and(|last| position < last)
            {
                return Err(invalid());
            }
            if event_pages && last_position != Some(position) {
                deliveries += 1;
            }
            last_position = Some(position);
            let selection = interests.get(event.interest).ok_or_else(invalid)?;
            let table = event.table.as_ref().map(|table| typed_wire::table_to_wire(&selection.table) == *table);
            let partial = page.after_event.is_some() && group.at == page.after || page.through_event.is_some() && group.at == through;
            if table != Some(true) || event.event.is_none()
                || !typed_wire::changes::transition_shape(event, partial)
                || event.transition.is_some() && !matches!(interests.target(event.interest), Some(super::interests::Target::Selection(_)))
                || (matches!(event.event, Some(Event::Put(_))) || !event.before.is_empty()) && selection.projection == rtdb_typed::interest::ChangeProjection::Ids
                || !event.before.is_empty() && !matches!(event.event, Some(Event::Put(_) | Event::Delete(_)))
                || matches!(event.event, Some(Event::ErasedAddress(_))) && (!event.place.is_empty() || !event.id.is_empty())
            {
                return Err(invalid());
            }
        }
    }
    if let Some(end) = &page.through_event {
        if !event_pages || previous != Some(through) || last_position != Some((end.event_key.as_ref(), end.interest)) {
            return Err(invalid());
        }
    }
    Ok(deliveries)
}

pub fn fork_birth_proves(cut: &proto::Cut, proof: &proto::ForkBirthEvidence) -> bool {
    crate::protocol::seal_evidence::verify_fork_birth(proof).is_ok_and(|birth| {
        birth.child().0.as_slice() == cut.database_id.as_ref()
            && match birth.point() {
                Some(point) => point.cut.basis.version.0 == cut.position && point.time_micros() == cut.time_micros,
                None => cut.position == 0 && cut.time_micros.is_none(),
            }
    })
}

pub fn serving_scope_reply<'a>(scope: Option<&'a proto::ServingScope>, database: &[u8]) -> Result<&'a proto::ScopeRef, Status> {
    scope.filter(|scope| !scope.pool.is_empty() && !scope.cell.is_empty())
        .and_then(|scope| scope.r#ref.as_ref())
        .filter(|reference| reference.database_id.as_ref() == database)
        .ok_or_else(|| internal("adapter reply omitted the database's serving scope"))
}

/// The longest a read naming a min cut waits for its follower to apply it.
pub const MAX_READ_WAIT: std::time::Duration = std::time::Duration::from_secs(30);

/// The most databases one heads read names.
pub const MAX_HEADS: usize = 1024;

pub(crate) fn feed_interval(interval: &proto::FeedKeyInterval) -> bool {
    interval.start.len() <= rtdb_log::feed_key::MAX_FEED_KEY
        && interval.end.as_ref().is_none_or(|end| end.len() <= rtdb_log::feed_key::MAX_FEED_KEY && *end > interval.start)
}

pub(crate) fn feed_component(name: &str) -> bool {
    !name.is_empty() && !matches!(name, "." | "..")
        && name.bytes().all(|byte| byte.is_ascii_alphanumeric() || matches!(byte, b'.' | b'_' | b'-'))
}

pub(crate) fn pool_feed_scope(pool: &str, intervals: &[proto::FeedKeyInterval]) -> Result<(), Status> {
    require(feed_component(pool), "adapter pool feed requires a pool name")?;
    require(!intervals.is_empty(), "invalid adapter pool feed intervals")?;
    require_at_most(
        intervals.len(), rtdb_log::feed_key::MAX_FEED_INTERVALS, proto::refusal::LimitKind::FeedIntervals,
        "invalid adapter pool feed intervals",
    )?;
    let mut seen = BTreeSet::new();
    for interval in intervals {
        require_at_most(
            interval.end.as_ref().map_or(0, |end| end.len()).max(interval.start.len()),
            rtdb_log::feed_key::MAX_FEED_KEY, proto::refusal::LimitKind::FeedKeyBytes,
            "invalid adapter pool feed intervals",
        )?;
        require(
            feed_interval(interval) && seen.insert((&interval.start, &interval.end)),
            "invalid adapter pool feed intervals",
        )?;
    }
    Ok(())
}

pub(crate) fn pool_watch_position(
    pool: &str, position: &proto::PoolWatchPosition,
) -> Result<Option<rtdb_pool_feed::FeedPosition>, Status> {
    require(feed_component(&position.cell) && position.pool == pool, "invalid adapter pool watch position scope")?;
    require((1..=rtdb_log::feed_key::MAX_FEED_INTERVALS).contains(&position.intervals.len())
        && position.intervals.iter().all(feed_interval), "invalid adapter pool watch position intervals")?;
    if position.feed_position.is_empty() {
        return Ok(None);
    }
    rtdb_pool_feed::FeedPosition::decode(&position.feed_position).map(Some)
        .map_err(|_| invalid_request_status("invalid adapter pool feed position"))
}

pub(crate) fn exact_writer_seal(sealed: &proto::SealEvidence) -> Result<WriterSeal, Status> {
    let (writer, verified) = verified_exact_seal(sealed)?;
    if !verified.committed() {
        return Err(internal("adapter fork seal does not certify a committed batch"));
    }
    Ok(writer)
}

pub fn verified_exact_seal(sealed: &proto::SealEvidence) -> Result<(WriterSeal, VerifiedSeal), Status> {
    seal_kind(Some(sealed), proto::SealKind::Exact)?;
    let invalid = || internal("adapter receipt seal is not an exact seal of its cut");
    let (genesis, seal) = seal_evidence::decode(sealed, None).map_err(|_| invalid())?;
    let seal = seal.ok_or_else(invalid)?;
    let verified = VerifiedSeal::verify(&genesis, &seal).map_err(|_| invalid())?;
    Ok((WriterSeal { genesis, seal: Some(seal) }, verified))
}

pub(crate) fn reserved_uuid(bytes: &[u8]) -> Result<Db, Status> {
    let id = uuid::Uuid::from_slice(bytes)
        .map_err(|_| invalid_request_status("adapter database id must be 16 bytes"))?;
    require(!id.is_nil(), "adapter provisioning requires nonzero UUIDs")?;
    Ok(Db(id))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_refused_size_names_the_limit_that_judged_it() {
        let kind = proto::refusal::LimitKind::BatchSize;
        assert!(require_at_most(0, 4, kind, "size").is_ok());
        assert!(require_one_to(4, 4, kind, "size").is_ok());
        for refused in [require_at_most(5, 4, kind, "size"), require_one_to(0, 4, kind, "size"), require_one_to(5, 4, kind, "size")] {
            let refusal = crate::protocol::status::decode_status_refusal(&refused.unwrap_err()).unwrap();
            let Some(proto::refusal::Reason::LimitExceeded(exceeded)) = refusal.reason else { panic!("a typed limit") };
            assert_eq!((exceeded.kind(), exceeded.limit), (kind, Some(4)));
        }
        let token = bytes::Bytes::from_static(b"next");
        assert!(require_token(None, 4, "token").is_ok());
        assert!(require_token(Some(&token), 4, "token").is_ok());
        assert!(require_token(Some(&token), 3, "token").is_err());
        assert!(require_token(Some(&bytes::Bytes::new()), 4, "token").is_err());
    }
}

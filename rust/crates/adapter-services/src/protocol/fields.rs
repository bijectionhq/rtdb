//! The field checks every verb family shares: database ids, retry keys, tables, cuts, scopes, seal evidence and
//! change pages, each refusing a malformed request `InvalidRequest` and a malformed answer `Internal`.

use std::collections::BTreeSet;

#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod shape_step;
pub(crate) use shape_step::Bound;
#[allow(clippy::indexing_slicing, reason = "Verus proves every index in bounds.")]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod fields_step;
use fields_step as step;

use rtdb_adapter_api::status::invalid_request_status;
use rtdb_adapter_api::typed as typed_wire;

use rtdb_storage_encoding::coord::Version;
use rtdb_cell_registers::records::Db;
use prost::Message;
use tonic::Status;

use crate::protocol::{
    APPEND_ENVELOPE, RefusalEffect, interests::InterestIndex, proto, seal_evidence,
    status::{internal_status, limit_exceeded_status},
};

/// Render a failed reply check with its evidence-specific status.
pub(crate) fn require_evidence(valid: bool, invalid: fn() -> Status) -> Result<(), Status> {
    valid.then_some(()).ok_or_else(invalid)
}

pub fn require(valid: bool, message: &'static str) -> Result<(), Status> {
    valid
        .then_some(())
        .ok_or_else(|| invalid_request_status(message))
}

/// Refuses a `size` past `most`, and names `most` as the limit.
pub(crate) fn require_at_most(
    size: usize, most: usize, kind: proto::refusal::LimitKind, message: &'static str,
) -> Result<(), Status> {
    shape_step::at_most(size, most)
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

/// A request's page size, admitted by the verified `rtdb_storage_encoding::request_limit::admitted_limit` (Lean
/// `RTDB.Read.Changes.admittedLimit`): zero takes `fallback`, a size within `most` is exact, and a size past `most`
/// is refused with a page-size limit refusal.
pub(crate) fn admit_page_limit(requested: u32, fallback: usize, most: u32, message: &'static str) -> Result<usize, Status> {
    rtdb_storage_encoding::request_limit::admitted_limit(requested, fallback, most as usize)
        .ok_or_else(|| limit_exceeded_status(proto::refusal::LimitKind::PageSize, Some(u64::from(most)), message))
}

pub fn internal(message: &'static str) -> Status {
    internal_status(message, RefusalEffect::NotApplied)
}

/// A database id a lifecycle reply names.
pub(crate) fn database_id(bytes: &[u8], context: &'static str) -> Result<(), Status> {
    if !step::id_sized(bytes.len()) {
        return Err(internal(context));
    }
    Ok(())
}

pub fn retry_key(key: &[u8]) -> Result<(), Status> {
    require(
        step::retry_key_sized(key.len()),
        "adapter retry key must be 16 to 64 bytes",
    )
}

pub fn retry_identity(wire: Option<&proto::RetryKey>) -> Result<rtdb_domain::retry_identity::RetryIdentity, Status> {
    rtdb_adapter_api::typed::retry_key_from_wire(wire)
}

pub(crate) fn table(table: Option<&proto::Table>) -> Result<(), Status> {
    require(
        table.is_some_and(|table| step::both_named(table.schema.len(), table.name.len())),
        "adapter table requires a schema and name",
    )
}

pub fn outcome_cut(cut: Option<&proto::Cut>, database: &[u8]) -> Result<(), Status> {
    if cut.and_then(|cut| cut.told().ok()).is_none_or(|cut| cut.database.as_slice() != database) {
        return Err(internal(
            "adapter outcome has the wrong database",
        ));
    }
    Ok(())
}

/// The seal evidence of a stated cut: the frame is this database's and makes exactly the stated version. A seal names positions
/// of the log and never a version, so one without its frame proves no cut.
pub fn sealed_at(
    evidence: Option<&proto::SealEvidence>, frame: Option<&proto::FrameEvidence>, cut: &proto::Cut,
) -> Result<(), Status> {
    let invalid = || internal("adapter seal evidence is malformed or does not hold its cut");
    let at = cut.told().map_err(|_| invalid())?.position;
    let (evidence, frame) = match (evidence, frame) {
        (None, None) => return Ok(()),
        (Some(evidence), Some(frame)) => (evidence, frame),
        (Some(_), None) | (None, Some(_)) => return Err(invalid()),
    };
    let facts = &rtdb_frame_evidence::frame_facts::AlignedFacts;
    seal_evidence::exact_version_frame(&cut.database_id, Version(at), evidence, frame, facts).map(|_| ()).map_err(|_| invalid())
}

/// The seal kind a reply carries is the one its verb promises. An exact seal is never absent, never covering, and always
/// inlines its genesis, so a receipt verifies with nothing else.
pub fn seal_kind(sealed: Option<&proto::SealEvidence>, asked: proto::SealKind) -> Result<(), Status> {
    let wants_exact = match asked {
        proto::SealKind::Exact => true,
        proto::SealKind::Covering => false,
    };
    let form = match sealed {
        None => step::SealForm::Absent,
        Some(seal) => match seal.kind() {
            proto::SealKind::Exact => step::exact_form(seal.batch_fields().map(|[_, genesis, _]| genesis.len())),
            proto::SealKind::Covering => step::SealForm::Covering,
        },
    };
    require_evidence(step::seal_kind_admitted(wants_exact, form), || internal("adapter seal evidence is not of the kind asked for"))
}

/// One interest's selection, checked within the request's byte budget.
pub fn interest(interest: &proto::Interest) -> Result<&proto::Selection, Status> {
    let Some(proto::interest::Target::Selection(selection)) = interest.target.as_ref() else {
        return Err(invalid_request_status("an interest names its selection"));
    };
    table(selection.table.as_ref())?;
    Ok(selection)
}

fn invalid_provenance() -> Status { internal("invalid adapter read provenance") }

pub fn read_provenance(
    cut: &proto::Cut,
    evidence: Option<&proto::ReadCutEvidence>,
    require_cut: bool,
) -> Result<(), Status> {
    use proto::read_cut_evidence::Anchor;

    require_evidence(valid_read_cut(cut), invalid_provenance)?;
    if let Some(birth @ proto::ReadCutEvidence { anchor: Some(Anchor::Birth(_)), .. }) = evidence {
        return birth_provenance(cut, birth);
    }
    let anchor = evidence.map(|proof| anchored(cut, proof));
    require_evidence(step::provenance_present(anchor, require_cut), invalid_provenance)?;
    sealed_at(
        evidence.and_then(|evidence| evidence.sealed.as_ref()), evidence.and_then(|evidence| evidence.frame.as_ref()), cut,
    )
}

/// The provenance of a cut that a database was born at, which its birth alone proves.
fn birth_provenance(cut: &proto::Cut, evidence: &proto::ReadCutEvidence) -> Result<(), Status> {
    let database = cut.database_id.as_ref().try_into().map_err(|_| invalid_provenance())?;
    rtdb_adapter_api::evidence::certificate::verify_birth_cut(evidence, cut, database)
        .map(|_| ()).map_err(|_| invalid_provenance())
}

/// Whether the evidence names an origin of its cut. A birth names none here: [`birth_provenance`] judges it.
fn anchored(cut: &proto::Cut, evidence: &proto::ReadCutEvidence) -> bool {
    use proto::read_cut_evidence::Anchor;

    match &evidence.anchor {
        Some(Anchor::Record(record)) => step::anchored(step::Origin::Record(record.frame_digest.len()), cut.position),
        Some(Anchor::Genesis(_)) => step::anchored(step::Origin::Genesis, cut.position),
        Some(Anchor::Birth(_)) => false,
        None => step::certificate_alone(
            evidence.certificate.is_some(), evidence.sealed.is_some(), evidence.frame.is_some(), cut.position,
        ),
    }
}

pub fn valid_read_cut(cut: &proto::Cut) -> bool {
    cut.told().is_ok_and(|cut| step::time_stated(cut.position, cut.time_micros.is_some()))
}

fn invalid_changes() -> Status { internal("invalid adapter changes page") }

/// The shared RTDB wire fold has checked the page. Bind the remaining
/// disclosure decisions to the server's live interest registry.
pub fn change_groups<A>(page: &proto::RowChangePage, interests: &InterestIndex<A>, through: u64) -> Result<(), Status> {
    let comparison = (!page.range_completeness.is_empty()).then(|| {
        interests.range_completeness(through, page.through_event.is_some()).eq(page.range_completeness.iter().cloned())
    });
    require_evidence(step::ranges_agree(comparison), invalid_changes)?;
    for event in page.groups.iter().flat_map(|group| &group.events) {
        let interest = event.interest.ok_or_else(invalid_changes)?;
        let selection = interests.get(interest).ok_or_else(invalid_changes)?;
        let of_table = event.table.as_ref() == Some(&typed_wire::table_to_wire(&selection.table));
        let transition = event.transition.as_ref().map(|_| {
            matches!(interests.target(interest), Some(super::interests::Target::Selection(_)))
        });
        let ids_only = selection.projection == rtdb_changes::interest::ChangeProjection::Ids;
        require_evidence(step::event_disclosed(
            of_table, transition, event.writer_receipt.is_some(), event.event.is_some(), event_images(event, ids_only),
        ), invalid_changes)?;
    }
    Ok(())
}

/// Whether an event brings the images that its interest asked for, and an erased address no key of its row.
fn event_images(event: &proto::RowEvent, ids_only: bool) -> bool {
    use proto::row_event::Event;

    let shown = match event.event {
        Some(Event::Put(_)) => step::Shown::Put,
        Some(Event::Delete(_)) => step::Shown::Delete,
        Some(Event::ErasedAddress(_)) => step::Shown::ErasedAddress(event.primary_key.len()),
        Some(Event::Touched(_) | Event::Erased(_) | Event::Schema(_) | Event::ErasedRange(_) | Event::InstantSeries(_))
        | None => step::Shown::Other,
    };
    step::images_asked(shown, !event.before.is_empty(), ids_only)
}

pub fn fork_birth_proves(cut: &proto::Cut, proof: &proto::ForkBirthEvidence) -> bool {
    crate::protocol::seal_evidence::verify_fork_birth(proof).is_ok_and(|birth| {
        birth.child().0.as_slice() == cut.database_id.as_ref()
            && step::born_at(
                birth.point().map(|point| (point.cut.basis.version().0, point.time_micros())), cut.position, cut.time_micros,
            )
    })
}

pub fn serving_scope_reply<'a>(scope: Option<&'a proto::ServingScope>, database: &[u8]) -> Result<&'a proto::ScopeRef, Status> {
    scope.filter(|scope| step::both_named(scope.pool.len(), scope.cell.len()))
        .and_then(|scope| scope.r#ref.as_ref())
        .filter(|reference| reference.database_id.as_ref() == database)
        .ok_or_else(|| internal("adapter reply omitted the database's serving scope"))
}

/// The longest a read naming a min cut waits for its follower to apply it.
pub const MAX_READ_WAIT: std::time::Duration = std::time::Duration::from_secs(30);

/// The most databases one heads read names.
pub const MAX_HEADS: usize = 1024;

pub(crate) fn feed_interval(interval: &proto::FeedKeyInterval) -> bool {
    step::interval_fits(
        interval.start.len(), interval.end.as_ref().map(|end| end.len()),
        interval.end.as_ref().is_none_or(|end| *end > interval.start), rtdb_domain::birth::MAX_FEED_KEY,
    )
}

pub(crate) fn feed_component(name: &str) -> bool {
    step::feed_name(name.as_bytes())
}

pub(crate) fn pool_feed_scope(pool: &str, intervals: &[proto::FeedKeyInterval]) -> Result<(), Status> {
    require(feed_component(pool), "adapter pool feed requires a pool name")?;
    require(!intervals.is_empty(), "invalid adapter pool feed intervals")?;
    require_at_most(
        intervals.len(), rtdb_domain::feed_key::MAX_FEED_INTERVALS, proto::refusal::LimitKind::FeedIntervals,
        "invalid adapter pool feed intervals",
    )?;
    let mut seen = BTreeSet::new();
    for interval in intervals {
        require_at_most(
            step::longest_key(interval.start.len(), interval.end.as_ref().map(|end| end.len())),
            rtdb_domain::birth::MAX_FEED_KEY, proto::refusal::LimitKind::FeedKeyBytes,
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
    require(shape_step::one_to(position.intervals.len(), rtdb_domain::feed_key::MAX_FEED_INTERVALS)
        && position.intervals.iter().all(feed_interval), "invalid adapter pool watch position intervals")?;
    if position.feed_position.is_empty() {
        return Ok(None);
    }
    rtdb_pool_feed::FeedPosition::decode(&position.feed_position).map(Some)
        .map_err(|_| invalid_request_status("invalid adapter pool feed position"))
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
    fn only_a_covering_ask_allows_absence_and_exact_requires_inline_genesis() {
        use proto::SealKind::{Covering, Exact};
        assert!(seal_kind(None, Covering).is_ok());
        assert!(seal_kind(None, Exact).is_err());
        for kind in [Covering, Exact] {
            for genesis in [bytes::Bytes::new(), bytes::Bytes::from_static(b"genesis")] {
                let evidence = proto::SealEvidence { kind: kind as i32, proof: Some(proto::CommitProof::batch(&[0; 16], &genesis, &[])) };
                assert_eq!(seal_kind(Some(&evidence), Exact).is_ok(), kind == Exact && !genesis.is_empty());
                assert_eq!(seal_kind(Some(&evidence), Covering).is_ok(), kind == Covering);
            }
        }
    }

    #[test]
    fn erased_address_rejects_each_component_of_row_material() {
        let address = proto::RowEvent {
            event: Some(proto::row_event::Event::ErasedAddress(proto::Empty {})),
            ..Default::default()
        };
        for ids_only in [false, true] {
            assert!(event_images(&address, ids_only));
            let key = bytes::Bytes::from_static(b"k");
            assert!(!event_images(&proto::RowEvent { primary_key: key, ..address.clone() }, ids_only));
            assert!(!event_images(&proto::RowEvent { before: vec![0], ..address.clone() }, ids_only));
        }
    }

    #[test]
    fn a_refused_size_names_the_limit_that_judged_it() {
        let kind = proto::refusal::LimitKind::BatchSize;
        assert!(require_at_most(0, 4, kind, "size").is_ok());
        assert!(require_at_most(4, 4, kind, "size").is_ok());
        let refused = require_at_most(5, 4, kind, "size").unwrap_err();
        let refusal = crate::protocol::status::decode_status_refusal(&refused).unwrap();
        let Some(proto::Reason::LimitExceeded(exceeded)) = refusal.reason() else { panic!("a typed limit") };
        assert_eq!((exceeded.kind(), exceeded.limit), (kind, Some(4)));
        let token = bytes::Bytes::from_static(b"next");
        assert!(require_token(None, 4, "token").is_ok());
        assert!(require_token(Some(&token), 4, "token").is_ok());
        assert!(require_token(Some(&token), 3, "token").is_err());
        assert!(require_token(Some(&bytes::Bytes::new()), 4, "token").is_err());
    }
}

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

pub fn retry_identity(wire: Option<&proto::RetryKey>) -> Result<rtdb_value::retry_identity::RetryIdentity, Status> {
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

/// Seal evidence a backend returns for a cut at `covers`: a genesis that digests to its segment id, and an exact seal of
/// the batch holding the cut (`previous_last < covers <= last`), or a covering seal of a batch end at or above it, or,
/// while the segment holds no batch, a segment that begins above it.
pub fn sealed(sealed: Option<&proto::SealEvidence>, covers: u64) -> Result<(), Status> {
    match sealed {
        Some(sealed) => seal_covers(sealed, covers),
        None => Ok(()),
    }
}

fn seal_covers(sealed: &proto::SealEvidence, covers: u64) -> Result<(), Status> {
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
    let at = cut.told().map_err(|_| internal("adapter seal evidence is malformed or does not hold its cut"))?.position;
    let (Some(evidence), Some(frame)) = (evidence, frame) else { return sealed(evidence, at) };
    let facts = &rtdb_history::frame_facts::AlignedFacts;
    seal_evidence::exact_version_frame(&cut.database_id, rtdb_value::coord::Version(at), evidence, frame, facts)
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

fn invalid_provenance() -> Status { internal("invalid adapter read provenance") }

pub fn read_provenance(
    cut: &proto::Cut,
    evidence: Option<&proto::ReadCutEvidence>,
    require_cut: bool,
) -> Result<(), Status> {
    use proto::read_cut_evidence::Anchor;

    if !valid_read_cut(cut) {
        return Err(invalid_provenance());
    }
    let valid_anchor = match evidence {
        None => !require_cut,
        Some(evidence) if matches!(evidence.anchor, Some(Anchor::Birth(_))) => return birth_provenance(cut, evidence),
        Some(evidence) => anchored(cut, evidence),
    };
    if !valid_anchor {
        return Err(invalid_provenance());
    }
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

/// The deliveries of a page so far, after the place of the last one within its commit.
type Delivered<'a> = (Option<(&'a [u8], u64)>, usize);

/// What every event of a changes page is judged against.
struct Paged<'a, A> {
    page: &'a proto::RowChangePage,
    interests: &'a InterestIndex<A>,
    database: &'a bytes::Bytes,
    through: u64,
    event_pages: bool,
}

fn invalid_changes() -> Status { internal("invalid adapter changes page") }

/// Validate the ordered groups and count receipt-and-interest deliveries in positioned mode.
pub fn change_groups<A>(page: &proto::RowChangePage, interests: &InterestIndex<A>, through: u64, event_pages: bool) -> Result<usize, Status> {
    let database = &page.through.as_ref().ok_or_else(invalid_changes)?.database_id;
    if !page.range_completeness.is_empty() && !interests.range_completeness(through, page.through_event.is_some())
        .eq(page.range_completeness.iter().cloned())
    {
        return Err(invalid_changes());
    }
    let paged = Paged { page, interests, database, through, event_pages };
    let mut previous = None;
    let mut delivered = (None, 0);
    for group in &page.groups {
        let at = group.at.ok_or_else(invalid_changes)?;
        if !step::group_advances(previous, at, through, group.events.len()) {
            return Err(invalid_changes());
        }
        previous = Some(at);
        delivered = paged.deliver(at, &group.events, delivered.1)?;
    }
    paged.stops(previous, delivered.0)?;
    Ok(delivered.1)
}

impl<'a, A> Paged<'a, A> {
    /// Counts the events of the commit at `at` on top of `deliveries`.
    fn deliver(&self, at: u64, events: &'a [proto::RowEvent], deliveries: usize) -> Result<Delivered<'a>, Status> {
        events.iter().try_fold((None, deliveries), |delivered, event| self.deliver_event(at, event, delivered))
    }

    fn deliver_event(
        &self, at: u64, event: &'a proto::RowEvent, (mut last_position, mut deliveries): Delivered<'a>,
    ) -> Result<Delivered<'a>, Status> {
        let (page, event_pages, invalid) = (self.page, self.event_pages, invalid_changes);
        let (receipt, interest) = self.received(at, event)?;
        let position = (receipt.event_key.as_ref(), interest);
        let past = page.after_event.as_ref().map(|after| position > (after.event_key.as_ref(), after.interest));
        if !rtdb_typed::changes::owed(at, page.after, past)
            || event_pages && last_position.is_some_and(|last| position < last)
        {
            return Err(invalid());
        }
        if event_pages && last_position != Some(position) {
            deliveries += 1;
        }
        last_position = Some(position);
        self.require_shown(at, event, interest)?;
        Ok((last_position, deliveries))
    }

    /// The receipt of an event and the interest that it answers. The receipt is of the commit at `at`.
    fn received(&self, at: u64, event: &'a proto::RowEvent) -> Result<(&'a proto::ChangeWriterReceipt, u64), Status> {
        let database = self.database;
        let receipt = event.writer_receipt.as_ref().ok_or_else(invalid_changes)?;
        if receipt.event_key.len() != 32 || receipt.commit.as_ref().is_none_or(|cut| {
            cut.database_id != *database || cut.position != Some(at)
        }) {
            return Err(invalid_changes());
        }
        Ok((receipt, event.interest.ok_or_else(invalid_changes)?))
    }

    /// Refuses an event that its interest did not ask for, or whose parts do not fit each other.
    fn require_shown(&self, at: u64, event: &proto::RowEvent, interest: u64) -> Result<(), Status> {
        let selection = self.interests.get(interest).ok_or_else(invalid_changes)?;
        let of_table = event.table.as_ref().is_some_and(|table| typed_wire::table_to_wire(&selection.table) == *table);
        let partial = step::partly_shown(
            self.page.after_event.is_some(), self.page.after, self.page.through_event.is_some(), self.through, at,
        );
        let selected = event.transition.is_none()
            || matches!(self.interests.target(interest), Some(super::interests::Target::Selection(_)));
        let ids_only = selection.projection == rtdb_typed::interest::ChangeProjection::Ids;
        match of_table && selected && event_shaped(event, partial) && event_images(event, ids_only) {
            true => Ok(()),
            false => Err(invalid_changes()),
        }
    }

    /// Refuses a page whose end within a commit is not the last event that it shows.
    fn stops(&self, previous: Option<u64>, last: Option<(&[u8], u64)>) -> Result<(), Status> {
        let Some(end) = &self.page.through_event else { return Ok(()) };
        let last_named = last == Some((end.event_key.as_ref(), end.interest));
        match step::stops_within(self.event_pages, previous, self.through, last_named) {
            true => Ok(()),
            false => Err(invalid_changes()),
        }
    }
}

fn event_shaped(event: &proto::RowEvent, partial: bool) -> bool {
    event.event.is_some() && typed_wire::changes::transition_shape(event, partial)
        && typed_wire::changes::replaced_shape(event) && typed_wire::changes::named_later_shape(event)
}

/// Whether an event brings the images that its interest asked for, and an erased address no key of its row.
fn event_images(event: &proto::RowEvent, ids_only: bool) -> bool {
    use proto::row_event::Event;

    let shown = match event.event {
        Some(Event::Put(_)) => step::Shown::Put,
        Some(Event::Delete(_)) => step::Shown::Delete,
        _ => step::Shown::Other,
    };
    let keyed_address = matches!(event.event, Some(Event::ErasedAddress(_))) && (!event.place.is_empty() || !event.id.is_empty());
    step::images_asked(shown, !event.before.is_empty(), ids_only) && !keyed_address
}

pub fn fork_birth_proves(cut: &proto::Cut, proof: &proto::ForkBirthEvidence) -> bool {
    crate::protocol::seal_evidence::verify_fork_birth(proof).is_ok_and(|birth| {
        birth.child().0.as_slice() == cut.database_id.as_ref()
            && step::born_at(
                birth.point().map(|point| (point.cut.basis.version.0, point.time_micros())), cut.position, cut.time_micros,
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
        interval.end.as_ref().is_none_or(|end| *end > interval.start), rtdb_log::feed_key::MAX_FEED_KEY,
    )
}

pub(crate) fn feed_component(name: &str) -> bool {
    step::feed_name(name.as_bytes())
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
            step::longest_key(interval.start.len(), interval.end.as_ref().map(|end| end.len())),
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
    require(shape_step::one_to(position.intervals.len(), rtdb_log::feed_key::MAX_FEED_INTERVALS)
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
        assert!(require_at_most(4, 4, kind, "size").is_ok());
        let refused = require_at_most(5, 4, kind, "size").unwrap_err();
        let refusal = crate::protocol::status::decode_status_refusal(&refused).unwrap();
        let Some(proto::refusal::Reason::LimitExceeded(exceeded)) = refusal.reason else { panic!("a typed limit") };
        assert_eq!((exceeded.kind(), exceeded.limit), (kind, Some(4)));
        let token = bytes::Bytes::from_static(b"next");
        assert!(require_token(None, 4, "token").is_ok());
        assert!(require_token(Some(&token), 4, "token").is_ok());
        assert!(require_token(Some(&token), 3, "token").is_err());
        assert!(require_token(Some(&bytes::Bytes::new()), 4, "token").is_err());
    }
}

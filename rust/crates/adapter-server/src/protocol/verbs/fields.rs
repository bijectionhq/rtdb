//! The field checks every verb family shares: database ids, retry keys, tables, cuts, scopes, seal evidence and
//! change pages, each refusing a malformed request `InvalidRequest` and a malformed answer `Internal`.

use rtdb_adapter_api::status::invalid_request_status;
use rtdb_adapter_api::typed as typed_wire;
use std::collections::BTreeSet;

use logkeeper_contract::Lsn;
use prost::Message;
use rtdb_log::writer_seal::VerifiedSeal;
use tonic::Status;

use crate::protocol::{
    APPEND_ENVELOPE, RefusalEffect, interests::InterestIndex, proto, seal_evidence,
    status::{internal_status, limit_exceeded_status},
};

pub(crate) fn require(valid: bool, message: &'static str) -> Result<(), Status> {
    valid
        .then_some(())
        .ok_or_else(|| invalid_request_status(message))
}

pub(crate) fn require_limit(
    valid: bool,
    kind: proto::refusal::LimitKind,
    limit: u64,
    message: &'static str,
) -> Result<(), Status> {
    valid
        .then_some(())
        .ok_or_else(|| limit_exceeded_status(kind, Some(limit), message))
}

pub(crate) fn internal(message: &'static str) -> Status {
    internal_status(message, RefusalEffect::NotApplied)
}

pub(crate) fn database(bytes: &[u8]) -> Result<(), Status> {
    require(bytes.len() == 16, "adapter database id must be 16 bytes")
}

/// A database id a lifecycle reply names.
pub(crate) fn database_id(bytes: &[u8], context: &'static str) -> Result<(), Status> {
    if bytes.len() != 16 {
        return Err(internal(context));
    }
    Ok(())
}

pub(crate) fn retry_key(key: &[u8]) -> Result<(), Status> {
    require(
        (16..=64).contains(&key.len()),
        "adapter retry key must be 16 to 64 bytes",
    )
}

pub(crate) fn table(table: Option<&proto::Table>) -> Result<(), Status> {
    require(
        table.is_some_and(|table| !table.schema.is_empty() && !table.name.is_empty()),
        "adapter table requires a schema and name",
    )
}

pub(crate) fn outcome_cut(cut: Option<&proto::Cut>, database: &[u8]) -> Result<(), Status> {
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
pub(crate) fn sealed(sealed: Option<&proto::SealEvidence>, covers: u64) -> Result<(), Status> {
    let Some(sealed) = sealed else { return Ok(()) };
    let invalid = || internal("adapter seal evidence is malformed or does not cover its cut");
    let (genesis, seal) = crate::protocol::seal_evidence::decode(sealed, None).map_err(|_| invalid())?;
    let exact = sealed.kind() == proto::SealKind::Exact;
    let valid = match seal {
        Some(seal) if !seal.span_valid(genesis.base) => false,
        Some(seal) if exact => seal.holds(logkeeper_contract::Lsn(covers)),
        Some(seal) => seal.last.0 >= covers,
        None => !exact && genesis.predecessor_end().0 >= covers,
    };
    match valid {
        true => Ok(()),
        false => Err(invalid()),
    }
}

/// The seal kind a reply carries is the one asked for: an exact seal is never absent, never covering, and always inlines
/// its genesis, so a receipt verifies with nothing else; a reply asked for a covering seal carries no exact one.
pub(crate) fn seal_kind(sealed: Option<&proto::SealEvidence>, asked: proto::SealKind) -> Result<(), Status> {
    let valid = match asked {
        proto::SealKind::Exact => sealed.is_some_and(|sealed| sealed.kind() == proto::SealKind::Exact && !sealed.genesis.is_empty()),
        proto::SealKind::Covering => sealed.is_none_or(|sealed| sealed.kind() == proto::SealKind::Covering),
    };
    match valid {
        true => Ok(()),
        false => Err(internal("adapter seal evidence is not of the kind asked for")),
    }
}

/// One interest's selection: a table, and at most [`rtdb_typed::model::MAX_PLACES`] places.
pub(crate) fn interest(interest: &proto::Interest) -> Result<&proto::Selection, Status> {
    let Some(proto::interest::Target::Selection(selection)) = interest.target.as_ref() else {
        return Err(invalid_request_status("an interest names its selection"));
    };
    table(selection.table.as_ref())?;
    require(selection.places.len() <= rtdb_typed::model::MAX_PLACES, "a selection names at most 64 places")?;
    Ok(selection)
}

/// The interests of one paged read: 1 to [`MAX_READ_INTERESTS`], with distinct ids. A live feed's interests are bounded
/// by its memory, not by a count.
pub(crate) fn interests(interests: &[proto::Interest]) -> Result<(), Status> {
    require_limit(
        !interests.is_empty() && interests.len() <= MAX_READ_INTERESTS,
        proto::refusal::LimitKind::BatchSize,
        MAX_READ_INTERESTS as u64,
        "a paged change read names 1 to 64 interests",
    )?;
    let mut ids = BTreeSet::new();
    for each in interests {
        interest(each)?;
        require(ids.insert(each.id), "interest ids are distinct")?;
    }
    Ok(())
}

/// The most interests one paged (sealed) change read names.
pub(crate) const MAX_READ_INTERESTS: usize = 64;

pub(crate) fn read_provenance(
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
        Some(evidence) => match &evidence.anchor {
            Some(Anchor::Record(record)) => cut.position != 0 && record.frame_digest.len() == 32,
            Some(Anchor::Genesis(_)) => cut.position == 0,
            None => false,
        },
    };
    if !valid_anchor {
        return Err(invalid());
    }
    sealed(evidence.and_then(|evidence| evidence.sealed.as_ref()), cut.position)
}

pub(crate) fn valid_read_cut(cut: &proto::Cut) -> bool {
    cut.database_id.len() == 16 && (cut.position != 0 || cut.time_micros.is_none())
}

/// Each group lies in the page in order, is nonempty, and its events name live interests and their tables.
pub(crate) fn change_groups<A>(page: &proto::RowChangePage, interests: &InterestIndex<A>, through: u64, event_pages: bool) -> Result<(), Status> {
    use proto::row_event::Event;

    let invalid = || internal("invalid adapter changes page");
    let database = &page.through.as_ref().ok_or_else(invalid)?.database_id;
    let mut previous = None;
    let mut last_position = None;
    for group in &page.groups {
        if group.at < page.after
            || (group.at == page.after && page.after_event.is_none())
            || previous.is_some_and(|at| group.at <= at) || group.at > through || group.events.is_empty()
        {
            return Err(invalid());
        }
        previous = Some(group.at);
        let after = page.after_event.as_ref().filter(|_| group.at == page.after)
            .map(|event| (event.event_key.as_ref(), event.interest));
        last_position = None;
        for event in &group.events {
            let receipt = event.writer_receipt.as_ref().ok_or_else(invalid)?;
            if receipt.event_key.len() != 32 || receipt.commit.as_ref().is_none_or(|cut| {
                cut.database_id != *database || cut.position != group.at
            }) {
                return Err(invalid());
            }
            let position = (receipt.event_key.as_ref(), event.interest);
            if event_pages && (after.is_some_and(|after| position <= after) || last_position.is_some_and(|last| position < last)) {
                return Err(invalid());
            }
            last_position = Some(position);
            let selection = interests.get(event.interest).ok_or_else(invalid)?;
            let table = event.table.as_ref().map(|table| typed_wire::table_to_wire(&selection.table) == *table);
            if table != Some(true) || event.event.is_none()
                || (matches!(event.event, Some(Event::Put(_))) || !event.before.is_empty()) && selection.ids_only
                || !event.before.is_empty() && !matches!(event.event, Some(Event::Put(_) | Event::Delete(_)))
                || matches!(event.event, Some(Event::ErasedAddress(_))) && (!event_pages || !event.place.is_empty() || !event.id.is_empty())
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
    Ok(())
}

pub(crate) fn fork_birth_proves(cut: &proto::Cut, proof: &proto::ForkBirthEvidence) -> bool {
    crate::protocol::seal_evidence::verify_fork_birth(proof).is_ok_and(|birth| {
        birth.child().0.as_slice() == cut.database_id.as_ref()
            && match birth.point() {
                Some(point) => point.cut.basis.version.0 == cut.position && point.time_micros() == cut.time_micros,
                None => cut.position == 0 && cut.time_micros.is_none(),
            }
    })
}

pub(crate) fn serving_scope_reply<'a>(scope: Option<&'a proto::ServingScope>, database: &[u8]) -> Result<&'a proto::ScopeRef, Status> {
    scope.filter(|scope| !scope.pool.is_empty() && !scope.cell.is_empty())
        .and_then(|scope| scope.r#ref.as_ref())
        .filter(|reference| reference.database_id.as_ref() == database)
        .ok_or_else(|| internal("adapter reply omitted the database's serving scope"))
}

pub(crate) fn scope(scope: Option<&proto::ScopeRef>) -> Result<&proto::ScopeRef, Status> {
    let scope = scope.ok_or_else(|| invalid_request_status("adapter request must name its serving scope"))?;
    database(&scope.database_id)?;
    require(scope.writer_epoch > 0, "adapter scope reference requires an installed writer epoch")?;
    Ok(scope)
}

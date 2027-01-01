//! The checks of the directory verbs: heads, seals after a cut, restore chains, the pool feed's position, poll and head
//! replay and sealed changes, and their answers.

use rtdb_adapter_api::status::invalid_request_status;
use rtdb_adapter_api::evidence::recovery_certificate::{self, CellCoverageRead};
use crate::cell::heads::route::BoundHeads;
use crate::protocol::{Verb, release::UnaryAnswer, status::RefusalVerbExt};

use rtdb_storage_encoding::coord::DatabaseId;
use rtdb_database::delivery::cleared::{Cleared, NoErasable};
use rtdb_frame_evidence::frame_facts::FrameFacts;
use tonic::Status;

use crate::protocol::{
    APPEND_ENVELOPE, RefusalEffect, interests::InterestIndex, proto, seal_evidence,
    status::{internal_status, limit_exceeded_status},
};
use crate::protocol::fields::*;
use rtdb_storage_encoding::counter::follows;
use rtdb_wire::told::cut::Named;

#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod directory_step;
use directory_step::{Anchor, Anchoring, PagePlace};

/// The cut that a field states, if it is one of this database.
fn own_cut(cut: Option<&proto::Cut>, database_id: &[u8]) -> Option<Named> {
    cut.and_then(|cut| cut.told().ok()).filter(|cut| cut.database.as_slice() == database_id)
}

fn refusal_told(refusal: &proto::Refusal) -> bool {
    refusal.reason().is_some() && refusal.effect() != proto::refusal::Effect::Unspecified
}

/// The cell of the first scope that a reply serves.
fn scoped_cell(replies: &[proto::ServingScopeReply]) -> Option<String> {
    replies.iter().find_map(|reply| match &reply.outcome {
        Some(proto::serving_scope_reply::Outcome::Scope(scope)) => Some(scope.cell.clone()),
        _ => None,
    })
}

fn cover_reply(reply: &mut proto::ServingScopeReply, cell: &str, cut: &recovery_certificate::VerifiedCoverage<'_>) {
    if matches!(&reply.outcome, Some(proto::serving_scope_reply::Outcome::Scope(scope)) if scope.cell == cell)
        && let Ok(database) = uuid::Uuid::from_slice(&reply.database_id)
    {
        reply.recovery_coverage = directory_step::coverage_attachment(recovery_certificate::covered_cut(cut, database));
    }
}

pub(super) async fn attach_recovery_coverage(coverage: Option<&dyn CellCoverageRead>, replies: &mut [proto::ServingScopeReply]) {
    let Some((port, cell)) = coverage.and_then(|port| scoped_cell(replies).map(|cell| (port, cell))) else { return };
    let Some((certificate, view)) = directory_step::coverage_candidate(port.latest(&cell).await) else { return };
    if view.fence().is_some() { return; }
    if let Ok(cut) = recovery_certificate::verify_latest_cell_cut(&certificate, &cell, &view) {
        replies.iter_mut().for_each(|reply| cover_reply(reply, &cell, &cut));
    }
}

/// A refused scope states neither a class nor a birth.
pub(super) fn refused_scope(database_id: bytes::Bytes, verb: Verb, reason: proto::Reason) -> proto::ServingScopeReply {
    proto::ServingScopeReply {
        database_id, recovery_coverage: None, birth: None, audience_salt: None,
        outcome: Some(proto::serving_scope_reply::Outcome::Refusal(proto::Refusal::for_verb(verb, reason, true))),
    }
}

pub(super) async fn release_scope(
    backend: &BoundHeads, reply: proto::ServingScopeReply, verb: Verb,
) -> Result<UnaryAnswer<proto::ServingScopeReply>, Status> {
    use proto::serving_scope_reply::Outcome;
    let invalid = || crate::protocol::status::internal_status("Invalid directory scope reply", RefusalEffect::NotApplied);
    match reply.outcome.as_ref().ok_or_else(invalid)? {
        Outcome::Refusal(_) => Ok(UnaryAnswer::refused(reply)),
        Outcome::Scope(scope) => {
            let database = rtdb_storage_encoding::coord::DatabaseId::from_slice(&reply.database_id).ok_or_else(invalid)?;
            match backend.release_scope(database, scope).await {
                Ok(()) => Ok(UnaryAnswer::cleared(Cleared::unerasable(reply, NoErasable::Directory))),
                Err(reason) => Ok(UnaryAnswer::refused(refused_scope(reply.database_id, verb, reason))),
            }
        }
    }
}

fn anchor_of(evidence: &proto::ReadCutEvidence) -> Anchor {
    use proto::read_cut_evidence::Anchor as Wire;
    match &evidence.anchor {
        Some(Wire::Genesis(_)) => Anchor::Genesis,
        Some(Wire::Record(record)) => Anchor::Record(record.frame_digest.len()),
        Some(Wire::Birth(_)) => Anchor::Birth,
        None => Anchor::Missing,
    }
}

/// A sealed read's page is a read page at exactly the named cut, whose evidence anchors its frame: the frame digest and
/// Exact seal at a positive cut, the birth record at the cut the database was born at, the genesis alone at position zero.
pub(crate) fn sealed_read_page(page: &proto::ReadPage, database_id: &[u8], at: u64, queries: usize, report_work: bool) -> Result<(), Status> {
    let invalid = || internal("invalid adapter sealed read page");
    super::data::read_page(page, queries, report_work)?;
    let cut = page.cut.as_ref().ok_or_else(invalid)?;
    let fits = directory_step::exact_cut(cut.database_id.as_ref() == database_id, cut.position, at, page.complete);
    let evidence = page.evidence.as_ref().ok_or_else(invalid)?;
    match directory_step::sealed_anchor(fits, directory_step::anchoring(anchor_of(evidence), at, evidence.sealed.is_some())) {
        Anchoring::Genesis => Ok(()),
        Anchoring::Exact => {
            sealed_at(evidence.sealed.as_ref(), evidence.frame.as_ref(), cut)?;
            seal_kind(evidence.sealed.as_ref(), proto::SealKind::Exact)
        }
        Anchoring::Birth => read_provenance(cut, Some(evidence), true),
        Anchoring::Refused => Err(invalid()),
    }
}

fn invalid_changes_page() -> Status { internal("invalid adapter changes page") }

/// The page is of the asked database, moves by whole versions and stands where it was asked to.
fn change_page_stands(page: &proto::RowChangePage, request: crate::protocol::decode::data::SealedChangeRange, cut: &proto::Cut, through: u64) -> bool {
    let place = PagePlace {
        asked: request.after, after: page.after, through, until: request.through, limit: request.limit_groups, groups: page.groups.len(),
    };
    directory_step::place_fits(place)
        && directory_step::none_there(&[page.after_event.is_some(), page.through_event.is_some()])
        && cut.database_id.as_ref() == request.database.0.as_slice()
}

/// An owner's page proves its end, and that end is a new one.
fn owner_page(page: &proto::RowChangePage, request: crate::protocol::decode::data::SealedChangeRange, through: u64) -> Result<(), Status> {
    let proved = owner_change_evidence(page, through, request.through);
    if directory_step::owner_advances(proved, page.after, through) { Ok(()) } else { Err(invalid_changes_page()) }
}

fn change_page_proof(
    page: &proto::RowChangePage, request: crate::protocol::decode::data::SealedChangeRange, cut: &proto::Cut, through: u64,
) -> Result<(), Status> {
    use super::change_step::{PageProof, page_proof};

    match page_proof(
        through, page.owner_complete_through.is_some(), page.certificate.as_ref().map(|proof| proof.version),
        page.inherited.is_some(), page.sealed.is_some(), page.frame.is_some(),
    ) {
        PageProof::Genesis | PageProof::Certificate => Ok(()),
        PageProof::CheckInheritance => {
            rtdb_adapter_api::evidence::certificate::verify_inherited_page(page, request.database.0, request.after)
                .map_err(|_| invalid_changes_page())?;
            Ok(())
        }
        PageProof::CheckSeal => {
            sealed_at(page.sealed.as_ref(), page.frame.as_ref(), cut)?;
            seal_kind(page.sealed.as_ref(), proto::SealKind::Exact)
        }
        PageProof::Refuse => Err(invalid_changes_page()),
    }
}

/// A sealed page carries its historical Exact seal, the birth record of the history it ends in, or its placed feed certificate.
pub(crate) fn sealed_change_page(
    page: &proto::RowChangePage, request: crate::protocol::decode::data::SealedChangeRange, interests: &InterestIndex,
) -> Result<(), Status> {
    let cut = page.through.as_ref().ok_or_else(invalid_changes_page)?;
    let through = cut.told().map_err(|_| invalid_changes_page())?.position;
    if !change_page_stands(page, request, cut, through) { return Err(invalid_changes_page()); }
    if request.owner_scoped { owner_page(page, request, through)?; } else { change_page_proof(page, request, cut, through)?; }
    let window = rtdb_changes::changes::page::Window {
        after: request.after, through: request.through, groups: request.limit_groups,
    };
    rtdb_adapter_api::typed::changes::admit_page(page, window, None, None).map_err(|_| invalid_changes_page())?;
    change_groups(page, interests, through)
}

/// Owner pages carry their own proof of completeness.
pub(super) fn owner_change_evidence(
    page: &proto::RowChangePage, through: u64, limit: Option<u64>,
) -> bool {
    let claim = page.owner_complete_through.as_ref().map(|progress| super::change_step::OwnerClaim {
        version: progress.version,
        certificate: progress.certificate.as_ref().map(|proof| proof.version),
        timed: progress.time_micros.is_some(),
        witnessed: progress.time_witness.is_some(),
    });
    directory_step::owner_alone(
        super::change_step::owner_proves(claim, through, limit), page.certificate.is_some(), page.sealed.is_some(),
        page.frame.is_some(), page.inherited.is_some(), !page.range_completeness.is_empty(),
    )
}

pub(crate) fn indexed_sealed_change_page<'a>(
    indexed: &'a proto::IndexedSealedChangesPage, request: crate::protocol::decode::data::SealedChangeRange, interests: &InterestIndex,
) -> Result<(&'a proto::SealedChangesRegistryPin, u64), Status> {
    let invalid = || internal("invalid indexed changes frontier");
    let page = indexed.page.as_ref().ok_or_else(invalid)?;
    let pin = indexed.registry_frontier.as_ref().ok_or_else(invalid)?;
    let cut = pin.cut.as_ref().ok_or_else(invalid)?;
    let at = cut.told().map_err(|_| invalid())?.position;
    let base = rtdb_adapter_api::evidence::certificate::verify_registry_comparison_base(
        indexed.comparison_birth.as_ref(), request.database.0, request.after,
    ).map_err(|_| invalid())?;
    let fits = directory_step::frontier_fits(
        request.indexed, pin.digest.len(), page.through.as_ref() == Some(cut),
        at, base, rtdb_query::interest::INDEXED_CHANGE_WINDOW,
    );
    require_evidence(directory_step::indexed_page(
        fits, directory_step::frontier_endpoints(request.after, base, at, request.through),
        page.groups.iter().all(|group| directory_step::group_after_base(group.at, base)),
        page.range_completeness.iter().all(|mark| directory_step::range_outside_skip(request.after, base, mark.complete_through)),
    ), invalid)?;
    sealed_change_page(page, request, interests)?;
    Ok((pin, base))
}

/// The birth record of a history that a fork inherited proves the cut of the new registry alone.
fn inherited_registry(
    terminal: &proto::SealedChangesRegistryChanged, birth: &proto::ReadCutEvidence, cut: &proto::Cut, database: rtdb_storage_encoding::coord::DatabaseId,
) -> Result<(), Status> {
    let invalid = || internal("invalid sealed registry change");
    if terminal.sealed.is_some() || terminal.frame.is_some() { return Err(invalid()); }
    rtdb_adapter_api::evidence::certificate::verify_inherited_cut(birth, cut, database.0).map(|_| ()).map_err(|_| invalid())
}

pub(crate) fn sealed_registry_changed(
    terminal: &proto::SealedChangesRegistryChanged, request: crate::protocol::decode::data::SealedChangeRange, interests: &InterestIndex,
) -> Result<(), Status> {
    let invalid = || internal("invalid sealed registry change");
    let prefix = terminal.prefix.as_ref().ok_or_else(invalid)?;
    let (previous, base) = indexed_sealed_change_page(prefix, request, interests)?;
    let before = previous.cut.as_ref().ok_or_else(invalid)?.told().map_err(|_| invalid())?;
    let pin = terminal.registry_pin.as_ref().ok_or_else(invalid)?;
    let cut = pin.cut.as_ref().ok_or_else(invalid)?;
    let at = cut.told().map_err(|_| invalid())?;
    if !directory_step::replacement_fits(
        at.database == before.database, follows(at.position, before.position.max(base)),
        directory_step::is_new_pin(cut.time_micros.is_some(), pin.digest.len(), pin.digest == previous.digest),
        at.position, base, rtdb_query::interest::INDEXED_CHANGE_WINDOW, request.through,
    ) {
        return Err(invalid());
    }
    if let Some(birth) = &terminal.inherited { return inherited_registry(terminal, birth, cut, request.database); }
    sealed_at(terminal.sealed.as_ref(), terminal.frame.as_ref(), cut)?;
    seal_kind(terminal.sealed.as_ref(), proto::SealKind::Exact)
}

pub(crate) fn restore_chain_reply(
    request: crate::protocol::decode::cell::DecodedRestoreChain, page: &proto::RestoreChainPage,
    facts: &dyn FrameFacts,
) -> Result<(), Status> {
    let invalid = || internal("invalid adapter restore chain page");
    seal_evidence::verify_restore_chain_reply(&request.database.0, request.from_marker.map(std::num::NonZeroU64::get), page, facts)
        .map_err(|_| invalid())?;
    Ok(())
}

pub(crate) fn retained_floor_reply(database_id: &[u8], retained: &proto::RetainedFloor) -> Result<(), Status> {
    rtdb_adapter_api::evidence::floors::admit_retained(database_id, retained)
        .map(|_| ()).map_err(|_| internal("invalid adapter retained floor"))
}

pub(crate) fn restorable_floors_reply(database_id: &[u8], floors: &proto::RestorableFloors) -> Result<(), Status> {
    rtdb_adapter_api::evidence::floors::admit_inventory(database_id, floors)
        .map(|_| ()).map_err(|_| internal("invalid adapter restorable floors"))
}

fn invalid_head() -> Status { internal("invalid adapter head evidence") }

/// A refused head states nothing else.
fn refused_head(evidence: &proto::HeadEvidence, refused: &proto::Refusal) -> Result<(), Status> {
    let stated = [
        evidence.scope.is_some(), evidence.cut.is_some(), evidence.restorable_floor.is_some(),
        evidence.birth.is_some(), evidence.last_restore.is_some(), evidence.incarnation_generation.is_some(),
        !evidence.regional_seal.is_empty(), evidence.challenge.is_some(), evidence.observed_at_micros.is_some(),
    ];
    if directory_step::refusal_fits(evidence.version, &stated, refusal_told(refused)) { Ok(()) } else { Err(invalid_head()) }
}

/// A head with a regional seal carries the challenge of the request and the time of its observation, and no other does.
fn challenge_answered(request: &proto::HeadsRequest, evidence: &proto::HeadEvidence) -> bool {
    let challenge = request.challenge.as_ref().filter(|_| !evidence.regional_seal.is_empty());
    evidence.challenge.as_ref() == challenge && evidence.observed_at_micros.is_some() == challenge.is_some()
}

fn generation_stands(evidence: &proto::HeadEvidence, generation: &[u8]) -> Result<(), Status> {
    let generation: [u8; 16] = generation.try_into().map_err(|_| invalid_head())?;
    let restored = match evidence.last_restore.as_ref().and_then(|restore| restore.marker.as_ref()) {
        Some(marker) => marker.told().map_err(|_| invalid_head())?.position,
        None => 0,
    };
    if directory_step::generation_fits(u128::from_be_bytes(generation), restored) { Ok(()) } else { Err(invalid_head()) }
}

/// A head states the generation of its incarnation exactly where the query names one.
fn incarnation_stands(query: &proto::HeadQuery, evidence: &proto::HeadEvidence) -> Result<(), Status> {
    match (&query.incarnation_name, &evidence.incarnation_generation) {
        (None, None) => Ok(()),
        (Some(_), Some(generation)) => generation_stands(evidence, generation.as_ref()),
        _ => Err(invalid_head()),
    }
}

/// A head whose own fields agree, at the cut that it names.
struct ConsistentHead<'a> {
    database: DatabaseId,
    query: &'a proto::HeadQuery,
    evidence: &'a proto::HeadEvidence,
    placed: &'a proto::ServingScope,
    floor: &'a proto::RestorableFloor,
    cut: &'a proto::Cut,
    at: u64,
}

fn head_restores(head: &ConsistentHead<'_>, facts: &dyn FrameFacts) -> Result<(), Status> {
    restorable_floor(head.cut, head.floor, facts)?;
    match &head.evidence.last_restore {
        Some(last_restore) => head_last_restore(&head.query.database_id, head.placed, head.cut, last_restore, facts),
        None => Ok(()),
    }
}

/// The seal of a parked head ends its batch at the parked cut.
fn parked_head(head: &ConsistentHead<'_>, parked: &proto::ParkedHead) -> Result<(), Status> {
    use proto::parked_head::Evidence;
    require_evidence(directory_step::parked_fits(parked.opaque_root_digest.len(), parked.through, head.at), invalid_head)?;
    use directory_step::ParkedProof;
    let end = match &parked.evidence {
        Some(Evidence::Exact(sealed)) => {
            let end = seal_evidence::batch_end(&head.database, sealed).map_err(|_| invalid_head())?;
            ParkedProof::Batch(end.0)
        },
        Some(Evidence::FenceBacked(_)) => ParkedProof::Fence,
        None => ParkedProof::Missing,
    };
    require_evidence(directory_step::parked_end(end, parked.through), invalid_head)
}

fn placed_head(head: &ConsistentHead<'_>, facts: &dyn FrameFacts) -> Result<(), Status> {
    use proto::head_evidence::Head;
    if let Some(birth) = &head.evidence.birth {
        head_birth(&head.query.database_id, head.placed, head.floor, birth)?;
    }
    match &head.evidence.head {
        Some(Head::Awake(_)) => {}
        Some(Head::Parked(parked)) => parked_head(head, parked)?,
        _ => return Err(invalid_head()),
    }
    head_restores(head, facts)
}

fn observed_head(query: &proto::HeadQuery, evidence: &proto::HeadEvidence, facts: &dyn FrameFacts) -> Result<(), Status> {
    use rtdb_adapter_api::evidence::certificate::verify_head_observation;
    let invalid = invalid_head;
    let database = DatabaseId::from_slice(&query.database_id).ok_or_else(invalid)?;
    verify_head_observation(evidence, database.0).map_err(|_| invalid())?;
    let cut = evidence.cut.as_ref().filter(|cut| cut.database_id == query.database_id).ok_or_else(invalid)?;
    let at = cut.told().map_err(|_| invalid())?.position;
    let floor = evidence.restorable_floor.as_ref().ok_or_else(invalid)?;
    serving_scope_reply(evidence.scope.as_ref(), &query.database_id)?;
    incarnation_stands(query, evidence)?;
    let placed = evidence.scope.as_ref().ok_or_else(invalid)?;
    if !directory_step::head_numbers_stand(evidence.version) { return Err(invalid()); }
    placed_head(&ConsistentHead { database, query, evidence, placed, floor, cut, at }, facts)
}

fn head_answers(
    request: &proto::HeadsRequest, query: &proto::HeadQuery, evidence: &proto::HeadEvidence, facts: &dyn FrameFacts,
) -> Result<(), Status> {
    if evidence.database_id != query.database_id { return Err(invalid_head()); }
    if let Some(proto::head_evidence::Head::Refusal(refused)) = &evidence.head { return refused_head(evidence, refused); }
    if !challenge_answered(request, evidence) { return Err(invalid_head()); }
    observed_head(query, evidence, facts)
}

pub(crate) fn head_evidence(
    request: &proto::HeadsRequest, heads: &[proto::HeadEvidence],
    facts: &dyn FrameFacts,
) -> Result<(), Status> {
    if heads.len() != request.databases.len() { return Err(invalid_head()); }
    request.databases.iter().zip(heads).try_for_each(|(query, evidence)| head_answers(request, query, evidence, facts))
}

fn invalid_birth() -> Status { internal("invalid adapter head birth evidence") }

pub(crate) fn head_birth(
    database_id: &[u8], scope: &proto::ServingScope, floor: &proto::RestorableFloor, birth: &proto::BirthEvidence,
) -> Result<(), Status> {
    let (header, opened) = seal_evidence::verify_birth(birth).map_err(|_| invalid_birth())?;
    require_birth(directory_step::birth_scope(header.database().0.as_slice() == database_id, opened.cell() == scope.cell.as_str()))?;
    use rtdb_history::lineage::Birth;
    let origin = floor_origin(floor, &header);
    let epoch = scope.r#ref.as_ref().ok_or_else(invalid_birth)?.writer_epoch;
    require_birth(match header {
        Birth::Created { writer_epoch, .. } => directory_step::created_fits(writer_epoch.0, epoch, origin),
        Birth::Forked(_) => directory_step::forked_fits(origin),
    })
}

fn floor_origin(floor: &proto::RestorableFloor, header: &rtdb_history::lineage::Birth) -> directory_step::FloorOrigin {
    use directory_step::FloorOrigin;
    use proto::restorable_floor::Evidence;
    use rtdb_history::lineage::Birth;

    match &floor.evidence {
        Some(Evidence::Genesis(_)) => FloorOrigin::Genesis,
        Some(Evidence::ForkBirth(proof)) => FloorOrigin::Fork(directory_step::same_fork(match header {
            Birth::Forked(fork) => Some(seal_evidence::verify_fork_birth(proof).map(|birth| &birth == fork)),
            Birth::Created { .. } => None,
        })),
        None | Some(Evidence::Exact(_)) => FloorOrigin::Independent,
    }
}

fn require_birth(valid: bool) -> Result<(), Status> {
    if valid { Ok(()) } else { Err(invalid_birth()) }
}

/// The marker and the cap of a restore of this database.
fn restore_marks(database_id: &[u8], last_restore: &proto::LastRestoreEvidence) -> Option<(Named, Named)> {
    let marker = own_cut(last_restore.marker.as_ref(), database_id)?;
    let cap = own_cut(last_restore.cap.as_ref(), database_id)?;
    directory_step::restore_told(marker.position, marker.time_micros, cap.position, cap.time_micros).then_some((marker, cap))
}

pub(crate) fn head_last_restore(
    database_id: &[u8], scope: &proto::ServingScope, cut: &proto::Cut,
    last_restore: &proto::LastRestoreEvidence, facts: &dyn FrameFacts,
) -> Result<(), Status> {
    let invalid = || internal("invalid adapter head last_restore evidence");
    let cut = cut.told().map_err(|_| invalid())?;
    let (marker, cap) = restore_marks(database_id, last_restore).ok_or_else(invalid)?;
    let exact = last_restore.sealed.as_ref().ok_or_else(invalid)?;
    let frame = last_restore.frame.as_ref().ok_or_else(invalid)?;
    let opening = last_restore.opening.as_ref().ok_or_else(invalid)?;
    let (fields, opened) = seal_evidence::verify_restored_opening(database_id, exact, frame, opening, facts)
        .map_err(|_| invalid())?;
    if !directory_step::restore_matches(
        marker.position, fields.marker_position.0, cap.position, fields.cap_position.0,
        fields.cap_time_micros == cap.time_micros, opened.cell() == scope.cell.as_str(),
    ) || !directory_step::opening_reaches(opened.at().0, cut.position) {
        return Err(invalid());
    }
    Ok(())
}

fn invalid_floor() -> Status { internal("invalid adapter restorable floor") }

/// The record that made the floor lies in the log of the head.
pub(crate) fn restorable_floor(cut: &proto::Cut, floor: &proto::RestorableFloor, facts: &dyn FrameFacts) -> Result<(), Status> {
    let at = cut.told().map_err(|_| invalid_floor())?.position;
    let verified = seal_evidence::verify_restorable_floor(&cut.database_id, floor, facts).map_err(|_| invalid_floor())?;
    match verified.made_at {
        Some(made_at) if !directory_step::opening_reaches(made_at.0, at) => Err(invalid_floor()),
        Some(_) | None => Ok(()),
    }
}

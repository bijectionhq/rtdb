//! The checks of the directory verbs: heads, seals after a cut, restore chains, the pool feed's position, poll and head
//! replay, sealed changes, pending row dues, the retained footprint and the logical census, and their answers.

use rtdb_adapter_api::status::invalid_request_status;
use rtdb_adapter_api::evidence::recovery_certificate::{self, CellCoverageRead};
use crate::cell::heads::route::BoundHeads;
use crate::protocol::{Verb, release::UnaryAnswer, status::RefusalVerbExt};

use rtdb_log::physical::Lsn;
use rtdb_database::delivery::cleared::{Cleared, NoErasable};
use rtdb_history::frame_facts::FrameFacts;
use tonic::Status;

use crate::protocol::{
    APPEND_ENVELOPE, RefusalEffect, interests::InterestIndex, proto, seal_evidence,
    status::{internal_status, limit_exceeded_status},
};
use crate::protocol::fields::*;
use rtdb_value::counter::follows;
use rtdb_wire::told::cut::Named;

#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod census_step;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod directory_step;
use directory_step::{Anchor, Anchoring, PagePlace};

/// The cut that a field states, if it is one of this database.
fn own_cut(cut: Option<&proto::Cut>, database_id: &[u8]) -> Option<Named> {
    cut.and_then(|cut| cut.told().ok()).filter(|cut| cut.database.as_slice() == database_id)
}

fn refusal_told(refusal: &proto::Refusal) -> bool {
    refusal.reason.is_some() && refusal.effect() != proto::refusal::Effect::Unspecified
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
        reply.recovery_coverage = recovery_certificate::covered_cut(cut, database).ok();
    }
}

pub(super) async fn attach_recovery_coverage(coverage: Option<&dyn CellCoverageRead>, replies: &mut [proto::ServingScopeReply]) {
    let Some(port) = coverage else { return };
    let Some(cell) = scoped_cell(replies) else { return };
    let Ok(Some((certificate, view))) = port.latest(&cell).await else { return };
    if view.fence().is_some() { return; }
    let Ok(cut) = recovery_certificate::verify_latest_cell_cut(&certificate, &cell, &view) else { return };
    for reply in replies { cover_reply(reply, &cell, &cut); }
}

/// A refused scope states neither a class nor a birth.
pub(super) fn refused_scope(database_id: bytes::Bytes, verb: Verb, reason: proto::refusal::Reason) -> proto::ServingScopeReply {
    proto::ServingScopeReply {
        database_id, recovery_coverage: None, lineage_policy: None, birth: None, audience_salt: None,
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
            let database = rtdb_value::coord::DatabaseId::from_slice(&reply.database_id).ok_or_else(invalid)?;
            match backend.release_scope(database, scope).await {
                Ok(release) => Ok(UnaryAnswer::cleared(Cleared::unerasable(reply, NoErasable::Directory), release)),
                Err(reason) => Ok(UnaryAnswer::refused(refused_scope(reply.database_id, verb, reason))),
            }
        }
    }
}

/// [`release_scope`] for `ConfirmScopes`, which also refuses each scope of a cell that another region replaced or may have
/// replaced.
pub(super) async fn confirm_scope(
    backend: &BoundHeads, reply: proto::ServingScopeReply,
) -> Result<UnaryAnswer<proto::ServingScopeReply>, Status> {
    if let Some(proto::serving_scope_reply::Outcome::Scope(scope)) = &reply.outcome
        && let Err(reason) = backend.confirm_region(scope).await
    {
        return Ok(UnaryAnswer::refused(refused_scope(reply.database_id, Verb::ConfirmScopes, reason)));
    }
    release_scope(backend, reply, Verb::ConfirmScopes).await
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
    if !directory_step::exact_cut(cut.database_id.as_ref() == database_id, cut.position, at, page.complete) {
        return Err(invalid());
    }
    let evidence = page.evidence.as_ref().ok_or_else(invalid)?;
    match directory_step::anchoring(anchor_of(evidence), at, evidence.sealed.is_some()) {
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
    let window = rtdb_typed::changes::page::Window {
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
    super::change_step::owner_proves(claim, through, limit) && page.certificate.is_none() && page.sealed.is_none() && page.frame.is_none() && page.inherited.is_none()
        && page.range_completeness.is_empty()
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
    if !directory_step::frontier_fits(
        request.indexed, pin.digest.len(), page.through.as_ref() == Some(cut),
        at, base, rtdb_typed::interest::INDEXED_CHANGE_WINDOW,
    ) || (at != request.after && at <= base)
        || request.through.is_some_and(|end| end != request.after && end <= base)
        || page.groups.iter().any(|group| group.at.is_none_or(|position| position <= base))
        || page.range_completeness.iter().any(|mark| request.after < mark.complete_through && mark.complete_through <= base)
    {
        return Err(invalid());
    }
    sealed_change_page(page, request, interests)?;
    Ok((pin, base))
}

/// The birth record of a history that a fork inherited proves the cut of the new registry alone.
fn inherited_registry(
    terminal: &proto::SealedChangesRegistryChanged, birth: &proto::ReadCutEvidence, cut: &proto::Cut, database: rtdb_value::coord::DatabaseId,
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
        at.position, base, rtdb_typed::interest::INDEXED_CHANGE_WINDOW, request.through,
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

pub(crate) fn logical_census_batch_reply(
    request: &proto::LogicalCensusRequest, entries: &[proto::LogicalCensusEntry],
) -> Result<(), Status> {
    let invalid = || internal("invalid adapter logical census batch");
    if entries.len() != request.databases.len() { return Err(invalid()); }
    for (query, entry) in request.databases.iter().zip(entries) {
        let outcome = census_step::slot(&query.database_id, &entry.database_id, entry.outcome.as_ref()).ok_or_else(invalid)?;
        logical_census_reply(query, outcome)?;
    }
    Ok(())
}

fn require_census(valid: bool) -> Result<(), Status> {
    if valid { Ok(()) } else { Err(internal("invalid adapter logical census")) }
}

fn log_cut_stands(request: &proto::LogicalCensusQuery, cut: Option<&proto::LogCut>) -> bool {
    cut.is_none_or(|cut| cut.database_id == request.database_id && directory_step::log_cut_told(cut.log_position, cut.time_micros.is_some()))
}

fn totals_stand(totals: &proto::CensusTotals) -> bool {
    directory_step::measurement(totals.live_keys.is_some(), totals.live_keys_moment.len())
        && directory_step::measurement(totals.logical_key_bytes.is_some(), totals.logical_key_bytes_moment.len())
        && directory_step::measurement(totals.logical_value_bytes.is_some(), totals.logical_value_bytes_moment.len())
        && directory_step::measurement(totals.index_bytes.is_some(), totals.index_bytes_moment.len())
}

fn counters_stand(groups: &proto::logical_census::Groups) -> bool {
    groups.counters.iter().is_sorted_by(|before, after| census_step::names_advance(before.name.as_bytes(), after.name.as_bytes()))
        && groups.counters.iter().all(|counter| directory_step::counter_fits(
            counter.name.len(), counter.value.is_some(), counter.moment.len(),
            groups.groups.binary_search_by(|group| group.name.cmp(&counter.name)).is_ok(),
        ))
}

fn groups_stand(groups: &proto::logical_census::Groups) -> bool {
    groups.ungrouped.as_ref().is_some_and(totals_stand)
        && directory_step::entries_fit(groups.groups.len(), groups.counters.len(), rtdb_value::census::MAX_CENSUS_ENTRIES)
        && groups.groups.iter().all(|group| census_step::group_fits(group.name.len(), group.totals.as_ref().is_some_and(totals_stand)))
        && groups.groups.iter().is_sorted_by(|before, after| census_step::names_advance(before.name.as_bytes(), after.name.as_bytes()))
        && counters_stand(groups)
}

/// A census is unknown only behind a quarantined writer, and one with groups is as late as the caller waits for.
fn contents_stand(request: &proto::LogicalCensusQuery, census: &proto::LogicalCensus) -> bool {
    use proto::logical_census::Contents;
    match census.contents.as_ref() {
        Some(Contents::Unknown(reason)) => *reason == i32::from(proto::CensusUnknown::WriterQuarantined),
        Some(Contents::Groups(groups)) => !directory_step::is_early(request.final_at_micros, census.as_of_micros) && groups_stand(groups),
        None => false,
    }
}

/// The scope of a held suspension names a writer, and its retry key is one.
fn suspension_stands(request: &proto::LogicalCensusQuery, held: &proto::SuspensionIdentity) -> Result<(), Status> {
    let scope = serving_scope_reply(held.scope.as_ref(), &request.database_id)?;
    require_census(census_step::suspension_bound(scope.writer_epoch, retry_key(&held.retry_key).is_ok()))
}

fn moved_head(request: &proto::LogicalCensusQuery, changed: &proto::logical_census_entry::HeadChanged) -> Result<(), Status> {
    require_census(directory_step::head_moved(request.expected_head_version, changed.current_head_version)
        && directory_step::registered(changed.register_version, changed.register_digest.len()))?;
    outcome_cut(changed.current_cut.as_ref(), &request.database_id)?;
    require_census(changed.current_cut.as_ref().is_some_and(valid_read_cut)
        && log_cut_stands(request, changed.current_log_cut.as_ref()))?;
    changed.held.as_ref().map(|held| suspension_stands(request, held)).transpose().map(drop)
}

fn early_census(request: &proto::LogicalCensusQuery, early: &proto::logical_census_entry::NotFinal) -> Result<(), Status> {
    require_census(directory_step::head_stands(request.expected_head_version, early.head_version)
        && directory_step::is_early(request.final_at_micros, early.as_of_micros))?;
    outcome_cut(early.cut.as_ref(), &request.database_id)?;
    require_census(early.cut.as_ref().is_some_and(valid_read_cut))
}

fn taken_census(request: &proto::LogicalCensusQuery, census: &proto::LogicalCensus) -> Result<(), Status> {
    require_census(directory_step::head_stands(request.expected_head_version, census.head_version)
        && directory_step::registered(census.register_version, census.register_digest.len()))?;
    outcome_cut(census.cut.as_ref(), &request.database_id)?;
    require_census(census.cut.as_ref().is_some_and(valid_read_cut) && log_cut_stands(request, census.log_cut.as_ref())
        && contents_stand(request, census))
}

pub(crate) fn logical_census_reply(
    request: &proto::LogicalCensusQuery, outcome: &proto::logical_census_entry::Outcome,
) -> Result<(), Status> {
    use proto::logical_census_entry::Outcome;
    match outcome {
        Outcome::HeadChanged(changed) => moved_head(request, changed),
        Outcome::NotFinal(early) => early_census(request, early),
        Outcome::Census(census) => taken_census(request, census),
        Outcome::Refusal(refusal) => require_census(refusal_told(refusal) && refusal.recorded_cut.is_none()),
    }
}

/// A bound that is not exact says why, and an exact one has no reason.
fn bound_told(footprint: &proto::RetainedFootprint) -> bool {
    use proto::{retained_footprint::BoundReason, work_bound::Bound};
    let bound = footprint.retained_bytes.as_ref().and_then(|bound| bound.bound.as_ref());
    directory_step::bound_fits(
        bound.map(|bound| matches!(bound, Bound::Exact(_))),
        BoundReason::try_from(footprint.bound_reason).ok().map(|reason| reason != BoundReason::Unspecified),
    )
}

fn footprint_stands(entry: &proto::RetainedFootprintEntry, footprint: &proto::RetainedFootprint) -> bool {
    let own = |cut: Option<&proto::Cut>| cut.is_some_and(|cut| cut.database_id == entry.database_id);
    directory_step::footprint_fits(
        entry.database_id.len(), footprint.head_version, own(footprint.restorable_floor.as_ref()), own(footprint.cut.as_ref()),
        footprint.order_time_micros, footprint.cut.as_ref().and_then(|cut| cut.time_micros), bound_told(footprint),
    )
}

fn footprint_entry_stands(entry: &proto::RetainedFootprintEntry) -> bool {
    use proto::retained_footprint_entry::Outcome;
    match entry.outcome.as_ref() {
        Some(Outcome::Refusal(refusal)) => refusal_told(refusal) && refusal.recorded_cut.is_none(),
        Some(Outcome::Footprint(footprint)) => footprint_stands(entry, footprint),
        None => false,
    }
}

pub(crate) fn footprint_reply(
    request: &proto::RetainedFootprintRequest, databases: &[proto::RetainedFootprintEntry],
) -> Result<(), Status> {
    let paired = databases.len() == request.databases.len() && request.databases.iter().zip(databases)
        .all(|(query, entry)| query.database_id == entry.database_id && footprint_entry_stands(entry));
    if paired { Ok(()) } else { Err(internal("invalid adapter retained footprint")) }
}

fn invalid_head() -> Status { internal("invalid adapter head evidence") }

/// A refused head states nothing else.
fn refused_head(evidence: &proto::HeadEvidence, refused: &proto::Refusal) -> Result<(), Status> {
    let stated = [
        evidence.scope.is_some(), evidence.cut.is_some(), evidence.frame_digest.is_some(), evidence.restorable_floor.is_some(),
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
struct PlacedHead<'a> {
    query: &'a proto::HeadQuery,
    evidence: &'a proto::HeadEvidence,
    placed: &'a proto::ServingScope,
    floor: &'a proto::RestorableFloor,
    cut: &'a proto::Cut,
    at: u64,
}

/// The floor and the last restore of a head, where an awake one also shows the genesis of its log.
fn head_restores(head: &PlacedHead<'_>, awake: Option<&rtdb_log::physical::SegmentGenesis>, facts: &dyn FrameFacts) -> Result<(), Status> {
    restorable_floor(head.cut, head.floor, awake, facts)?;
    match &head.evidence.last_restore {
        Some(last_restore) => head_last_restore(&head.query.database_id, head.placed, head.cut, last_restore, awake, facts),
        None => Ok(()),
    }
}

fn awake_head(head: &PlacedHead<'_>, awake: &proto::AwakeHead, facts: &dyn FrameFacts) -> Result<(), Status> {
    let sealed = awake.sealed.as_ref().ok_or_else(invalid_head)?;
    let (genesis, seal) = crate::protocol::seal_evidence::decode(sealed, None).map_err(|_| invalid_head())?;
    if !directory_step::awake_fits(
        seal.is_some(), genesis.predecessor_end().0, head.at,
        genesis.db.db.0.to_be_bytes().as_slice() == head.query.database_id.as_ref(),
    ) {
        return Err(invalid_head());
    }
    head_restores(head, Some(&genesis), facts)
}

fn parked_head(head: &PlacedHead<'_>, parked: &proto::ParkedHead, facts: &dyn FrameFacts) -> Result<(), Status> {
    use crate::protocol::seal_evidence::{parked_fence, verify_parked_exact};
    use proto::parked_head::Evidence;
    if !directory_step::parked_fits(parked.chain.len(), parked.through, head.at) { return Err(invalid_head()); }
    head_restores(head, None, facts)?;
    match &parked.evidence {
        Some(Evidence::Exact(_)) => verify_parked_exact(head.evidence).map(drop).map_err(|_| invalid_head()),
        Some(Evidence::FenceBacked(_)) => parked_fence(head.evidence).map(drop).map_err(|_| invalid_head()),
        None => Ok(()),
    }
}

fn placed_head(head: &PlacedHead<'_>, facts: &dyn FrameFacts) -> Result<(), Status> {
    use proto::head_evidence::Head;
    if let Some(birth) = &head.evidence.birth {
        head_birth(&head.query.database_id, head.placed, head.evidence.version, head.floor, birth)?;
    }
    match &head.evidence.head {
        Some(Head::Awake(awake)) => awake_head(head, awake, facts),
        Some(Head::Parked(parked)) => parked_head(head, parked, facts),
        _ => Err(invalid_head()),
    }
}

fn observed_head(query: &proto::HeadQuery, evidence: &proto::HeadEvidence, facts: &dyn FrameFacts) -> Result<(), Status> {
    use rtdb_adapter_api::evidence::certificate::verify_head_observation;
    let invalid = invalid_head;
    let database = query.database_id.as_ref().try_into().map_err(|_| invalid())?;
    verify_head_observation(evidence, database).map_err(|_| invalid())?;
    let cut = evidence.cut.as_ref().filter(|cut| cut.database_id == query.database_id).ok_or_else(invalid)?;
    let at = cut.told().map_err(|_| invalid())?.position;
    let floor = evidence.restorable_floor.as_ref().ok_or_else(invalid)?;
    let scope = serving_scope_reply(evidence.scope.as_ref(), &query.database_id)?;
    incarnation_stands(query, evidence)?;
    let placed = evidence.scope.as_ref().ok_or_else(invalid)?;
    if !directory_step::head_numbers_stand(scope.writer_epoch, evidence.version, at, evidence.frame_digest.as_ref().map(|d| d.len())) { return Err(invalid()); }
    placed_head(&PlacedHead { query, evidence, placed, floor, cut, at }, facts)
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
    database_id: &[u8], scope: &proto::ServingScope, version: u64, floor: &proto::RestorableFloor, birth: &proto::BirthEvidence,
) -> Result<(), Status> {
    let (header, genesis) = seal_evidence::verify_birth(birth).map_err(|_| invalid_birth())?;
    if header.database().0.as_slice() != database_id || genesis.db.cell.as_str() != scope.cell.as_str() {
        return Err(invalid_birth());
    }
    use directory_step::FloorOrigin;
    use proto::restorable_floor::Evidence;
    use rtdb_history::lineage::Birth;

    let origin = match &floor.evidence {
        Some(Evidence::Genesis(start)) => FloorOrigin::Genesis(
            start.segment_id.len(), start.segment_id.as_ref() == genesis.id().0.to_be_bytes().as_slice(),
        ),
        Some(Evidence::ForkBirth(proof)) => FloorOrigin::Fork(match &header {
            Birth::Forked(fork) => seal_evidence::verify_fork_birth(proof).is_ok_and(|birth| &birth == fork),
            Birth::Created { .. } => false,
        }),
        None | Some(Evidence::Exact(_)) => FloorOrigin::Independent,
    };
    let fits = match header {
        Birth::Created { writer_epoch, .. } => directory_step::created_fits(writer_epoch.0, version, origin),
        Birth::Forked(_) => directory_step::forked_fits(origin),
    };
    if fits { Ok(()) } else { Err(invalid_birth()) }
}

/// The marker and the cap of a restore of this database.
fn restore_marks(database_id: &[u8], last_restore: &proto::LastRestoreEvidence) -> Option<(Named, Named)> {
    let marker = own_cut(last_restore.marker.as_ref(), database_id)?;
    let cap = own_cut(last_restore.cap.as_ref(), database_id)?;
    directory_step::restore_told(marker.position, marker.time_micros, cap.position, cap.time_micros).then_some((marker, cap))
}

pub(crate) fn head_last_restore(
    database_id: &[u8], scope: &proto::ServingScope, cut: &proto::Cut,
    last_restore: &proto::LastRestoreEvidence, awake: Option<&rtdb_log::physical::SegmentGenesis>,
    facts: &dyn FrameFacts,
) -> Result<(), Status> {
    let invalid = || internal("invalid adapter head last_restore evidence");
    let cut = cut.told().map_err(|_| invalid())?;
    let (marker, cap) = restore_marks(database_id, last_restore).ok_or_else(invalid)?;
    let exact = last_restore.sealed.as_ref().ok_or_else(invalid)?;
    let frame = last_restore.frame.as_ref().ok_or_else(invalid)?;
    let opening = last_restore.opening.as_ref().ok_or_else(invalid)?;
    let (fields, genesis) = seal_evidence::verify_restored_opening(database_id, exact, frame, opening, facts)
        .map_err(|_| invalid())?;
    if !directory_step::restore_matches(
        marker.position, fields.marker_position.0, cap.position, fields.cap_position.0,
        fields.cap_time_micros == cap.time_micros, genesis.db.cell.as_str() == scope.cell.as_str(),
    ) || !directory_step::opening_reaches(marker.position, cut.position, awake == Some(&genesis)) {
        return Err(invalid());
    }
    Ok(())
}

fn invalid_floor() -> Status { internal("invalid adapter restorable floor") }

/// An Exact floor holds the frame at its own version. One above the cut of the head is in the log that the head opened.
fn exact_floor(
    cut: &proto::Cut, floor: &proto::RestorableFloor, pair: (&proto::SealEvidence, &proto::FrameEvidence), at: u64,
    awake: Option<&rtdb_log::physical::SegmentGenesis>, facts: &dyn FrameFacts,
) -> Result<(), Status> {
    let (exact, frame) = pair;
    let start = directory_step::exact_start(
        floor.cut.as_ref().and_then(|start| start.position), exact.kind == proto::SealKind::Exact as i32,
    ).ok_or_else(invalid_floor)?;
    let held = seal_evidence::exact_floor_frame(&cut.database_id, start, exact, frame, facts).map_err(|_| invalid_floor())?;
    let (genesis, _) = seal_evidence::decode(exact, None).map_err(|_| invalid_floor())?;
    if directory_step::opening_reaches(held.0, at, awake == Some(&genesis)) { Ok(()) } else { Err(invalid_floor()) }
}

fn genesis_floor(floor: &proto::RestorableFloor, start: &Named, genesis: &proto::GenesisStart, at: u64, awake: bool) -> Result<(), Status> {
    let matches_chain = <[u8; 16]>::try_from(genesis.segment_id.as_ref()).is_ok_and(|id| {
        genesis.chain_base.as_ref() == rtdb_log::physical::chain_base(
            rtdb_log::physical::SegmentId(u128::from_be_bytes(id))).as_slice()
    });
    let named = directory_step::segment_named(genesis.segment_id.len(), genesis.chain_base.len(), matches_chain, awake, at);
    if directory_step::genesis_fits(start.position, genesis.position, start.time_micros.is_some(), floor.exact_frame.is_some(), named) {
        Ok(())
    } else {
        Err(invalid_floor())
    }
}

/// The cut that a floor starts at, which is one of the restored database.
fn floor_base<'a>(cut: &proto::Cut, floor: &'a proto::RestorableFloor) -> Result<&'a proto::Cut, Status> {
    floor.cut.as_ref().filter(|start| start.database_id == cut.database_id).ok_or_else(invalid_floor)
}

pub(crate) fn restorable_floor(
    cut: &proto::Cut, floor: &proto::RestorableFloor, awake: Option<&rtdb_log::physical::SegmentGenesis>,
    facts: &dyn FrameFacts,
) -> Result<(), Status> {
    use seal_evidence::FloorProof;
    let invalid = invalid_floor;
    let base = floor_base(cut, floor)?;
    let (start, at) = (base.told().map_err(|_| invalid())?, cut.told().map_err(|_| invalid())?.position);
    match seal_evidence::floor_proof(floor).ok_or_else(invalid)? {
        FloorProof::Exact(pair) => exact_floor(cut, floor, pair, at, awake, facts)?,
        FloorProof::Genesis(genesis) => genesis_floor(floor, &start, genesis, at, awake.is_some())?,
        FloorProof::Fork(proof) => {
            let (birth, genesis) = seal_evidence::verify_fork_birth_with_genesis(proof).map_err(|_| invalid())?;
            // The inherited version is logical. An imported stream begins at physical zero.
            if !directory_step::fork_floor_fits(
                birth.imported_root().is_some(), genesis.predecessor_end().0, start.position, at, fork_birth_proves(base, proof),
            ) {
                return Err(invalid());
            }
        }
    }
    Ok(())
}

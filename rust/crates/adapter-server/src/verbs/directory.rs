//! The checks of the directory verbs: heads, seals after a cut, restore chains, the pool feed's position, poll and head
//! replay, sealed changes, pending row dues, the retained footprint and the logical census, and their answers.

use rtdb_adapter_api::status::invalid_request_status;
use rtdb_adapter_api::evidence::recovery_certificate::{self, CellCoverageRead};
use crate::cell::heads::route::BoundHeads;
use crate::protocol::{Verb, release::UnaryAnswer, status::RefusalVerbExt};

use logkeeper_contract::Lsn;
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
        database_id, recovery_coverage: None, class: None, birth: None, audience_salt: None,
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
    if owner_change_evidence(page, through, request.through) && through != page.after { Ok(()) } else { Err(invalid_changes_page()) }
}

/// A page with a certificate has no other proof, and its certificate stands at its end.
fn certified_page(page: &proto::RowChangePage, certificate: &proto::CutCertificate, through: u64) -> Result<(), Status> {
    let others = [page.sealed.is_some(), page.frame.is_some(), page.inherited.is_some()];
    if certificate.version == through && directory_step::none_there(&others) { Ok(()) } else { Err(invalid_changes_page()) }
}

fn change_page_proof(
    page: &proto::RowChangePage, request: crate::protocol::decode::data::SealedChangeRange, cut: &proto::Cut, through: u64,
) -> Result<(), Status> {
    let invalid = invalid_changes_page;
    if page.owner_complete_through.is_some() { return Err(invalid()); }
    if let Some(certificate) = &page.certificate { return certified_page(page, certificate, through); }
    if page.inherited.is_some() {
        rtdb_adapter_api::evidence::certificate::verify_inherited_page(page, request.database.0, request.after).map_err(|_| invalid())?;
    } else if through > 0 {
        sealed_at(page.sealed.as_ref(), page.frame.as_ref(), cut)?;
        seal_kind(page.sealed.as_ref(), proto::SealKind::Exact)?;
    } else if page.sealed.is_some() || page.frame.is_some() {
        return Err(invalid());
    }
    Ok(())
}

/// A sealed page carries its historical Exact seal, the birth record of the history it ends in, or its placed feed certificate.
pub(crate) fn sealed_change_page(
    page: &proto::RowChangePage, request: crate::protocol::decode::data::SealedChangeRange, interests: &InterestIndex,
) -> Result<(), Status> {
    let cut = page.through.as_ref().ok_or_else(invalid_changes_page)?;
    let through = cut.told().map_err(|_| invalid_changes_page())?.position;
    if !change_page_stands(page, request, cut, through) { return Err(invalid_changes_page()); }
    if request.owner_scoped { owner_page(page, request, through)?; } else { change_page_proof(page, request, cut, through)?; }
    change_groups(page, interests, through, false).map(drop)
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
) -> Result<&'a proto::SealedChangesRegistryPin, Status> {
    let invalid = || internal("invalid indexed changes frontier");
    let page = indexed.page.as_ref().ok_or_else(invalid)?;
    let pin = indexed.registry_frontier.as_ref().ok_or_else(invalid)?;
    let cut = pin.cut.as_ref().ok_or_else(invalid)?;
    let at = cut.told().map_err(|_| invalid())?.position;
    if !request.indexed || pin.digest.len() != 32 || page.through.as_ref() != Some(cut)
        || !directory_step::within_window(at, request.after, rtdb_typed::interest::INDEXED_CHANGE_WINDOW)
    {
        return Err(invalid());
    }
    sealed_change_page(page, request, interests)?;
    Ok(pin)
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
    let previous = indexed_sealed_change_page(prefix, request, interests)?;
    let before = previous.cut.as_ref().ok_or_else(invalid)?.told().map_err(|_| invalid())?;
    let pin = terminal.registry_pin.as_ref().ok_or_else(invalid)?;
    let cut = pin.cut.as_ref().ok_or_else(invalid)?;
    let at = cut.told().map_err(|_| invalid())?;
    if at.database != before.database || !follows(at.position, before.position)
        || !directory_step::is_new_pin(cut.time_micros.is_some(), pin.digest.len(), pin.digest == previous.digest)
        || !directory_step::within_window(at.position, request.after, rtdb_typed::interest::INDEXED_CHANGE_WINDOW)
        || request.through.is_some_and(|target| at.position > target)
    {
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
    if own_cut(retained.floor.as_ref(), database_id).is_some_and(|floor| retained.collected_before <= floor.position) {
        Ok(())
    } else {
        Err(internal("invalid adapter retained floor"))
    }
}

fn invalid_floors() -> Status { internal("invalid adapter restorable floors") }

/// The marker of the restore that opened an incarnation, or none of one that a birth opened. Its floor lies at or below the
/// one of the database.
fn opened_by(entry: &proto::IncarnationFloor, database_id: &[u8], database: u64) -> Result<Option<u64>, Status> {
    use proto::incarnation::Opened;
    let floor = own_cut(entry.floor.as_ref(), database_id).ok_or_else(invalid_floors)?;
    if floor.position > database { return Err(invalid_floors()); }
    match entry.incarnation.as_ref().and_then(|incarnation| incarnation.opened.as_ref()) {
        Some(Opened::Birth(_)) => Ok(None),
        Some(Opened::RestoredAt(marker)) if *marker > 0 => Ok(Some(*marker)),
        _ => Err(invalid_floors()),
    }
}

/// What opened a retired incarnation, where `newer` opened the one before it in the list.
fn retired_by(entry: &proto::IncarnationFloor, newer: Option<u64>, database_id: &[u8], database: u64) -> Result<Option<u64>, Status> {
    let retirement = entry.retired.as_ref().ok_or_else(invalid_floors)?;
    let cap = own_cut(retirement.cap.as_ref(), database_id).ok_or_else(invalid_floors)?;
    if !directory_step::retires(newer, retirement.marker, cap.position, retirement.marker_version) { return Err(invalid_floors()); }
    let opened = opened_by(entry, database_id, database)?;
    if directory_step::opens_before(opened, retirement.marker) { Ok(opened) } else { Err(invalid_floors()) }
}

/// The floors are well formed for `database_id`: every cut names it, the live incarnation comes first and only
/// first, every retired one names the restore that retired it, whose marker opened the incarnation before it in the
/// list and lies above both its cap and the retired incarnation's own opening, no floor lies above the database's own,
/// and the promotable targets are other databases' ids, ascending.
pub(crate) fn restorable_floors_reply(database_id: &[u8], floors: &proto::RestorableFloors) -> Result<(), Status> {
    let database = own_cut(floors.database_floor.as_ref(), database_id).ok_or_else(invalid_floors)?.position;
    let (live, retired) = floors.incarnations.split_first().ok_or_else(invalid_floors)?;
    if live.retired.is_some() { return Err(invalid_floors()); }
    let newest = opened_by(live, database_id, database)?;
    retired.iter().try_fold(newest, |newer, entry| retired_by(entry, newer, database_id, database))?;
    if !floors.targets.iter().is_sorted_by(|before, after| before < after)
        || floors.targets.iter().any(|target| target.len() != 16 || target.as_ref() == database_id)
    {
        return Err(invalid_floors());
    }
    Ok(())
}

pub(crate) fn logical_census_batch_reply(
    request: &proto::LogicalCensusRequest, entries: &[proto::LogicalCensusEntry],
) -> Result<(), Status> {
    let invalid = || internal("invalid adapter logical census batch");
    if entries.len() != request.databases.len() { return Err(invalid()); }
    for (query, entry) in request.databases.iter().zip(entries) {
        if entry.database_id != query.database_id { return Err(invalid()); }
        logical_census_reply(query, entry.outcome.as_ref().ok_or_else(invalid)?)?;
    }
    Ok(())
}

fn require_census(valid: bool) -> Result<(), Status> {
    if valid { Ok(()) } else { Err(internal("invalid adapter logical census")) }
}

fn registered(version: u32, digest: &[u8]) -> bool { version != 0 && digest.len() == 32 }

fn log_cut_stands(request: &proto::LogicalCensusQuery, cut: Option<&proto::LogCut>) -> bool {
    cut.is_none_or(|cut| cut.database_id == request.database_id && directory_step::log_cut_told(cut.log_position, cut.time_micros.is_some()))
}

fn totals_stand(totals: &proto::CensusTotals) -> bool {
    let missing = [totals.live_keys.is_none(), totals.logical_key_bytes.is_none(), totals.logical_value_bytes.is_none(), totals.index_bytes.is_none()];
    let moments = [&totals.live_keys_moment, &totals.logical_key_bytes_moment, &totals.logical_value_bytes_moment, &totals.index_bytes_moment];
    directory_step::none_there(&missing) && moments.iter().all(|moment| moment.len() == 16)
}

fn counters_stand(groups: &proto::logical_census::Groups) -> bool {
    groups.counters.iter().is_sorted_by(|before, after| before.name < after.name)
        && groups.counters.iter().all(|counter| !counter.name.is_empty()
            && counter.value.is_some() && counter.moment.len() == 16
            && groups.groups.binary_search_by(|group| group.name.cmp(&counter.name)).is_err())
}

fn groups_stand(groups: &proto::logical_census::Groups) -> bool {
    groups.ungrouped.as_ref().is_some_and(totals_stand)
        && directory_step::entries_fit(groups.groups.len(), groups.counters.len(), rtdb_format::census::MAX_CENSUS_ENTRIES)
        && groups.groups.iter().all(|group| !group.name.is_empty() && group.totals.as_ref().is_some_and(totals_stand))
        && groups.groups.iter().is_sorted_by(|before, after| before.name < after.name)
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
    require_census(scope.writer_epoch != 0 && retry_key(&held.retry_key).is_ok())
}

fn moved_head(request: &proto::LogicalCensusQuery, changed: &proto::logical_census_entry::HeadChanged) -> Result<(), Status> {
    require_census(directory_step::head_moved(request.expected_head_version, changed.current_head_version)
        && registered(changed.register_version, &changed.register_digest))?;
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
        && registered(census.register_version, &census.register_digest))?;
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
    match (bound, BoundReason::try_from(footprint.bound_reason)) {
        (Some(bound), Ok(reason)) => matches!(bound, Bound::Exact(_)) == (reason == BoundReason::Unspecified),
        _ => false,
    }
}

fn footprint_stands(entry: &proto::RetainedFootprintEntry, footprint: &proto::RetainedFootprint) -> bool {
    let own = |cut: Option<&proto::Cut>| cut.is_some_and(|cut| cut.database_id == entry.database_id);
    entry.database_id.len() == 16 && footprint.head_version != 0
        && own(footprint.restorable_floor.as_ref()) && own(footprint.cut.as_ref())
        && directory_step::covers_time(footprint.order_time_micros, footprint.cut.as_ref().and_then(|cut| cut.time_micros))
        && bound_told(footprint)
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
    if evidence.version == 0 && directory_step::none_there(&stated) && refusal_told(refused) { Ok(()) } else { Err(invalid_head()) }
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
fn head_restores(head: &PlacedHead<'_>, awake: Option<&logkeeper_contract::SegmentGenesis>, facts: &dyn FrameFacts) -> Result<(), Status> {
    restorable_floor(head.cut, head.floor, awake, facts)?;
    match &head.evidence.last_restore {
        Some(last_restore) => head_last_restore(&head.query.database_id, head.placed, head.cut, last_restore, awake, facts),
        None => Ok(()),
    }
}

fn awake_head(head: &PlacedHead<'_>, awake: &proto::AwakeHead, facts: &dyn FrameFacts) -> Result<(), Status> {
    let sealed = awake.sealed.as_ref().ok_or_else(invalid_head)?;
    let (genesis, seal) = crate::protocol::seal_evidence::decode(sealed, None).map_err(|_| invalid_head())?;
    if seal.is_some() || genesis.predecessor_end().0 != head.at
        || genesis.db.db.0.to_be_bytes().as_slice() != head.query.database_id.as_ref()
    {
        return Err(invalid_head());
    }
    head_restores(head, Some(&genesis), facts)
}

fn parked_head(head: &PlacedHead<'_>, parked: &proto::ParkedHead, facts: &dyn FrameFacts) -> Result<(), Status> {
    use crate::protocol::seal_evidence::{parked_fence, verify_parked_exact};
    use proto::parked_head::Evidence;
    if parked.chain.len() != 32 || parked.through != head.at { return Err(invalid_head()); }
    head_restores(head, None, facts)?;
    match &parked.evidence {
        Some(Evidence::Exact(_)) => verify_parked_exact(head.evidence).map(drop).map_err(|_| invalid_head()),
        Some(Evidence::FenceBacked(_)) => parked_fence(head.evidence).map(drop).map_err(|_| invalid_head()),
        None => Ok(()),
    }
}

/// The epoch of a head is one that its version reached, and its frame digest is whole and behind a first record.
fn head_numbers_stand(evidence: &proto::HeadEvidence, writer_epoch: u64, at: u64) -> bool {
    writer_epoch != 0 && writer_epoch <= evidence.version
        && evidence.frame_digest.as_ref().is_none_or(|digest| digest.len() == 32 && at != 0)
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
    if !head_numbers_stand(evidence, scope.writer_epoch, at) { return Err(invalid()); }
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

/// A database that was created has the floor of its own genesis, if it has a genesis floor, and none of a fork.
fn created_head(
    writer_epoch: u64, version: u64, floor: &proto::RestorableFloor, genesis: &logkeeper_contract::SegmentGenesis,
) -> Result<(), Status> {
    use proto::restorable_floor::Evidence;
    let own = match &floor.evidence {
        Some(Evidence::ForkBirth(_)) => false,
        Some(Evidence::Genesis(start)) => start.segment_id.is_empty()
            || start.segment_id.as_ref() == genesis.id().0.to_be_bytes().as_slice(),
        _ => true,
    };
    if writer_epoch <= version && own { Ok(()) } else { Err(invalid_birth()) }
}

/// A fork has no genesis floor, and the birth in its floor is the one of its head.
fn forked_head(floor: &proto::RestorableFloor, fork: rtdb_history::lineage::ForkedBirth) -> Result<(), Status> {
    use proto::restorable_floor::Evidence;
    let own = match &floor.evidence {
        Some(Evidence::Genesis(_)) => false,
        Some(Evidence::ForkBirth(proof)) => seal_evidence::verify_fork_birth(proof).is_ok_and(|birth| birth == fork),
        _ => true,
    };
    if own { Ok(()) } else { Err(invalid_birth()) }
}

pub(crate) fn head_birth(
    database_id: &[u8], scope: &proto::ServingScope, version: u64, floor: &proto::RestorableFloor, birth: &proto::BirthEvidence,
) -> Result<(), Status> {
    let (header, genesis) = seal_evidence::verify_birth(birth).map_err(|_| invalid_birth())?;
    if header.database().0.as_slice() != database_id || genesis.db.cell.as_str() != scope.cell.as_str() {
        return Err(invalid_birth());
    }
    match header {
        rtdb_history::lineage::Birth::Created { writer_epoch, .. } => created_head(writer_epoch.0, version, floor, &genesis),
        rtdb_history::lineage::Birth::Forked(fork) => forked_head(floor, fork),
    }
}

/// The marker and the cap of a restore of this database.
fn restore_marks(database_id: &[u8], last_restore: &proto::LastRestoreEvidence) -> Option<(Named, Named)> {
    let marker = own_cut(last_restore.marker.as_ref(), database_id)?;
    let cap = own_cut(last_restore.cap.as_ref(), database_id)?;
    directory_step::restore_told(marker.position, marker.time_micros, cap.position, cap.time_micros).then_some((marker, cap))
}

pub(crate) fn head_last_restore(
    database_id: &[u8], scope: &proto::ServingScope, cut: &proto::Cut,
    last_restore: &proto::LastRestoreEvidence, awake: Option<&logkeeper_contract::SegmentGenesis>,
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
    if fields.marker_position.0 != marker.position
        || fields.cap_position.0 != cap.position
        || fields.cap_time_micros != cap.time_micros
        || genesis.db.cell.as_str() != scope.cell.as_str()
        || (marker.position > cut.position && awake != Some(&genesis))
    {
        return Err(invalid());
    }
    Ok(())
}

fn invalid_floor() -> Status { internal("invalid adapter restorable floor") }

/// An Exact floor holds the frame at its own version. One above the cut of the head is in the log that the head opened.
fn exact_floor(
    cut: &proto::Cut, floor: &proto::RestorableFloor, exact: &proto::SealEvidence, at: u64,
    awake: Option<&logkeeper_contract::SegmentGenesis>, facts: &dyn FrameFacts,
) -> Result<(), Status> {
    let start = floor.cut.as_ref().and_then(|start| start.position).filter(|start| *start > 0).ok_or_else(invalid_floor)?;
    if exact.kind != proto::SealKind::Exact as i32 { return Err(invalid_floor()); }
    let frame = floor.exact_frame.as_ref().ok_or_else(invalid_floor)?;
    let held = seal_evidence::exact_floor_frame(&cut.database_id, start, exact, frame, facts).map_err(|_| invalid_floor())?;
    let (genesis, _) = seal_evidence::decode(exact, None).map_err(|_| invalid_floor())?;
    if held.0 > at && awake != Some(&genesis) { Err(invalid_floor()) } else { Ok(()) }
}

/// Whether a genesis floor names its segment by its chain. A database without a log yet names none.
fn genesis_named(genesis: &proto::GenesisStart, awake: bool, at: u64) -> bool {
    match <[u8; 16]>::try_from(genesis.segment_id.as_ref()) {
        Ok(id) => genesis.chain_base.as_ref() == logkeeper_contract::chain_base(
            logkeeper_contract::SegmentId(u128::from_be_bytes(id))).as_slice(),
        Err(_) => !awake && at == 0 && genesis.segment_id.is_empty() && genesis.chain_base.is_empty(),
    }
}

fn genesis_floor(floor: &proto::RestorableFloor, start: &Named, genesis: &proto::GenesisStart, at: u64, awake: bool) -> Result<(), Status> {
    let bare = [start.time_micros.is_some(), floor.exact_frame.is_some()];
    if start.position == 0 && genesis.position == 0 && directory_step::none_there(&bare) && genesis_named(genesis, awake, at) {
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
    cut: &proto::Cut, floor: &proto::RestorableFloor, awake: Option<&logkeeper_contract::SegmentGenesis>,
    facts: &dyn FrameFacts,
) -> Result<(), Status> {
    use proto::restorable_floor::Evidence;
    let invalid = invalid_floor;
    let base = floor_base(cut, floor)?;
    let (start, at) = (base.told().map_err(|_| invalid())?, cut.told().map_err(|_| invalid())?.position);
    match &floor.evidence {
        Some(Evidence::Exact(exact)) => exact_floor(cut, floor, exact, at, awake, facts)?,
        Some(Evidence::Genesis(genesis)) => genesis_floor(floor, &start, genesis, at, awake.is_some())?,
        Some(Evidence::ForkBirth(proof)) => {
            if floor.exact_frame.is_some() { return Err(invalid()); }
            let (birth, genesis) = seal_evidence::verify_fork_birth_with_genesis(proof).map_err(|_| invalid())?;
            // The inherited version is logical. An imported stream begins at physical zero.
            let boundary = if birth.imported_root().is_some() { genesis.predecessor_end().0 } else { start.position };
            if !fork_birth_proves(base, proof) || boundary > at {
                return Err(invalid());
            }
        }
        None => return Err(invalid()),
    }
    Ok(())
}

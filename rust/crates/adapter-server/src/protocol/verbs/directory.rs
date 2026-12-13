//! The checks of the directory verbs: heads, seals after a cut, restore chains, the pool feed's position, poll and head
//! replay, sealed changes, pending row dues, the retained footprint and the logical census, and their answers.

use rtdb_adapter_api::status::invalid_request_status;
use std::collections::BTreeSet;

use logkeeper_contract::Lsn;
use rtdb_adapter_api::evidence::certificate::CutVerifier;
use tonic::Status;

use crate::protocol::{
    APPEND_ENVELOPE, RefusalEffect, interests::InterestIndex, proto, seal_evidence,
    status::{internal_status, limit_exceeded_status},
};
use super::fields::*;

/// A sealed read's page is a read page at exactly the named cut, whose evidence anchors its frame: the frame digest and
/// Exact seal at a positive cut, the genesis alone at position zero.
pub(crate) fn sealed_read_page(page: &proto::ReadPage, database_id: &[u8], at: u64, queries: usize, report_work: bool) -> Result<(), Status> {
    use proto::read_cut_evidence::Anchor;
    let invalid = || internal("invalid adapter sealed read page");
    super::data::read_page(page, queries, report_work)?;
    let cut = page.cut.as_ref().ok_or_else(invalid)?;
    if cut.database_id.as_ref() != database_id || cut.position != at || !page.complete {
        return Err(invalid());
    }
    let evidence = page.evidence.as_ref().ok_or_else(invalid)?;
    match (&evidence.anchor, at) {
        (Some(Anchor::Genesis(_)), 0) if evidence.sealed.is_none() => Ok(()),
        (Some(Anchor::Record(record)), 1..) if record.frame_digest.len() == 32 => {
            sealed(evidence.sealed.as_ref(), at)?;
            seal_kind(evidence.sealed.as_ref(), proto::SealKind::Exact)
        }
        _ => Err(invalid()),
    }
}

/// A sealed page carries its historical Exact seal or its placed feed certificate.
pub(crate) fn sealed_change_page(
    page: &proto::RowChangePage, request: crate::data::decode::SealedChangeRange, interests: &InterestIndex,
) -> Result<(), Status> {
    let invalid = || internal("invalid adapter changes page");
    let cut = page.through.as_ref().ok_or_else(invalid)?;
    let through = cut.position;
    if page.after != request.after
        || page.after_event.is_some()
        || page.through_event.is_some()
        || cut.database_id.as_ref() != request.database.0.as_slice()
        || request.through.is_some_and(|target| through > target)
        || through < page.after
        || (request.limit_groups != 0 && page.groups.len() > request.limit_groups as usize)
    {
        return Err(invalid());
    }
    if request.owner_scoped {
        if !owner_change_evidence(page, through, request.through, request.owner_tenancy)
            || (through == page.after && rtdb_adapter_api::evidence::certificate::idle_owner_page_time(page).is_none())
        {
            return Err(invalid());
        }
        return change_groups(page, interests, through, false);
    }
    if page.owner_complete_through.is_some() || page.tenancy_boundary { return Err(invalid()); }
    if let Some(certificate) = &page.certificate {
        if certificate.version != through || page.sealed.is_some() || page.frame.is_some() || page.frame_sealed.is_some()
            || page.placement_boundary && page.after.checked_add(1) != Some(through)
        {
            return Err(invalid());
        }
    } else if page.placement_boundary {
        return Err(invalid());
    } else if through > 0 {
        sealed(page.sealed.as_ref(), through)?;
        seal_kind(page.sealed.as_ref(), proto::SealKind::Exact)?;
    } else if page.sealed.is_some() {
        return Err(invalid());
    }
    change_groups(page, interests, through, false)
}

/// Owner pages carry their own proof of completeness or a dedicated boundary proof.
pub(super) fn owner_change_evidence(
    page: &proto::RowChangePage, through: u64, limit: Option<u64>,
    tenancy: Option<rtdb_history::certificate::OwnerTenancy>,
) -> bool {
    let certified = if page.placement_boundary || page.tenancy_boundary {
        page.placement_boundary != page.tenancy_boundary
            && page.owner_complete_through.is_none()
            && (!page.tenancy_boundary || page.groups.is_empty())
            && page.after.checked_add(1) == Some(through)
            && page.certificate.as_ref().is_some_and(|certificate| certificate.version == through)
    } else {
        page.certificate.is_none() && page.owner_complete_through.as_ref().is_some_and(|progress| {
            progress.version >= through && limit.is_none_or(|target| progress.version <= target)
                && progress.certificate.as_ref().is_some_and(|proof| proof.version == progress.version)
                && progress.time_micros.is_some() == progress.time_witness.is_some()
                && progress.tenancy == tenancy.map(rtdb_adapter_api::evidence::certificate::encode_owner_tenancy)
                && (progress.tenancy.is_none() || progress.certificate.as_ref().is_some_and(|proof| proof.tenancy.is_some()))
        })
    };
    certified && page.sealed.is_none() && page.frame.is_none() && page.frame_sealed.is_none()
        && page.range_completeness.is_empty()
}

pub(crate) fn indexed_sealed_change_page<'a>(
    indexed: &'a proto::IndexedSealedChangesPage, request: crate::data::decode::SealedChangeRange, interests: &InterestIndex,
) -> Result<&'a proto::SealedChangesRegistryPin, Status> {
    let invalid = || internal("invalid indexed changes frontier");
    let page = indexed.page.as_ref().ok_or_else(invalid)?;
    let pin = indexed.registry_frontier.as_ref().ok_or_else(invalid)?;
    let cut = pin.cut.as_ref().ok_or_else(invalid)?;
    if !request.indexed || pin.digest.len() != 32 || page.through.as_ref() != Some(cut)
        || cut.position > request.after.saturating_add(rtdb_typed::interest::INDEXED_CHANGE_WINDOW)
    {
        return Err(invalid());
    }
    sealed_change_page(page, request, interests)?;
    Ok(pin)
}

pub(crate) fn sealed_registry_changed(
    terminal: &proto::SealedChangesRegistryChanged, request: crate::data::decode::SealedChangeRange, interests: &InterestIndex,
) -> Result<(), Status> {
    let invalid = || internal("invalid sealed registry change");
    let prefix = terminal.prefix.as_ref().ok_or_else(invalid)?;
    let previous = indexed_sealed_change_page(prefix, request, interests)?;
    let previous_cut = previous.cut.as_ref().ok_or_else(invalid)?;
    let pin = terminal.registry_pin.as_ref().ok_or_else(invalid)?;
    let cut = pin.cut.as_ref().ok_or_else(invalid)?;
    if cut.database_id != previous_cut.database_id || previous_cut.position.checked_add(1) != Some(cut.position)
        || cut.time_micros.is_none() || pin.digest.len() != 32 || pin.digest == previous.digest
        || cut.position > request.after.saturating_add(rtdb_typed::interest::INDEXED_CHANGE_WINDOW)
        || request.through.is_some_and(|target| cut.position > target)
    {
        return Err(invalid());
    }
    sealed(terminal.sealed.as_ref(), cut.position)?;
    seal_kind(terminal.sealed.as_ref(), proto::SealKind::Exact)
}

/// The most databases one heads read names.
pub(crate) const MAX_HEADS: usize = 1024;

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
    require_limit(
        intervals.len() <= rtdb_log::feed_key::MAX_FEED_INTERVALS,
        proto::refusal::LimitKind::FeedIntervals,
        rtdb_log::feed_key::MAX_FEED_INTERVALS as u64,
        "invalid adapter pool feed intervals",
    )?;
    let mut seen = BTreeSet::new();
    for interval in intervals {
        require_limit(
            interval.start.len() <= rtdb_log::feed_key::MAX_FEED_KEY
                && interval.end.as_ref().is_none_or(|end| end.len() <= rtdb_log::feed_key::MAX_FEED_KEY),
            proto::refusal::LimitKind::FeedKeyBytes,
            rtdb_log::feed_key::MAX_FEED_KEY as u64,
            "invalid adapter pool feed intervals",
        )?;
        require(
            feed_interval(interval) && seen.insert((&interval.start, &interval.end)),
            "invalid adapter pool feed intervals",
        )?;
    }
    Ok(())
}

pub(crate) fn restore_chain_reply(
    request: crate::cell::decode::DecodedRestoreChain, page: &proto::RestoreChainPage, verifier: Option<&'static dyn CutVerifier>,
) -> Result<(), Status> {
    let invalid = || internal("invalid adapter restore chain page");
    seal_evidence::verify_restore_chain_reply(&request.database.0, request.from_marker.map(std::num::NonZeroU64::get), page, verifier)
        .map_err(|_| invalid())?;
    Ok(())
}

pub(crate) fn retained_floor_reply(database_id: &[u8], retained: &proto::RetainedFloor) -> Result<(), Status> {
    if retained.floor.as_ref().is_some_and(|floor| {
        floor.database_id.as_ref() == database_id && retained.collected_before <= floor.position
    }) {
        Ok(())
    } else {
        Err(internal("invalid adapter retained floor"))
    }
}

/// The floors are well formed for `database_id`: every cut names it, the live incarnation comes first and only
/// first, every retired one names the restore that retired it, whose marker opened the incarnation before it in the
/// list and lies above both its cap and the retired incarnation's own opening, no floor lies above the database's own,
/// and the promotable targets are other databases' ids, ascending.
pub(crate) fn restorable_floors_reply(database_id: &[u8], floors: &proto::RestorableFloors) -> Result<(), Status> {
    use proto::incarnation::Opened;
    let invalid = || internal("invalid adapter restorable floors");
    let ours = |cut: Option<&proto::Cut>| cut.filter(|cut| cut.database_id.as_ref() == database_id).map(|cut| cut.position).ok_or_else(invalid);
    let database = ours(floors.database_floor.as_ref())?;
    let (live, retired) = floors.incarnations.split_first().ok_or_else(invalid)?;
    let opened = |entry: &proto::IncarnationFloor| -> Result<Option<u64>, Status> {
        if ours(entry.floor.as_ref())? > database { return Err(invalid()); }
        match entry.incarnation.as_ref().and_then(|incarnation| incarnation.opened.as_ref()) {
            Some(Opened::Birth(_)) => Ok(None),
            Some(Opened::RestoredAt(marker)) if *marker > 0 => Ok(Some(*marker)),
            _ => Err(invalid()),
        }
    };
    if live.retired.is_some() { return Err(invalid()); }
    let mut newer = opened(live)?;
    for entry in retired {
        let retirement = entry.retired.as_ref().ok_or_else(invalid)?;
        let cap = ours(retirement.cap.as_ref())?;
        let marker_version = retirement.marker_version.unwrap_or(retirement.marker);
        if newer != Some(retirement.marker) || cap >= marker_version { return Err(invalid()); }
        newer = opened(entry)?;
        if newer.is_some_and(|marker| marker >= retirement.marker) { return Err(invalid()); }
    }
    let ascending = floors.targets.windows(2).all(|pair| pair[0] < pair[1]);
    if !ascending || floors.targets.iter().any(|target| target.len() != 16 || target.as_ref() == database_id) {
        return Err(invalid());
    }
    Ok(())
}

pub(crate) fn pool_watch_position(
    pool: &str, position: &proto::PoolWatchPosition,
) -> Result<Option<rtdb_cell::pool_feed::FeedPosition>, Status> {
    require(feed_component(&position.cell) && position.pool == pool, "invalid adapter pool watch position scope")?;
    require((1..=rtdb_log::feed_key::MAX_FEED_INTERVALS).contains(&position.intervals.len())
        && position.intervals.iter().all(feed_interval), "invalid adapter pool watch position intervals")?;
    if position.feed_position.is_empty() {
        return Ok(None);
    }
    rtdb_cell::pool_feed::FeedPosition::decode(&position.feed_position).map(Some)
        .map_err(|_| invalid_request_status("invalid adapter pool feed position"))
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

pub(crate) fn logical_census_reply(
    request: &proto::LogicalCensusQuery, outcome: &proto::logical_census_entry::Outcome,
) -> Result<(), Status> {
    use proto::{logical_census::Contents, logical_census_entry::Outcome};
    let invalid = || internal("invalid adapter logical census");
    let identity = |version, digest: &[u8]| version != 0 && digest.len() == 32;
    let valid_totals = |totals: &proto::CensusTotals| {
        totals.live_keys_moment.len() == 16
            && totals.logical_key_bytes_moment.len() == 16
            && totals.logical_value_bytes_moment.len() == 16
            && totals.index_bytes_moment.len() == 16
    };
    match outcome {
        Outcome::HeadChanged(changed) if changed.current_head_version > 0
            && changed.current_head_version != request.expected_head_version
            && identity(changed.register_version, &changed.register_digest) => {
            outcome_cut(changed.current_cut.as_ref(), &request.database_id)?;
            if !changed.current_cut.as_ref().is_some_and(valid_read_cut) { return Err(invalid()); }
            if let Some(held) = &changed.held {
                let scope = serving_scope_reply(held.scope.as_ref(), &request.database_id)?;
                if scope.writer_epoch == 0 || retry_key(&held.retry_key).is_err() { return Err(invalid()); }
            }
            Ok(())
        }
        Outcome::Census(census) if census.head_version == request.expected_head_version
            && identity(census.register_version, &census.register_digest) => {
            outcome_cut(census.cut.as_ref(), &request.database_id)?;
            if !census.cut.as_ref().is_some_and(valid_read_cut) { return Err(invalid()); }
            match census.contents.as_ref() {
                Some(Contents::Unknown(reason)) if *reason == i32::from(proto::CensusUnknown::WriterQuarantined) => Ok(()),
                Some(Contents::Groups(groups)) if groups.ungrouped.as_ref().is_some_and(valid_totals)
                    && groups.groups.len() + groups.counters.len() <= rtdb_format::census::MAX_CENSUS_ENTRIES
                    && groups.groups.iter().all(|group| !group.name.is_empty() && group.totals.as_ref().is_some_and(valid_totals))
                    && groups.groups.windows(2).all(|pair| pair[0].name < pair[1].name)
                    && groups.counters.iter().all(|counter| !counter.name.is_empty()
                        && counter.moment.len() == 16
                        && groups.groups.binary_search_by(|group| group.name.cmp(&counter.name)).is_err())
                    && groups.counters.windows(2).all(|pair| pair[0].name < pair[1].name) => Ok(()),
                _ => Err(invalid()),
            }
        }
        Outcome::Refusal(refusal)
            if refusal.reason.is_some()
                && refusal.recorded_cut.is_none()
                && refusal.effect() != proto::refusal::Effect::Unspecified => Ok(()),
        _ => Err(invalid()),
    }
}

pub(crate) fn footprint_reply(
    request: &proto::RetainedFootprintRequest, databases: &[proto::RetainedFootprintEntry],
) -> Result<(), Status> {
    use proto::{retained_footprint::BoundReason, retained_footprint_entry::Outcome, work_bound::Bound};

    let invalid = || internal("invalid adapter retained footprint");
    if databases.len() != request.databases.len() { return Err(invalid()); }
    for (query, entry) in request.databases.iter().zip(databases) {
        if query.database_id != entry.database_id { return Err(invalid()); }
        match entry.outcome.as_ref() {
            Some(Outcome::Refusal(refusal))
                if refusal.reason.is_some()
                    && refusal.recorded_cut.is_none()
                    && refusal.effect() != proto::refusal::Effect::Unspecified => {}
            Some(Outcome::Footprint(footprint)) => {
                let cut = |cut: Option<&proto::Cut>| cut.is_some_and(|cut| cut.database_id == entry.database_id);
                let bound = footprint.retained_bytes.as_ref().and_then(|bound| bound.bound.as_ref()).ok_or_else(invalid)?;
                let reason = BoundReason::try_from(footprint.bound_reason).map_err(|_| invalid())?;
                if entry.database_id.len() != 16 || footprint.head_version == 0
                    || !cut(footprint.cut.as_ref()) || !cut(footprint.restorable_floor.as_ref())
                    || matches!(bound, Bound::Exact(_)) != (reason == BoundReason::Unspecified)
                {
                    return Err(invalid());
                }
            }
            _ => return Err(invalid()),
        }
    }
    Ok(())
}

pub(crate) fn head_evidence(
    request: &proto::HeadsRequest, heads: &[proto::HeadEvidence], verifier: Option<&'static dyn CutVerifier>,
) -> Result<(), Status> {
    use proto::head_evidence::Head;
    use crate::protocol::seal_evidence::{decode, parked_fence, verify_parked_exact};

    let invalid = || internal("invalid adapter head evidence");
    if heads.len() != request.databases.len() { return Err(invalid()); }
    for (query, evidence) in request.databases.iter().zip(heads) {
        if evidence.database_id != query.database_id { return Err(invalid()); }
        if let Some(Head::Refusal(refused)) = &evidence.head {
            if evidence.version != 0 || evidence.scope.is_some() || evidence.cut.is_some() || evidence.frame_digest.is_some()
                || evidence.restorable_floor.is_some() || evidence.birth.is_some() || evidence.last_restore.is_some()
                || evidence.incarnation_generation.is_some() || evidence.placed_from.is_some() || evidence.placement_mark.is_some()
                || refused.reason.is_none()
                || refused.effect() == proto::refusal::Effect::Unspecified
            { return Err(invalid()); }
            continue;
        }
        let database = query.database_id.as_ref().try_into().map_err(|_| invalid())?;
        use rtdb_adapter_api::evidence::certificate::{ClientState, verify_head_observation};
        let mut state = ClientState::installed(verifier, Default::default());
        verify_head_observation(evidence, database, &mut state).map_err(|_| invalid())?;
        let cut = evidence.cut.as_ref().filter(|cut| cut.database_id == query.database_id).ok_or_else(invalid)?;
        let floor = evidence.restorable_floor.as_ref().ok_or_else(invalid)?;
        let scope = serving_scope_reply(evidence.scope.as_ref(), &query.database_id)?;
        match (&query.incarnation_name, &evidence.incarnation_generation) {
            (None, None) => {}
            (Some(_), Some(generation)) => {
                let bytes: [u8; 16] = generation.as_ref().try_into().map_err(|_| invalid())?;
                let generation = u128::from_be_bytes(bytes);
                let restored = evidence.last_restore.as_ref().and_then(|restore| restore.marker.as_ref())
                    .map_or(0, |marker| marker.position);
                if generation >> 64 == 0 || generation as u64 != restored {
                    return Err(invalid());
                }
            }
            _ => return Err(invalid()),
        }
        let placed = evidence.scope.as_ref().expect("validated scope");
        if scope.writer_epoch == 0 || scope.writer_epoch > evidence.version
            || evidence.frame_digest.as_ref().is_some_and(|digest| digest.len() != 32 || cut.position == 0)
        { return Err(invalid()); }
        if let Some(birth) = &evidence.birth {
            head_birth(&query.database_id, placed, evidence.version, floor, birth, verifier)?;
        }
        match &evidence.head {
            Some(Head::Awake(awake)) => {
                let (genesis, seal) = awake.sealed.as_ref().and_then(|sealed| decode(sealed, None).ok()).ok_or_else(invalid)?;
                if seal.is_some() || genesis.predecessor_end().0 != cut.position
                    || genesis.db.db.0.to_be_bytes().as_slice() != query.database_id.as_ref()
                { return Err(invalid()); }
                restorable_floor(cut, floor, Some(&genesis), verifier)?;
                if let Some(last_restore) = &evidence.last_restore {
                    head_last_restore(&query.database_id, placed, cut, last_restore, Some(&genesis))?;
                }
            }
            Some(Head::Parked(parked)) => {
                if parked.chain.len() != 32 || parked.through != cut.position {
                    return Err(invalid());
                }
                restorable_floor(cut, floor, None, verifier)?;
                if let Some(last_restore) = &evidence.last_restore {
                    head_last_restore(&query.database_id, placed, cut, last_restore, None)?;
                }
                match &parked.evidence {
                    Some(proto::parked_head::Evidence::Exact(_)) => { verify_parked_exact(evidence).map_err(|_| invalid())?; }
                    Some(proto::parked_head::Evidence::FenceBacked(_)) => { parked_fence(evidence).map_err(|_| invalid())?; }
                    None => {}
                }
            }
            _ => return Err(invalid()),
        }
    }
    Ok(())
}

pub(crate) fn head_birth(
    database_id: &[u8], scope: &proto::ServingScope, version: u64, floor: &proto::RestorableFloor, birth: &proto::BirthEvidence,
    verifier: Option<&'static dyn CutVerifier>,
) -> Result<(), Status> {
    use proto::restorable_floor::Evidence;
    let invalid = || internal("invalid adapter head birth evidence");
    let (header, genesis) = seal_evidence::verify_birth(birth, verifier).map_err(|_| invalid())?;
    if header.database().0.as_slice() != database_id || genesis.db.cell.as_str() != scope.cell.as_str() {
        return Err(invalid());
    }
    match header {
        rtdb_history::lineage::Birth::Created { writer_epoch, .. } => {
            if writer_epoch.0 > version || matches!(floor.evidence, Some(Evidence::ForkBirth(_))) {
                return Err(invalid());
            }
            if let Some(Evidence::Genesis(start)) = &floor.evidence
                && !start.segment_id.is_empty()
                && start.segment_id.as_ref() != genesis.id().0.to_be_bytes().as_slice()
            {
                return Err(invalid());
            }
        }
        rtdb_history::lineage::Birth::Forked(fork) => {
            if matches!(floor.evidence, Some(Evidence::Genesis(_))) {
                return Err(invalid());
            }
            if let Some(Evidence::ForkBirth(floor_fork)) = &floor.evidence {
                let floor_birth = seal_evidence::verify_fork_birth(floor_fork, verifier).map_err(|_| invalid())?;
                if floor_birth != fork {
                    return Err(invalid());
                }
            }
        }
    }
    Ok(())
}

pub(crate) fn head_last_restore(
    database_id: &[u8], scope: &proto::ServingScope, cut: &proto::Cut,
    last_restore: &proto::LastRestoreEvidence, awake: Option<&logkeeper_contract::SegmentGenesis>,
) -> Result<(), Status> {
    let invalid = || internal("invalid adapter head last_restore evidence");
    let marker = last_restore.marker.as_ref()
        .filter(|marker| marker.database_id.as_ref() == database_id && marker.position > 0)
        .ok_or_else(invalid)?;
    let cap = last_restore.cap.as_ref()
        .filter(|cap| cap.database_id.as_ref() == database_id)
        .ok_or_else(invalid)?;
    if (cap.position == 0 && cap.time_micros.is_some()) || marker.time_micros != cap.time_micros {
        return Err(invalid());
    }
    let exact = last_restore.sealed.as_ref().ok_or_else(invalid)?;
    let frame = last_restore.frame.as_ref().ok_or_else(invalid)?;
    let opening = last_restore.opening.as_ref().ok_or_else(invalid)?;
    let (fields, genesis) = seal_evidence::verify_restored_opening(database_id, exact, frame, opening)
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

pub(crate) fn restorable_floor(
    cut: &proto::Cut, floor: &proto::RestorableFloor, awake: Option<&logkeeper_contract::SegmentGenesis>,
    verifier: Option<&'static dyn CutVerifier>,
) -> Result<(), Status> {
    use crate::protocol::seal_evidence::decode;
    let invalid = || internal("invalid adapter restorable floor");
    let start = floor.cut.as_ref().filter(|start| start.database_id == cut.database_id)
        .ok_or_else(invalid)?;
    use proto::restorable_floor::Evidence;
    match &floor.evidence {
        Some(Evidence::Exact(exact)) if start.position > 0 && exact.kind == proto::SealKind::Exact as i32 => {
            let frame = floor.exact_frame.as_ref().ok_or_else(invalid)?;
            let at = seal_evidence::exact_floor_frame(&cut.database_id, start.position, exact, frame).map_err(|_| invalid())?;
            let (genesis, _) = decode(exact, None).map_err(|_| invalid())?;
            if at.0 > cut.position && awake != Some(&genesis) { return Err(invalid()); }
        }
        Some(Evidence::Genesis(genesis)) if start.position == 0 && start.time_micros.is_none() && genesis.position == 0 => {
            if floor.exact_frame.is_some() { return Err(invalid()); }
            match <[u8; 16]>::try_from(genesis.segment_id.as_ref()) {
                Ok(id) if genesis.chain_base.as_ref() == logkeeper_contract::chain_base(
                    logkeeper_contract::SegmentId(u128::from_be_bytes(id))).as_slice() => {}
                Err(_) if awake.is_none() && cut.position == 0 && genesis.segment_id.is_empty() && genesis.chain_base.is_empty() => {}
                _ => return Err(invalid()),
            }
        }
        Some(Evidence::ForkBirth(proof)) => {
            if floor.exact_frame.is_some() { return Err(invalid()); }
            if !fork_birth_proves(start, proof, verifier) || start.position > cut.position {
                return Err(invalid());
            }
        }
        _ => return Err(invalid()),
    }
    Ok(())
}

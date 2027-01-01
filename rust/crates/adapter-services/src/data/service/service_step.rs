//! Pure verified decision steps carved from `adapter-services/src/data/service.rs`.
//!
//! Covers authorization prechecks, scan-permit deadline gating, certified read-index
//! admission and position bounds, relayed-page database checks, opening-head and demand
//! counting rules, witness forwarding/mode selection, submit
//! and session frame matching.
//!
//! `verification/verus/cell_idx_engine_steps` mounts this file and `rust/crates/adapter-server` verifies it in place.

#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// Admission outcome for a peer indexed Read before binding the local writer.
#[cfg_attr(verus_keep_ghost, verus_verify)]
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum CertifyAdmit {
    NotRelayed,
    NoRouting,
    Admitted,
}

/// Witness mode attached to a served change feed.
#[cfg_attr(verus_keep_ghost, verus_verify)]
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum FeedWitnessMode {
    Unrouted,
    Origin,
    MissingOrigin,
}

/// Whether catalog-mode authorization must also verify `Right::Read` alongside a non-read/erase right.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out == (!has_capability && !has_pool && !is_read_or_erase),
))]
pub fn needs_scoped_read_check(
    has_capability: bool,
    has_pool: bool,
    is_read_or_erase: bool,
) -> bool {
    !has_capability && !has_pool && !is_read_or_erase
}

/// Whether a caller's capability (if any) holds the required right.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out == (!has_capability || has_right),
))]
pub fn capability_holds_right(has_capability: bool, has_right: bool) -> bool {
    !has_capability || has_right
}

/// Whether a caller's capability (if any) matches the pool being accessed (if pool-routed).
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out == (!has_pool || !has_capability || same_pool),
))]
pub fn capability_matches_pool(has_pool: bool, has_capability: bool, same_pool: bool) -> bool {
    !has_pool || !has_capability || same_pool
}

/// Whether acquiring a scan permit must fail fast because the call deadline already elapsed.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out == (acquire_permit && has_deadline && deadline_reached),
))]
pub fn scan_permit_expired(
    acquire_permit: bool,
    has_deadline: bool,
    deadline_reached: bool,
) -> bool {
    acquire_permit && has_deadline && deadline_reached
}

/// Admission check for `read_index` requiring both a peer relay origin and read-index routing.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        !relayed ==> out is NotRelayed,
        (relayed && !has_routing) ==> out is NoRouting,
        (relayed && has_routing) ==> out is Admitted,
))]
pub fn certify_read_index_admitted(relayed: bool, has_routing: bool) -> CertifyAdmit {
    if !relayed {
        CertifyAdmit::NotRelayed
    } else if !has_routing {
        CertifyAdmit::NoRouting
    } else {
        CertifyAdmit::Admitted
    }
}

/// Whether a relayed page's database id agrees with the certified basis (when one was supplied).
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out == (!has_certified || (has_cut && same_db)),
))]
pub fn relayed_page_database_matches(has_certified: bool, has_cut: bool, same_db: bool) -> bool {
    !has_certified || (has_cut && same_db)
}

/// Whether a read request is an empty head-opening read that should carry `witnessed_hi_micros`.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out == (queries_empty && is_head && !describes),
))]
pub fn is_opening_head_read(queries_empty: bool, is_head: bool, describes: bool) -> bool {
    queries_empty && is_head && !describes
}

/// Whether the serving writer counts certified follower demand on a local catalog answer.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out == (eligible && is_catalog && has_routing),
))]
pub fn counts_writer_certified_demand(
    eligible: bool,
    is_catalog: bool,
    has_routing: bool,
) -> bool {
    eligible && is_catalog && has_routing
}

/// Whether a relayed response attaches the origin witness header for a routed downstream caller.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out == (routed && has_witness),
))]
pub fn relay_witness_forwards(routed: bool, has_witness: bool) -> bool {
    routed && has_witness
}

/// A second header invalidates even a well-formed first witness.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out is None <==> (more || first is None),
        !more ==> out == first,
))]
pub fn single_witness<W>(first: Option<W>, more: bool) -> Option<W> {
    if more { None } else { first }
}

#[cfg_attr(verus_keep_ghost, verus_verify)]
#[derive(Debug, PartialEq, Eq)]
pub struct MissingRelease;

/// The final hop must also have spent a release, even though its client receives no witness.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out is Err <==> checked is None,
        out == Ok(None) <==> checked is Some && !routed,
        checked is Some && routed ==> out == Ok(checked),
))]
pub fn unary_delivery<W>(routed: bool, checked: Option<W>) -> Result<Option<W>, MissingRelease> {
    let forward = relay_witness_forwards(routed, checked.is_some());
    match checked {
        None => Err(MissingRelease),
        Some(witness) => if forward { Ok(Some(witness)) } else { Ok(None) },
    }
}

/// A control window or a batch supplies one fresh round for all its frames when served locally.
#[derive(Clone)]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub enum FrameSource<W> {
    Unrouted,
    Origin(W),
    Forward,
}

/// A relay cannot replace missing peer evidence, even with a witness from an earlier frame.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out is Err <==> source is Forward && arrived is None,
    out == Ok(None) <==> source is Unrouted,
    source matches FrameSource::Origin(fresh) ==> out == Ok(Some(fresh)),
    source is Forward && arrived is Some ==> out == Ok(arrived),
))]
pub fn frame_delivery<W>(source: FrameSource<W>, arrived: Option<W>) -> Result<Option<W>, MissingRelease> {
    match source {
        FrameSource::Unrouted => Ok(None),
        FrameSource::Origin(fresh) => Ok(Some(fresh)),
        FrameSource::Forward => unary_delivery(true, arrived),
    }
}

/// Selects the feed witness mode for a locally served change feed.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        !routed ==> out is Unrouted,
        (routed && has_origin) ==> out is Origin,
        (routed && !has_origin) ==> out is MissingOrigin,
))]
pub fn feed_witness_mode(routed: bool, has_origin: bool) -> FeedWitnessMode {
    if !routed {
        FeedWitnessMode::Unrouted
    } else if has_origin {
        FeedWitnessMode::Origin
    } else {
        FeedWitnessMode::MissingOrigin
    }
}

/// Whether a subsequent submit frame stays on the session's bound database and writer epoch.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out == (same_database && same_epoch),
))]
pub fn submit_frame_matches_session(same_database: bool, same_epoch: bool) -> bool {
    same_database && same_epoch
}

/// A relayed stream may carry only the witness installed at this hop.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out == if routed { installed } else { None },
))]
pub fn stream_witness<W>(routed: bool, installed: Option<W>) -> Option<W> {
    if relay_witness_forwards(routed, installed.is_some()) { installed } else { None }
}

/// A table role can bind only explicit predicates, without schema or all-place reads.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    !out <==> describes || versions || implicit,
))]
pub(super) fn table_read_shape(describes: bool, versions: bool, implicit: bool) -> bool {
    !describes && !versions && !implicit
}

/// The requested delivery format must agree with the authenticated route.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out == Some(true) <==> routed && (relayed || ingress),
    out == Some(false) <==> !routed && !relayed && !ingress,
    out is None <==> routed != (relayed || ingress),
))]
pub(super) fn change_delivery(routed: bool, relayed: bool, ingress: bool) -> Option<bool> {
    let peer = relayed || ingress;
    if routed == peer { Some(peer) } else { None }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out == if eligible && catalog { routing } else { None },
))]
pub(crate) fn demand_route<T>(eligible: bool, catalog: bool, routing: Option<T>) -> Option<T> {
    if counts_writer_certified_demand(eligible, catalog, routing.is_some()) { routing } else { None }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out == if same_database { Ok::<T, ()>(position) } else { Err::<T, ()>(()) },
))]
pub(crate) fn index_position<T>(same_database: bool, position: T) -> Result<T, ()> {
    if same_database { Ok(position) } else { Err(()) }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out <==> !describe && !series,
))]
pub(crate) fn explicit_table_query(describe: bool, series: bool) -> bool {
    !describe && !series
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    match followers { Some((true, route)) => out == Some(route), Some((false, _)) | None => out is None },
))]
pub(crate) fn routing_candidate<T>(followers: Option<(bool, T)>) -> Option<T> {
    match followers { Some((true, route)) => Some(route), Some((false, _)) | None => None }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out == if signed { None } else { bounded },
))]
pub(crate) fn replica_bound<T>(signed: bool, bounded: Option<T>) -> Option<T> {
    if signed { None } else { bounded }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    match round { Ok(bounds) => out == Some(bounds), Err(_) => out is None },
))]
pub(crate) fn opening_round<T, E>(round: Result<T, E>) -> Option<T> {
    match round { Ok(bounds) => Some(bounds), Err(_) => None }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out == if success { Some(view) } else { None },
))]
pub(crate) fn published_view<T>(success: bool, view: T) -> Option<T> {
    if success { Some(view) } else { None }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out == if allowed { routes } else { None },
))]
pub(crate) fn archive_reader<T>(routes: Option<T>, allowed: bool) -> Option<T> {
    if allowed { routes } else { None }
}

#[cfg(all(test, not(verus_keep_ghost)))]
#[test]
fn read_placement_and_delivery_require_matching_evidence() {
    assert_eq!(demand_route(true, false, Some(7)), None);
    assert_eq!(demand_route(true, true, Some(7)), Some(7));
    assert_eq!(index_position(false, 7), Err(()));
    assert!(!explicit_table_query(true, false));
    assert_eq!(routing_candidate(Some((false, 7))), None);
    assert_eq!(replica_bound(true, Some(7)), None);
    assert_eq!(opening_round::<u8, _>(Err(())), None);
    assert_eq!(published_view(false, 7), None);
    assert_eq!(archive_reader(Some(7), false), None);
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out is Forward <==> routed, out is Unrouted <==> !routed,
))]
pub(crate) fn relay_source<T>(routed: bool) -> FrameSource<T> {
    if routed { FrameSource::Forward } else { FrameSource::Unrouted }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out == match authorized { Some(pool) => pool, None => serving },
))]
pub(crate) fn owner_pool<T>(authorized: Option<T>, serving: T) -> T {
    match authorized { Some(pool) => pool, None => serving }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out <==> match grant { Some(allowed) => allowed, None => proved },
))]
pub(crate) fn floor_authority(grant: Option<bool>, proved: bool) -> bool {
    match grant { Some(allowed) => allowed, None => proved }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out == if extra { Err::<T, ()>(()) } else { Ok::<T, ()>(scan) },
))]
pub(crate) fn single_scan<T>(scan: T, extra: bool) -> Result<T, ()> {
    if extra { Err(()) } else { Ok(scan) }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out == if routed { Some(source) } else { None },
))]
pub(crate) fn routed_archive<T>(routed: bool, source: T) -> Option<T> {
    if routed { Some(source) } else { None }
}

#[cfg(all(test, not(verus_keep_ghost)))]
#[test]
fn feed_and_floor_authority_do_not_expand_at_a_relay() {
    assert!(matches!(relay_source::<u8>(true), FrameSource::Forward));
    assert_eq!(owner_pool(Some("remote"), "local"), "remote");
    assert!(!floor_authority(Some(false), true));
    assert!(floor_authority(None, true));
    assert_eq!(single_scan(7, true), Err(()));
    assert_eq!(routed_archive(false, 7), None);
}

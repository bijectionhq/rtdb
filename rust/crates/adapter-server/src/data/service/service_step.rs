//! Pure verified decision steps carved from `adapter-server/src/data/service.rs`.
//!
//! Covers authorization prechecks, scan-permit deadline gating, certified read-index
//! admission and position bounds, relayed-page database checks, opening-head and demand
//! counting rules, join-plan cut validation, witness forwarding/mode selection, submit
//! session frame matching, sealed-read cursor charging, and RPC dispatch grouping.
//!
//! `verification/verus/cell_idx_engine_steps` mounts this file and `rust/crates/adapter-server` verifies it in place.

#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// Admission outcome for a peer `ReadIndex` RPC before binding the local writer.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub enum CertifyAdmit {
    NotRelayed,
    NoRouting,
    Admitted,
}

/// Witness mode attached to a served change feed.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub enum FeedWitnessMode {
    Unrouted,
    Origin,
    MissingOrigin,
}

/// Route family group used by `DataService::dispatch`.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub enum DispatchGroup {
    DataOps,
    ControlOps,
    LifecycleOps,
    Unknown,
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

/// Whether a pool listener supports an optional heads-backed capability (owner feeds or counters).
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out == (is_pool && heads_support),
))]
pub fn listener_heads_feature_supported(is_pool: bool, heads_support: bool) -> bool {
    is_pool && heads_support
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

/// Whether a locally computed join-order plan answered at a compatible database and cut.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out == (same_db && may_leave_ok),
))]
pub fn planned_cut_valid(same_db: bool, may_leave_ok: bool) -> bool {
    same_db && may_leave_ok
}

/// Whether a planned cut position carries a system timestamp (positive log position).
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out == (position > 0),
))]
pub fn planned_cut_has_time(position: u64) -> bool {
    position > 0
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

#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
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

/// Whether a sealed read carries a non-empty continuation cursor that must be memory-charged.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out == (resume_bytes > 0),
))]
pub fn sealed_read_charges_cursor(resume_bytes: usize) -> bool {
    resume_bytes > 0
}

/// Whether a place census request carries its required writer epoch.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out == has_writer_epoch,
))]
pub fn place_census_has_epoch(has_writer_epoch: bool) -> bool {
    has_writer_epoch
}

/// Whether a join-plan request names the same database as the supplied peer read-index basis.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out == same_database,
))]
pub fn plan_database_matches_basis(same_database: bool) -> bool {
    same_database
}

/// Whether a typed read or join-plan request comes from an unrestricted row-visibility reader.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out == is_unrestricted,
))]
pub fn read_visibility_unrestricted(is_unrestricted: bool) -> bool {
    is_unrestricted
}

/// Maps a data-service path category code (`1..=3`) to its top-level dispatch group.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        code == 1u8 ==> out is DataOps,
        code == 2u8 ==> out is ControlOps,
        code == 3u8 ==> out is LifecycleOps,
        (code == 0u8 || code > 3u8) ==> out is Unknown,
))]
pub fn dispatch_group_of(code: u8) -> DispatchGroup {
    match code {
        1 => DispatchGroup::DataOps,
        2 => DispatchGroup::ControlOps,
        3 => DispatchGroup::LifecycleOps,
        _ => DispatchGroup::Unknown,
    }
}

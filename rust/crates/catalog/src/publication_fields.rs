//! The fields of a publication where a slip drops rows that are still read, or replaces a cold manifest on the plan of
//! another root, taken under their own names and types.
//!
//! Each function takes the whole struct apart, without `..`, and builds the other one in the same expression.
//! `verification/verus/told` proves each against the declarations of these messages.

#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

use rtdb_value::{coord::{Lsn, Version}, timestamp::Timestamp};

use crate::named::{DroppedBelow, MarkersBelow, RetryFloor};
use crate::proto::{publication::{ColdEraseSettlement, ColdReplacement, ColdRunBackfill, ColdSuccessor, PlannedMark}, Publication};

/// The numbers that say what a publication was planned over and which rows it may leave out.
#[derive(Clone, Copy)]
pub(crate) struct Bounds {
    /// The log position that the planning catalog had folded through.
    pub(crate) base: Option<Lsn>,
    pub(crate) drop_markers_below: Option<MarkersBelow>,
    /// The version of the erase that the outputs absorb.
    pub(crate) absorbs_erase: Option<Version>,
    pub(crate) dropped_below: Option<DroppedBelow>,
    /// Versions that were superseded at or before it are dropped.
    pub(crate) horizon: Option<Timestamp>,
    /// The same, where the rewrite took every file of the table.
    pub(crate) pruning_horizon: Option<Timestamp>,
    pub(crate) retry_floor: Option<RetryFloor>,
}

/// The plan of a change of a cold archive, every field as it was stored.
#[derive(Clone, Copy)]
pub(crate) struct ColdPlanFields<'a> {
    pub(crate) database: &'a Option<Vec<u8>>,
    pub(crate) schema: &'a Option<String>,
    pub(crate) table: &'a Option<String>,
    /// The digest of the root that the change was planned at.
    pub(crate) root: &'a Option<Vec<u8>>,
    /// The log position of that root.
    pub(crate) through: Option<Lsn>,
    /// The version that it covers.
    pub(crate) frontier: Option<Version>,
    pub(crate) manifest_key: &'a Option<String>,
    pub(crate) manifest: &'a Option<Vec<u8>>,
}

/// The same as its writer has it.
pub(crate) struct ColdPlanRow {
    pub(crate) database: Vec<u8>,
    pub(crate) schema: String,
    pub(crate) table: String,
    pub(crate) root: Vec<u8>,
    pub(crate) through: Lsn,
    pub(crate) frontier: Version,
    pub(crate) manifest_key: String,
    pub(crate) manifest: Vec<u8>,
}

/// Runs that leave the live files for a new cold manifest.
#[derive(Clone, Copy)]
pub(crate) struct ReplacementFields<'a> {
    pub(crate) plan: ColdPlanFields<'a>,
    /// The erase ledgers that the change was planned under.
    pub(crate) planned: &'a Option<PlannedMark>,
    /// The erases that the runs were asked about.
    pub(crate) asked: &'a Option<ColdEraseSettlement>,
}

/// A cold manifest that takes the place of the one that `plan` names.
#[derive(Clone, Copy)]
pub(crate) struct SuccessorFields<'a> {
    pub(crate) plan: ColdPlanFields<'a>,
    /// The key of the new manifest.
    pub(crate) successor_key: &'a Option<String>,
    pub(crate) runs: &'a Vec<ColdRunBackfill>,
    pub(crate) settled: &'a Option<ColdEraseSettlement>,
}

#[cfg(verus_keep_ghost)]
verus! {

pub open spec fn version_told(at: Option<u64>) -> Option<Version> {
    match at { Some(at) => Some(Version(at)), None => None }
}

pub open spec fn position_told(at: Option<u64>) -> Option<Lsn> {
    match at { Some(at) => Some(Lsn(at)), None => None }
}

pub open spec fn time_told(at: Option<i64>) -> Option<Timestamp> {
    match at { Some(at) => Some(Timestamp(at)), None => None }
}

}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == version_told(at)))]
fn version(at: Option<u64>) -> Option<Version> {
    match at { Some(at) => Some(Version(at)), None => None }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == position_told(at)))]
fn position(at: Option<u64>) -> Option<Lsn> {
    match at { Some(at) => Some(Lsn(at)), None => None }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == time_told(at)))]
fn time(at: Option<i64>) -> Option<Timestamp> {
    match at { Some(at) => Some(Timestamp(at)), None => None }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures version_told(out) == at))]
fn version_message(at: Option<Version>) -> Option<u64> {
    match at { Some(at) => Some(at.0), None => None }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures time_told(out) == at))]
fn time_message(at: Option<Timestamp>) -> Option<i64> {
    match at { Some(at) => Some(at.0), None => None }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out.base == position_told(wire.base), out.absorbs_erase == version_told(wire.absorbs_erase),
    out.horizon == time_told(wire.horizon), out.pruning_horizon == time_told(wire.pruning_horizon),
    out.drop_markers_below == (match version_told(wire.drop_markers_below) { Some(at) => Some(MarkersBelow(at)), None => None }),
    out.dropped_below == (match version_told(wire.dropped_below) { Some(at) => Some(DroppedBelow(at)), None => None }),
    out.retry_floor == (match time_told(wire.retry_floor) { Some(at) => Some(RetryFloor(at)), None => None }),
))]
pub(crate) fn bounds(wire: &Publication) -> Bounds {
    let Publication {
        base, drop_markers_below, absorbs_erase, dropped_below, horizon, pruning_horizon, retry_floor, table_oid: _, inputs: _, tail: _,
        outputs: _, derivations: _, retirements: _, rows: _, masked: _, cold_replacement: _, cold_successor: _,
    } = wire;
    Bounds {
        base: position(*base), absorbs_erase: version(*absorbs_erase), horizon: time(*horizon), pruning_horizon: time(*pruning_horizon),
        drop_markers_below: match version(*drop_markers_below) { Some(at) => Some(MarkersBelow(at)), None => None },
        dropped_below: match version(*dropped_below) { Some(at) => Some(DroppedBelow(at)), None => None },
        retry_floor: match time(*retry_floor) { Some(at) => Some(RetryFloor(at)), None => None },
    }
}

/// `wire` planned over `bounds`, in place of any that it carried.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    position_told(out.base) == bounds.base, version_told(out.absorbs_erase) == bounds.absorbs_erase,
    time_told(out.horizon) == bounds.horizon, time_told(out.pruning_horizon) == bounds.pruning_horizon,
    bounds.drop_markers_below == (match version_told(out.drop_markers_below) { Some(at) => Some(MarkersBelow(at)), None => None }),
    bounds.dropped_below == (match version_told(out.dropped_below) { Some(at) => Some(DroppedBelow(at)), None => None }),
    bounds.retry_floor == (match time_told(out.retry_floor) { Some(at) => Some(RetryFloor(at)), None => None }),
    out.table_oid == wire.table_oid, out.inputs == wire.inputs, out.tail == wire.tail, out.outputs == wire.outputs,
    out.derivations == wire.derivations, out.retirements == wire.retirements, out.rows == wire.rows, out.masked == wire.masked,
    out.cold_replacement == wire.cold_replacement, out.cold_successor == wire.cold_successor,
))]
pub(crate) fn planned_over(wire: Publication, bounds: Bounds) -> Publication {
    let Bounds { base, drop_markers_below, absorbs_erase, dropped_below, horizon, pruning_horizon, retry_floor } = bounds;
    let Publication {
        table_oid, inputs, tail, outputs, derivations, retirements, rows, masked, cold_replacement, cold_successor,
        base: _, drop_markers_below: _, absorbs_erase: _, dropped_below: _, horizon: _, pruning_horizon: _, retry_floor: _,
    } = wire;
    Publication {
        table_oid, inputs, tail, outputs, derivations, retirements, rows, masked, cold_replacement, cold_successor,
        base: match base { Some(at) => Some(at.0), None => None },
        drop_markers_below: match drop_markers_below { Some(at) => Some(at.0.0), None => None },
        absorbs_erase: version_message(absorbs_erase),
        dropped_below: match dropped_below { Some(at) => Some(at.0.0), None => None },
        horizon: time_message(horizon),
        pruning_horizon: time_message(pruning_horizon),
        retry_floor: match retry_floor { Some(at) => Some(at.0.0), None => None },
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    *out.plan.database == wire.database, *out.plan.schema == wire.schema, *out.plan.table == wire.table, *out.plan.root == wire.root,
    out.plan.through == position_told(wire.through), out.plan.frontier == version_told(wire.frontier),
    *out.plan.manifest_key == wire.manifest_key, *out.plan.manifest == wire.manifest, *out.planned == wire.planned,
    *out.asked == wire.asked,
))]
pub(crate) fn replacement(wire: &ColdReplacement) -> ReplacementFields<'_> {
    let ColdReplacement { database, schema, table, root, through, frontier, manifest_key, manifest, planned, asked } = wire;
    let plan = ColdPlanFields {
        database, schema, table, root, through: position(*through), frontier: version(*frontier), manifest_key, manifest,
    };
    ReplacementFields { plan, planned, asked }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out.database == Some(plan.database), out.schema == Some(plan.schema), out.table == Some(plan.table), out.root == Some(plan.root),
    out.through == Some(plan.through.0), out.frontier == Some(plan.frontier.0), out.manifest_key == Some(plan.manifest_key),
    out.manifest == Some(plan.manifest), out.planned == Some(planned), out.asked == asked,
))]
pub(crate) fn replacement_message(plan: ColdPlanRow, planned: PlannedMark, asked: Option<ColdEraseSettlement>) -> ColdReplacement {
    let ColdPlanRow { database, schema, table, root, through, frontier, manifest_key, manifest } = plan;
    ColdReplacement {
        database: Some(database), schema: Some(schema), table: Some(table), root: Some(root), through: Some(through.0),
        frontier: Some(frontier.0), manifest_key: Some(manifest_key), manifest: Some(manifest), planned: Some(planned),
        asked,
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    *out.plan.database == wire.database, *out.plan.schema == wire.schema, *out.plan.table == wire.table, *out.plan.root == wire.root,
    out.plan.through == position_told(wire.through), out.plan.frontier == version_told(wire.frontier),
    *out.plan.manifest_key == wire.manifest_key, *out.plan.manifest == wire.manifest,
    *out.successor_key == wire.successor_key, *out.runs == wire.runs, *out.settled == wire.settled,
))]
pub(crate) fn successor(wire: &ColdSuccessor) -> SuccessorFields<'_> {
    let ColdSuccessor {
        database, schema, table, root, through, frontier, manifest_key, manifest, successor_key, runs, settled,
    } = wire;
    let plan = ColdPlanFields {
        database, schema, table, root, through: position(*through), frontier: version(*frontier), manifest_key, manifest,
    };
    SuccessorFields { plan, successor_key, runs, settled }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out.database == Some(plan.database), out.schema == Some(plan.schema), out.table == Some(plan.table), out.root == Some(plan.root),
    out.through == Some(plan.through.0), out.frontier == Some(plan.frontier.0), out.manifest_key == Some(plan.manifest_key),
    out.manifest == Some(plan.manifest), out.successor_key == Some(successor_key), out.runs == runs, out.settled == settled,
))]
pub(crate) fn successor_message(
    plan: ColdPlanRow, successor_key: String, runs: Vec<ColdRunBackfill>, settled: Option<ColdEraseSettlement>,
) -> ColdSuccessor {
    let ColdPlanRow { database, schema, table, root, through, frontier, manifest_key, manifest } = plan;
    ColdSuccessor {
        database: Some(database), schema: Some(schema), table: Some(table), root: Some(root), through: Some(through.0),
        frontier: Some(frontier.0), manifest_key: Some(manifest_key), manifest: Some(manifest), successor_key: Some(successor_key),
        runs, settled,
    }
}

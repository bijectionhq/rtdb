#[path = "join_step.rs"]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod join_step;

use join_step::{BuildSide, Rows};
use rtdb_fold_persisted::snapshot::Snapshot;
use rtdb_plan::{JoinKind, QualifiedTable, Relation, RelationNode};
use {rtdb_value::error::Result, rtdb_storage_encoding::id::TableRef};
use crate::{execution::Execution, invalid};

fn size_error() -> rtdb_value::error::Anomaly { invalid(crate::errors::JOIN_SIZE,"Join output or comparator metadata exceeds supported allocation bounds") }

pub(crate) fn build_left(left: &Relation,right: &Relation,kind: JoinKind,execution: &Execution) -> Result<bool> {
    match join_step::build_side(kind) {
        BuildSide::Fixed(left) => Ok(left),
        BuildSide::Fewer { level } => Ok(join_step::left_has_fewer(level, row_count(left,execution)?, row_count(right,execution)?)),
        BuildSide::Neither => Err(invalid(crate::errors::JOIN_KIND,"Cross join has no hash build side")),
    }
}

/// The count as the planner reads it: `i64::MAX` where nothing is known.
fn told(rows: Rows) -> Result<i64> {
    match rows {
        Rows::Unknown => Ok(i64::MAX),
        Rows::TooMany => Err(size_error()),
        Rows::Total(rows) => Ok(rows),
    }
}

/// Counts `table` over the partitions of its database until `count` leaves no total.
fn scan_rows(table: &QualifiedTable,execution: &Execution,count: fn(i64,&Snapshot,&TableRef) -> Rows) -> Result<i64> {
    let partitions = execution.context.catalog.database(&table.database)?.snapshots();
    let mut rows = join_step::before_partitions(partitions.len());
    for partition in partitions {
        let Rows::Total(total) = rows else { break };
        rows = count(total, partition, &table.table);
    }
    told(rows)
}

fn flushed_rows(partition: &Snapshot,table: &TableRef) -> Option<i64> {
    partition.table_catalog().metadata(table).map(|meta| meta.row_count)
}

fn add_flushed(total: i64,partition: &Snapshot,table: &TableRef) -> Rows {
    join_step::after_flushed(total, flushed_rows(partition, table))
}

fn add_held(total: i64,partition: &Snapshot,table: &TableRef) -> Rows {
    let live = partition.iter_segments(table).map(|segment| i64::from(segment.row_count())).sum::<i64>();
    join_step::after_partition(total, flushed_rows(partition, table), live)
}

fn row_count(relation: &Relation,execution: &Execution) -> Result<i64> {
    match relation.node() {
        RelationNode::Values { rows } => told(join_step::literal_rows(rows.len())),
        RelationNode::Scan(scan) => scan_rows(&scan.table.name, execution, add_flushed),
        RelationNode::Project { input,.. } | RelationNode::Extend { input,.. } | RelationNode::Rename { input,.. } | RelationNode::Filter { input,.. } => row_count(input,execution),
        RelationNode::Reference { binding } => row_count(&binding.relation,execution),
        RelationNode::Let { body,.. } => row_count(body,execution),
        _ => Ok(i64::MAX),
    }
}

/// The rows a join input holds at most: its tables' flushed block rows and live rows, or `i64::MAX` where it can't tell.
pub(crate) fn rows_at_most(relation: &Relation,execution: &Execution) -> Result<i64> {
    match relation.node() {
        RelationNode::Scan(scan) => scan_rows(&scan.table.name, execution, add_held),
        RelationNode::Project { input,.. } | RelationNode::Extend { input,.. } | RelationNode::Rename { input,.. } | RelationNode::Filter { input,.. } => rows_at_most(input,execution),
        RelationNode::Values { rows } => told(join_step::literal_rows(rows.len())),
        _ => Ok(i64::MAX),
    }
}

#[cfg(test)]
#[path = "join_empty_page_tests.rs"]
mod tests;

//! The one decision of what a client's write may touch.
//!
//! Every write of a client is cleared here, whichever way it arrives, and the judge and the writer's staging take only
//! what this module cleared: [`Admitted`] for a typed submission, [`Cleared`] for the effects of either kind. A new way
//! in has no other source for them. The database's own writes carry a value of their own, which only the writer makes.

#[path = "client_write_step.rs"]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod client_write_step;
use rtdb_typed_model::{
    client_write::{gate::{may_maintain, may_name, may_touch, Act, Caller, Owner, UnitName, UnitUse}, owner},
    erase::binding::BoundUnit, model::TableName, submit::{supplied_units, Mutation, Refusal, SWEEP_PRINCIPAL, Submit},
};
use client_write_step::{self as step, Reach};

use rtdb_domain::typed_tables::untyped_may_write;
use rtdb_value::{hash::Digest, id::TableRef, key_id::names_receipt_dependency};

fn unit_name(unit: &[u8]) -> UnitName {
    if names_receipt_dependency(unit) { return UnitName::Receipt; }
    if BoundUnit::from_bytes(unit).is_some() { return UnitName::Binding; }
    UnitName::Free
}

/// Effects whose tables this module admitted.
#[derive(Clone, Copy, Debug)]
pub struct Cleared(());

/// A typed submission whose every operation this module admitted for its principal.
#[derive(Clone, Copy, Debug)]
pub struct Admitted<'a> {
    principal: Digest,
    submit: &'a Submit,
}

impl<'a> Admitted<'a> {
    pub fn principal(&self) -> Digest { self.principal }
    pub fn submit(&self) -> &'a Submit { self.submit }
    /// What the writes that the judge decides for this submission are staged under.
    pub fn cleared(&self) -> Cleared { Cleared(()) }
}

fn reach(op: &Mutation) -> Reach<&TableName> {
    match op {
        Mutation::Define(def) | Mutation::DefineGoverned { def, .. } | Mutation::DefineWithCoverage { def, .. }
        | Mutation::PrepareIndex { def, .. } => step::definition(&def.table),
        Mutation::DropTable { table, .. } => step::drop_table(table),
        Mutation::Put { table, .. } | Mutation::PutBound { table, .. } => put_reach(table, op),
        Mutation::Delete { table, .. } | Mutation::Retract { table, .. } => step::removal(table),
        Mutation::InstantSeries(edit) => step::series(&edit.table),
        Mutation::AtomicAdd(rtdb_typed_model::submit::AtomicAdd { table, .. }) => step::counter(table),
        Mutation::SweepExpired(_) | Mutation::ReclaimBounds(_) | Mutation::SeedBound(_) | Mutation::ExpireIndexStage(_) => Reach::Maintenance,
        Mutation::Erase(_) | Mutation::RowDeadline(_) | Mutation::RequireUnique(_) | Mutation::Interest(_)
        | Mutation::Fence(_) | Mutation::SetGlobal { .. } | Mutation::AddOwnerCounter(_) | Mutation::SettleOwnerCounter(_) => Reach::NoTable,
    }
}

fn put_reach<'a>(table: &'a TableName, op: &Mutation) -> Reach<&'a TableName> {
    step::put(table, matches!(op, Mutation::PutBound { .. }))
}

fn typed_may(table: &TableName, act: Act) -> bool { step::typed_permission(owner(&table.schema, &table.name), act) }

fn admits(op: &Mutation) -> bool {
    let used = if matches!(op, Mutation::Erase(_)) { UnitUse::Erase } else { UnitUse::Attach };
    let table = match reach(op) {
        Reach::Table(table, act) => typed_may(table, act),
        Reach::Maintenance | Reach::NoTable => true,
    };
    table && supplied_units(op).into_iter().flatten().all(|unit| may_name(used, unit_name(unit)))
}

/// Admits all operations of the principal's submission. A maintenance page must stand alone and belong to the writer.
pub fn admit(principal: Digest, submit: &Submit) -> Result<Admitted<'_>, Refusal> {
    let page = submit.sweep_entries().is_some() || submit.bound_reclaim().is_some() || submit.bound_seed().is_some()
        || submit.index_stage_expiry().is_some();
    if !may_maintain(principal == SWEEP_PRINCIPAL, page)
        && let Some(mutation) = submit.all_ops().position(|op| matches!(reach(op), Reach::Maintenance))
    {
        return Err(Refusal::InvalidMutation { mutation });
    }
    if let Some(mutation) = submit.ops.iter().position(|op| !admits(op)) {
        return Err(Refusal::InvalidMutation { mutation });
    }
    Ok(Admitted { principal, submit })
}

/// Clears the untyped effects that declare or write `tables`, unless one of them is not an untyped client's to write. Such
/// a table has no unit index, so its rows name no unit, and the caller refuses the column of the units.
pub fn clear_untyped<'t>(tables: impl IntoIterator<Item = &'t TableRef>) -> Option<Cleared> {
    step::clear(tables.into_iter().all(untyped_may_write), Cleared(()))
}

#[cfg(test)]
mod tests {
    use rtdb_typed_model::client_write::{keeps_version, owner};
    use super::*;

    /// Every row of `verification/rtdb/TRACE.md`, "State that only RTDB writes", by its name.
    #[test]
    fn each_table_that_the_proofs_reserve_has_its_owner() {
        for (schema, name, expected) in [
            ("rtdb", "receipts", Owner::Engine), ("rtdb", "batches", Owner::Engine), ("rtdb", "row_deadlines", Owner::Engine),
            ("store", "group_counts", Owner::Engine), ("xt", "erased_units", Owner::Engine), ("xt", "count_constraints", Owner::Engine),
            ("xt", "index_router_models", Owner::Engine), ("information_schema", "columns", Owner::Engine),
            ("pg_catalog", "pg_class", Owner::Engine), ("rtdb", "_tables", Owner::Registry), ("app", "_tables", Owner::Registry),
            ("app", "docs$units", Owner::Index), ("app", "docs$changes", Owner::Index), ("rtdb", "held$units", Owner::Index),
            ("app", "Docs", Owner::Index), ("rtdb", "bounds", Owner::Bounds), ("rtdb", "bound_blocks", Owner::Bounds),
            ("rtdb", "bound_times", Owner::Bounds), ("rtdb", "bound_ends", Owner::Bounds), ("rtdb", "bound_seeds", Owner::Bounds),
            ("rtdb", "unit_bindings", Owner::Bindings), ("rtdb", "unit_lineage_attachments", Owner::Bindings),
            ("rtdb", "held", Owner::Hold), ("sys", "held", Owner::Typed), ("sys", "bounds", Owner::Typed), ("app", "docs", Owner::Typed), ("app", "held", Owner::Typed), ("sys", "jobs", Owner::Typed),
            ("crm", "docs", Owner::Typed), ("rtdb", "docs", Owner::Engine), ("rtdb", "receipts$units", Owner::Engine),
            ("public", "docs", Owner::Untyped), ("public", "receipts", Owner::Untyped), ("Crm", "docs", Owner::Untyped),
        ] {
            assert_eq!(owner(schema, name), expected, "{schema}.{name}");
            let table = TableRef::new(schema, name);
            assert_eq!(clear_untyped([&table]).is_some(), may_touch(Caller::Untyped, expected, Act::Put), "{schema}.{name}");
            assert_eq!(keeps_version(&table), matches!(expected, Owner::Hold | Owner::Typed | Owner::Untyped), "{schema}.{name}");
        }
    }

    #[test]
    fn only_the_writer_submits_a_page_of_its_maintenance_and_only_alone() {
        use rtdb_typed_model::submit::ExpiryEntry;
        use {rtdb_value::place::row_key, rtdb_domain::retry_identity::RetryIdentity};

        let sweep = |id: &[u8]| Mutation::SweepExpired(vec![ExpiryEntry {
            table: TableName::new("app", "docs").unwrap(), key: row_key(b"place", id), expires: 1,
        }]);
        let submit = |ops| Submit {
            fence_lineage: None, blinding: None, database_id: [0; 32], retry_key: RetryIdentity::perpetual([1; 16]).unwrap(),
            guards: vec![], within: None, ops,
        };
        assert!(admit(SWEEP_PRINCIPAL, &submit(vec![sweep(b"a")])).is_ok());
        for (principal, ops) in [([7; 32], vec![sweep(b"a")]), (SWEEP_PRINCIPAL, vec![sweep(b"a"), sweep(b"b")])] {
            assert_eq!(admit(principal, &submit(ops)).err(), Some(Refusal::InvalidMutation { mutation: 0 }));
        }
    }
}

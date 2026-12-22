//! The one decision of what a client's write may touch.
//!
//! Every write of a client is cleared here, whichever way it arrives, and the judge and the writer's staging take only
//! what this module cleared: [`Admitted`] for a typed submission, [`Cleared`] for the effects of either kind. A new way
//! in has no other source for them. The database's own writes carry a value of their own, which only the writer makes.

use rtdb_value::{hash::Digest, id::TableRef, unit_digest::names_receipt_dependency};

use crate::erase::binding::{BoundUnit, is_system_table};
use crate::model::{SCHEMAS, TableName, typed_table};
use crate::submit::{Branch, Mutation, Refusal, SWEEP_PRINCIPAL, Submit, SubmitSite, supplied_units};

pub mod gate;
use gate::{Act, Caller, Owner, UnitName, UnitUse, may_name, may_touch};

/// Who writes the rows of `schema.name`.
pub fn owner(schema: &str, name: &str) -> Owner {
    if matches!(schema, "rtdb" | "store" | "xt" | "information_schema" | "pg_catalog") || TableRef::retired_owned_schema(schema) {
        return Owner::Engine;
    }
    if !SCHEMAS.contains(&schema) { return Owner::Untyped; }
    if name.starts_with('_') { return Owner::Registry; }
    if !typed_table(schema, name) { return Owner::Index; }
    if rtdb_value::id::matches_legal_hold_table(schema, name) { return Owner::Hold; }
    if schema == "sys" {
        let table = TableName { schema: schema.to_owned(), name: name.to_owned() };
        if crate::bound::is_bound_table(&table) { return Owner::Bounds; }
        if is_system_table(&table) { return Owner::Bindings; }
    }
    Owner::Typed
}

fn unit_name(unit: &[u8]) -> UnitName {
    if names_receipt_dependency(unit) { return UnitName::Receipt; }
    if BoundUnit::from_bytes(unit).is_some() { return UnitName::Binding; }
    UnitName::Free
}

/// Effects whose tables and units this module admitted.
#[derive(Clone, Copy, Debug)]
pub struct Cleared(());

/// A typed submission whose every operation, in either arm, this module admitted for its principal.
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

/// What an operation does beside the units it names.
enum Reach<'a> {
    Table(&'a TableName, Act),
    /// A page of the writer's own maintenance.
    Maintenance,
    /// A register edit, a condition, or an erase, whose rows the judge finds by its units.
    NoTable,
}

fn reach(op: &Mutation) -> Reach<'_> {
    match op {
        Mutation::Define(def) | Mutation::DefineGoverned { def, .. } | Mutation::DefineWithCoverage { def, .. }
        | Mutation::PrepareIndex { def, .. } => Reach::Table(&def.table, Act::Define),
        Mutation::DropTable { table, .. } => Reach::Table(table, Act::Drop),
        Mutation::Put { table, .. } => Reach::Table(table, Act::Put),
        Mutation::PutBound { table, .. } => Reach::Table(table, Act::PutBound),
        Mutation::Delete { table, .. } | Mutation::Retract { table, .. } => Reach::Table(table, Act::Remove),
        Mutation::InstantSeries(edit) => Reach::Table(&edit.table, Act::Series),
        Mutation::Delta(delta) => Reach::Table(&delta.table, Act::Count),
        Mutation::Add(add) => Reach::Table(&add.table, Act::Count),
        Mutation::SweepExpired(_) | Mutation::ReclaimBounds(_) | Mutation::SeedBound(_) | Mutation::ExpireIndexStage(_) => Reach::Maintenance,
        Mutation::Erase(_) | Mutation::RowDeadline(_) | Mutation::RequireUnique(_) | Mutation::Observe(_) | Mutation::Reaction(_)
        | Mutation::Fence(_) | Mutation::SetGlobal { .. } | Mutation::AddOwnerCounter(_) | Mutation::SettleOwnerCounter(_) => Reach::NoTable,
    }
}

fn typed_may(table: &TableName, act: Act) -> bool { may_touch(Caller::Typed, owner(&table.schema, &table.name), act) }

fn admits(op: &Mutation) -> bool {
    let used = if matches!(op, Mutation::Erase(_)) { UnitUse::Erase } else { UnitUse::Attach };
    let table = match reach(op) {
        Reach::Table(table, act) => typed_may(table, act),
        Reach::Maintenance | Reach::NoTable => true,
    };
    table && supplied_units(op).into_iter().flatten().all(|unit| may_name(used, unit_name(unit)))
}

/// Admits a typed submission of `principal`: every operation of both arms and every add of its condition, whichever arm
/// its condition selects. A page of maintenance is the writer's alone, and the only operation of its submission.
pub fn admit(principal: Digest, submit: &Submit) -> Result<Admitted<'_>, Refusal> {
    let page = submit.sweep_entries().is_some() || submit.bound_reclaim().is_some() || submit.bound_seed().is_some()
        || submit.index_stage_expiry().is_some();
    if !(page && principal == SWEEP_PRINCIPAL)
        && let Some(mutation) = submit.all_ops().position(|op| matches!(reach(op), Reach::Maintenance))
    {
        return Err(Refusal::InvalidMutation { mutation });
    }
    for (mutation, add) in submit.selected_adds(Branch::Primary).iter().enumerate() {
        if !typed_may(&add.table, Act::Count)
            || !add.units_on_create.iter().all(|unit| may_name(UnitUse::Attach, unit_name(unit)))
        {
            return Err(Refusal::InvalidMutation { mutation }.at(SubmitSite::Condition));
        }
    }
    for branch in [Branch::Primary, Branch::Alternative] {
        let Some(ops) = submit.selected_ops(branch) else { continue };
        if let Some(mutation) = ops.iter().position(|op| !admits(op)) {
            let refusal = Refusal::InvalidMutation { mutation };
            return Err(if submit.alternative.is_some() { refusal.at(branch.into()) } else { refusal });
        }
    }
    Ok(Admitted { principal, submit })
}

/// Whether an untyped write may name `table`. The answer rests on the name alone: guards, erasure by unit and feeds read
/// the index entries of a typed table, and only the judge of a typed submission writes them beside each row.
pub fn untyped_may_write(table: &TableRef) -> bool {
    may_touch(Caller::Untyped, owner(&table.schema, &table.table), Act::Put)
}

/// Why an untyped write was not cleared.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum Denied {
    Table,
    Unit,
}

/// Clears the untyped effects that declare or write `tables` and attach `units`.
pub fn clear_untyped<'t>(
    tables: impl IntoIterator<Item = &'t TableRef>, units: impl IntoIterator<Item = Vec<u8>>,
) -> Result<Cleared, Denied> {
    if !tables.into_iter().all(untyped_may_write) { return Err(Denied::Table); }
    if !units.into_iter().all(|unit| may_name(UnitUse::Attach, unit_name(&unit))) { return Err(Denied::Unit); }
    Ok(Cleared(()))
}

#[cfg(test)]
mod tests {
    use super::*;

    /// Every row of `verification/rtdb/TRACE.md`, "State that only RTDB writes", by its name.
    #[test]
    fn each_table_that_the_proofs_reserve_has_its_owner() {
        for (schema, name, expected) in [
            ("rtdb", "receipts", Owner::Engine), ("rtdb", "batches", Owner::Engine), ("rtdb", "row_deadlines", Owner::Engine),
            ("store", "group_counts", Owner::Engine), ("xt", "erased_units", Owner::Engine), ("xt", "count_constraints", Owner::Engine),
            ("xt", "index_router_models", Owner::Engine), ("information_schema", "columns", Owner::Engine),
            ("pg_catalog", "pg_class", Owner::Engine), ("sys", "_tables", Owner::Registry), ("app", "_tables", Owner::Registry),
            ("app", "docs$units", Owner::Index), ("app", "docs$changes", Owner::Index), ("sys", "held$units", Owner::Index),
            ("app", "Docs", Owner::Index), ("sys", "bounds", Owner::Bounds), ("sys", "bound_blocks", Owner::Bounds),
            ("sys", "bound_times", Owner::Bounds), ("sys", "bound_ends", Owner::Bounds), ("sys", "bound_seeds", Owner::Bounds),
            ("sys", "unit_bindings", Owner::Bindings), ("sys", "unit_lineage_attachments", Owner::Bindings),
            ("sys", "held", Owner::Hold), ("app", "docs", Owner::Typed), ("app", "held", Owner::Typed), ("sys", "jobs", Owner::Typed),
            ("public", "docs", Owner::Untyped), ("public", "receipts", Owner::Untyped), ("apps", "docs", Owner::Untyped),
        ] {
            assert_eq!(owner(schema, name), expected, "{schema}.{name}");
            let table = TableRef::new(schema, name);
            assert_eq!(clear_untyped([&table], []).is_ok(), expected == Owner::Untyped, "{schema}.{name}");
        }
    }

    #[test]
    fn an_untyped_write_attaches_no_reserved_unit() {
        let table = TableRef::new("public", "docs");
        let bound = BoundUnit::new_dated(54, 0, [1; 10]).unwrap().bytes();
        let entry = [rtdb_value::unit_digest::RECEIPT_DEPENDENCY, &[3]].concat();
        assert!(clear_untyped([&table], [b"unit/subject".to_vec()]).is_ok());
        for unit in [bound, entry] {
            assert_eq!(clear_untyped([&table], [unit]).unwrap_err(), Denied::Unit);
        }
    }
}

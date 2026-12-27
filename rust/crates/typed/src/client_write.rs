//! The one decision of what a client's write may touch.
//!
//! Every write of a client is cleared here, whichever way it arrives, and the judge and the writer's staging take only
//! what this module cleared: [`Admitted`] for a typed submission, [`Cleared`] for the effects of either kind. A new way
//! in has no other source for them. The database's own writes carry a value of their own, which only the writer makes.

#[path = "client_write_step.rs"]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod client_write_step;
use client_write_step::{self as step, Reach};

use rtdb_value::{hash::Digest, id::TableRef, key_id::names_receipt_dependency};

use crate::erase::binding::{BoundUnit, is_system_table};
use crate::model::{OWN, TableName, is_application_schema, is_own_table, typed_table};
use crate::submit::{Branch, Mutation, Refusal, SWEEP_PRINCIPAL, Submit, SubmitSite, supplied_units};

#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
pub mod gate;
use gate::{Act, Caller, Named, Owner, UnitName, UnitUse, may_maintain, may_name, may_touch, owner_of};

/// Whether only the engine writes `schema.name`, and it is no typed table, no index table of one and not their registry.
/// [`TableRef::engine_schema`] asks about the schema alone, and `rtdb` has tables of both kinds.
pub fn engine_table(schema: &str, name: &str) -> bool {
    let typed_storage = schema == OWN && (name.starts_with('_') || is_own_table(name.split('$').next().unwrap_or(name)));
    (TableRef::engine_schema(schema) && !typed_storage) || TableRef::retired_owned_schema(schema)
}

/// Who writes the rows of `schema.name`.
pub fn owner(schema: &str, name: &str) -> Owner {
    let own = (schema == OWN).then(|| TableName { schema: schema.to_owned(), name: name.to_owned() });
    owner_of(Named {
        engine: engine_table(schema, name),
        typed_schema: schema == OWN || is_application_schema(schema),
        registry: name.starts_with('_'),
        declared: typed_table(schema, name),
        hold: rtdb_value::id::matches_retention_hold_table(schema, name),
        bound: own.as_ref().is_some_and(crate::bound::is_bound_table),
        binding: own.as_ref().is_some_and(is_system_table),
    })
}

/// Whether the commits that write `table` advance a version of it (spec/writer.allium `TableVersions`). The tables that only the
/// database writes have none: those of the engine, the registry of the typed definitions, the ledgers of the bounds and the
/// bindings of the units. An index table has none either, because its entries follow the rows of its table.
pub fn keeps_version(table: &TableRef) -> bool {
    match owner(&table.schema, &table.table) {
        Owner::Hold | Owner::Typed | Owner::Untyped => true,
        Owner::Engine | Owner::Registry | Owner::Index | Owner::Bounds | Owner::Bindings => false,
    }
}

fn unit_name(unit: &[u8]) -> UnitName {
    if names_receipt_dependency(unit) { return UnitName::Receipt; }
    if BoundUnit::from_bytes(unit).is_some() { return UnitName::Binding; }
    UnitName::Free
}

/// Effects whose tables this module admitted.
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

fn reach(op: &Mutation) -> Reach<&TableName> {
    match op {
        Mutation::Define(def) | Mutation::DefineGoverned { def, .. } | Mutation::DefineWithCoverage { def, .. }
        | Mutation::PrepareIndex { def, .. } => step::definition(&def.table),
        Mutation::DropTable { table, .. } => step::drop_table(table),
        Mutation::Put { table, .. } | Mutation::PutBound { table, .. } => put_reach(table, op),
        Mutation::Delete { table, .. } | Mutation::Retract { table, .. } => step::removal(table),
        Mutation::InstantSeries(edit) => step::series(&edit.table),
        Mutation::Delta(crate::submit::FieldDelta { table, .. }) | Mutation::Add(crate::submit::BoundedAdd { table, .. }) => step::counter(table),
        Mutation::SweepExpired(_) | Mutation::ReclaimBounds(_) | Mutation::SeedBound(_) | Mutation::ExpireIndexStage(_) => Reach::Maintenance,
        Mutation::Erase(_) | Mutation::RowDeadline(_) | Mutation::RequireUnique(_) | Mutation::Observe(_) | Mutation::Interest(_)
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

/// Admits a typed submission of `principal`: every operation of both arms and every add of its condition, whichever arm
/// its condition selects. A page of maintenance is the writer's alone, and the only operation of its submission.
pub fn admit(principal: Digest, submit: &Submit) -> Result<Admitted<'_>, Refusal> {
    let page = submit.sweep_entries().is_some() || submit.bound_reclaim().is_some() || submit.bound_seed().is_some()
        || submit.index_stage_expiry().is_some();
    if !may_maintain(principal == SWEEP_PRINCIPAL, page)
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

/// Whether the rows of `table` have their units in a unit index. Elsewhere no row carries a unit: an erase would hide the
/// row, and neither a ledger entry nor a feed would tell of it.
pub fn posts_units(table: &TableRef) -> bool { gate::posts_units(owner(&table.schema, &table.table)) }

/// Clears the untyped effects that declare or write `tables`, unless one of them is not an untyped client's to write. Such
/// a table has no unit index, so its rows name no unit, and the caller refuses the column of the units.
pub fn clear_untyped<'t>(tables: impl IntoIterator<Item = &'t TableRef>) -> Option<Cleared> {
    step::clear(tables.into_iter().all(untyped_may_write), Cleared(()))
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
            assert_eq!(clear_untyped([&table]).is_some(), expected == Owner::Untyped, "{schema}.{name}");
            assert_eq!(keeps_version(&table), matches!(expected, Owner::Hold | Owner::Typed | Owner::Untyped), "{schema}.{name}");
        }
    }

    #[test]
    fn a_table_that_the_judge_writes_on_its_own_account_has_the_owner_that_the_check_reads() {
        use crate::{bound, erase::binding, judge::own_write::OwnTable};
        let bounds = bound::ledger_tables().map(|def| (def.table, Owner::Bounds));
        for (table, expected) in bounds.into_iter().chain([binding::table(), binding::attachment_table()].map(|table| (table, Owner::Bindings))) {
            assert_eq!(OwnTable::named(&table).map(OwnTable::owner), Some(expected), "{table}");
            assert_eq!(owner(&table.schema, &table.name), expected, "{table}");
        }
    }

    #[test]
    fn only_the_writer_submits_a_page_of_its_maintenance_and_only_alone() {
        use crate::submit::ExpiryEntry;
        use rtdb_value::{place::row_key, retry_identity::RetryIdentity};

        let sweep = |id: &[u8]| Mutation::SweepExpired(vec![ExpiryEntry {
            table: TableName::new("app", "docs").unwrap(), key: row_key(b"place", id), expires: 1,
        }]);
        let submit = |ops| Submit {
            fence_lineage: None, blinding: None, database_id: [0; 32], retry_key: RetryIdentity::perpetual([1; 16]).unwrap(),
            guards: vec![], alternative: None, within: None, ops,
        };
        assert!(admit(SWEEP_PRINCIPAL, &submit(vec![sweep(b"a")])).is_ok());
        for (principal, ops) in [([7; 32], vec![sweep(b"a")]), (SWEEP_PRINCIPAL, vec![sweep(b"a"), sweep(b"b")])] {
            assert_eq!(admit(principal, &submit(ops)).err(), Some(Refusal::InvalidMutation { mutation: 0 }));
        }
    }

    #[test]
    fn units_are_posted_for_the_rows_of_declared_typed_tables_alone() {
        for (schema, name, posted) in [
            ("app", "docs", true), ("rtdb", "held", true), ("rtdb", "bounds", true), ("rtdb", "unit_bindings", true),
            ("public", "docs", false), ("app", "docs$units", false), ("rtdb", "_tables", false), ("rtdb", "receipts", false),
        ] {
            assert_eq!(posts_units(&TableRef::new(schema, name)), posted, "{schema}.{name}");
        }
    }
}

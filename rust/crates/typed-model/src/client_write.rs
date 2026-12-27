#[path = "client_write_w41_step.rs"]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod client_write_w41_step;
use client_write_w41_step::is_versioned;

use rtdb_domain::typed_tables::{engine_table, is_typed_schema};
use rtdb_value::{hash::Digest, id::TableRef};

use crate::erase::binding::is_system_table;
use crate::model::{OWN, TableName, typed_table};

#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
pub mod gate;
use gate::{owner_of, Named, Owner};

/// Who writes the rows of `schema.name`.
pub fn owner(schema: &str, name: &str) -> Owner {
    let own = (schema == OWN).then(|| TableName { schema: schema.to_owned(), name: name.to_owned() });
    owner_of(Named {
        engine: engine_table(schema, name),
        typed_schema: is_typed_schema(schema),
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
pub fn keeps_version(table: &TableRef) -> bool { is_versioned(owner(&table.schema, &table.table)) }

/// Whether the rows of `table` have their units in a unit index. Elsewhere no row carries a unit: an erase would hide the
/// row, and neither a ledger entry nor a feed would tell of it.
pub fn posts_units(table: &TableRef) -> bool { gate::posts_units(owner(&table.schema, &table.table)) }

#[cfg(test)]
mod tests {
    use super::*;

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
    fn units_are_posted_for_the_rows_of_declared_typed_tables_alone() {
        for (schema, name, posted) in [
            ("app", "docs", true), ("rtdb", "held", true), ("rtdb", "bounds", true), ("rtdb", "unit_bindings", true),
            ("public", "docs", false), ("app", "docs$units", false), ("rtdb", "_tables", false), ("rtdb", "receipts", false),
        ] {
            assert_eq!(posts_units(&TableRef::new(schema, name)), posted, "{schema}.{name}");
        }
    }
}

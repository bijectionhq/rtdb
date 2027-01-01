//! Pure table-resolution, schema-lookup, qualifier-matching, reached-table tracking
//! and catalog memory-bound decision steps for the query planner's catalog.

#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg_attr(verus_keep_ghost, verus_verify)]
pub(crate) const LINEAR_SCHEMA_DUP_LIMIT: usize = 16;
#[cfg_attr(verus_keep_ghost, verus_verify)]
pub(crate) const CATALOG_ALLOC_BASE: usize = 4096;
#[cfg_attr(verus_keep_ghost, verus_verify)]
pub(crate) const LOOKUP_COLUMN_OVERHEAD: usize = 256;
#[cfg_attr(verus_keep_ghost, verus_verify)]
pub(crate) const LOOKUP_DB_ENTRY_OVERHEAD: usize = 128;

/// Arity of a SQL table reference (`table`, `prefix.table`, `database.schema.table`).
#[cfg_attr(verus_keep_ghost, vstd::prelude::verus_verify)]
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum TableNameArity {
    One,
    Two,
    Three,
    Invalid,
}

/// Admission verdict for a three-part `database.schema.table` reference.
#[cfg_attr(verus_keep_ghost, vstd::prelude::verus_verify)]
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum ThreePartVerdict {
    CrossDbInTransaction,
    UnknownDatabase,
    Allowed,
}

/// Resolution verdict from candidate match count (`0` missing, `1` unique, `>= 2` ambiguous).
#[cfg_attr(verus_keep_ghost, vstd::prelude::verus_verify)]
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum MatchVerdict {
    NotFound,
    Unique,
    Ambiguous,
}

/// Resolution verdict for `Schema::lookup` from first/second iterator probe.
#[cfg_attr(verus_keep_ghost, vstd::prelude::verus_verify)]
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum LookupVerdict {
    Missing,
    Unique,
    Ambiguous,
}

/// State-machine action when replaying one `Lookup::Table` into `reached_tables`.
#[cfg_attr(verus_keep_ghost, vstd::prelude::verus_verify)]
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum ReachedAction {
    /// Unbound lookup that missed: record as absent and queue in `passed`.
    RecordMissingAndPass,
    /// Bound lookup that missed: only queue in `passed` (XTQL reads missing as empty).
    PassOnly,
    /// Lookup hit a table: record as present and mark every earlier passed candidate absent.
    RecordFoundAndDrainPassed,
}

/// Whether a user column name is non-empty and does not shadow a reserved system/period column.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out <==> (!is_empty && !is_reserved),
))]
pub(crate) fn user_column_name_valid(is_empty: bool, is_reserved: bool) -> bool {
    !is_empty && !is_reserved
}

/// Classifies a table name's component count into 1, 2, 3, or invalid.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out is One <==> component_count == 1,
    out is Two <==> component_count == 2,
    out is Three <==> component_count == 3,
    out is Invalid <==> (component_count == 0 || component_count > 3),
))]
pub(crate) fn table_name_arity(component_count: usize) -> TableNameArity {
    match component_count {
        1 => TableNameArity::One,
        2 => TableNameArity::Two,
        3 => TableNameArity::Three,
        _ => TableNameArity::Invalid,
    }
}

/// Whether a two-part `prefix.table` name also probes `prefix.public.table` as a database name.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out <==> (!transaction_scoped && database_exists),
))]
pub(crate) fn two_part_checks_database(transaction_scoped: bool, database_exists: bool) -> bool {
    !transaction_scoped && database_exists
}

/// Validates a three-part `database.schema.table` reference against transaction scope and known databases.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out is CrossDbInTransaction <==> (transaction_scoped && !is_default_database),
    out is UnknownDatabase <==> (!(transaction_scoped && !is_default_database) && !database_exists),
    out is Allowed <==> (!(transaction_scoped && !is_default_database) && database_exists),
))]
pub(crate) fn three_part_database_check(
    transaction_scoped: bool,
    is_default_database: bool,
    database_exists: bool,
) -> ThreePartVerdict {
    if transaction_scoped && !is_default_database {
        ThreePartVerdict::CrossDbInTransaction
    } else if !database_exists {
        ThreePartVerdict::UnknownDatabase
    } else {
        ThreePartVerdict::Allowed
    }
}

/// Maps the count of matched candidate tables to `NotFound`, `Unique`, or `Ambiguous`.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out is NotFound <==> match_count == 0,
    out is Unique <==> match_count == 1,
    out is Ambiguous <==> match_count >= 2,
))]
pub(crate) fn table_match_verdict(match_count: usize) -> MatchVerdict {
    if match_count == 0 {
        MatchVerdict::NotFound
    } else if match_count == 1 {
        MatchVerdict::Unique
    } else {
        MatchVerdict::Ambiguous
    }
}

/// Maps `(has_first, has_second)` from a field-match iterator into `Missing`, `Unique`, or `Ambiguous`.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out is Missing <==> !has_first,
    out is Unique <==> (has_first && !has_second),
    out is Ambiguous <==> (has_first && has_second),
))]
pub(crate) fn schema_lookup_verdict(has_first: bool, has_second: bool) -> LookupVerdict {
    if !has_first {
        LookupVerdict::Missing
    } else if !has_second {
        LookupVerdict::Unique
    } else {
        LookupVerdict::Ambiguous
    }
}

/// Whether a column qualifier matches the supplied qualifier components.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out <==> (alias_eq && (!is_base_table || (schema_ok && database_ok))),
))]
pub(crate) fn qualifier_matches_components(
    alias_eq: bool,
    is_base_table: bool,
    schema_ok: bool,
    database_ok: bool,
) -> bool {
    alias_eq && (!is_base_table || (schema_ok && database_ok))
}

/// Whether a schema field matches a qualified or unqualified lookup name.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out <==> (name_eq && if has_qualifiers { qualifier_ok } else { !qualified_only }),
))]
pub(crate) fn field_matches_lookup(
    has_qualifiers: bool,
    qualified_only: bool,
    name_eq: bool,
    qualifier_ok: bool,
) -> bool {
    if !name_eq {
        return false;
    }
    if has_qualifiers {
        qualifier_ok
    } else {
        !qualified_only
    }
}

/// Whether `Schema::new` uses the inline O(n^2) duplicate-ID check (`<= 16` fields).
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out <==> field_count <= LINEAR_SCHEMA_DUP_LIMIT,
))]
pub(crate) fn schema_uses_linear_dup_check(field_count: usize) -> bool {
    field_count <= LINEAR_SCHEMA_DUP_LIMIT
}

/// Decides the `reached_tables` state transition for one `Lookup::Table` entry.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out is RecordFoundAndDrainPassed <==> has_binding,
    out is RecordMissingAndPass <==> (!has_binding && !bound),
    out is PassOnly <==> (!has_binding && bound),
))]
pub(crate) fn reached_table_action(bound: bool, has_binding: bool) -> ReachedAction {
    if has_binding {
        ReachedAction::RecordFoundAndDrainPassed
    } else if !bound {
        ReachedAction::RecordMissingAndPass
    } else {
        ReachedAction::PassOnly
    }
}

/// Adds one column's retained bytes (`name_cap + 256 + type_bytes`) with overflow check.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out matches Some(total) ==> total as int == acc as int + name_cap as int + LOOKUP_COLUMN_OVERHEAD as int + type_bytes as int,
    out is None <==> (acc as int + name_cap as int + LOOKUP_COLUMN_OVERHEAD as int + type_bytes as int > usize::MAX as int),
))]
pub(crate) fn lookup_column_entry_bytes(acc: usize, name_cap: usize, type_bytes: usize) -> Option<usize> {
    if acc > usize::MAX - name_cap {
        return None;
    }
    let a = acc + name_cap;
    if a > usize::MAX - LOOKUP_COLUMN_OVERHEAD {
        return None;
    }
    let b = a + LOOKUP_COLUMN_OVERHEAD;
    if b > usize::MAX - type_bytes {
        return None;
    }
    Some(b + type_bytes)
}

/// Adds one database name's retained bytes (`db_cap + 128`) with overflow check.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out matches Some(total) ==> total as int == acc as int + db_cap as int + LOOKUP_DB_ENTRY_OVERHEAD as int,
    out is None <==> (acc as int + db_cap as int + LOOKUP_DB_ENTRY_OVERHEAD as int > usize::MAX as int),
))]
pub(crate) fn lookup_db_entry_bytes(acc: usize, db_cap: usize) -> Option<usize> {
    if acc > usize::MAX - db_cap {
        return None;
    }
    let a = acc + db_cap;
    if a > usize::MAX - LOOKUP_DB_ENTRY_OVERHEAD {
        return None;
    }
    Some(a + LOOKUP_DB_ENTRY_OVERHEAD)
}

/// Overflow-checked addition used for qualifier and catalog allocation bounds.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out matches Some(total) ==> total as int == acc as int + add as int,
    out is None <==> (acc as int + add as int > usize::MAX as int),
))]
pub(crate) fn checked_bytes_add(acc: usize, add: usize) -> Option<usize> {
    if acc > usize::MAX - add {
        None
    } else {
        Some(acc + add)
    }
}

#[cfg_attr(verus_keep_ghost, vstd::prelude::verus_verify)]
#[derive(Clone, Copy, PartialEq, Eq, Debug)]
pub(crate) enum SystemType { Text, I32, I64, I16, Bool, F64, Null, Ints, Strings, Date, Duration, Instant, Tags, Temporal, Unknown }

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out == if base@ == "s"@ { SystemType::Text }
        else if base@ == "i"@ { SystemType::I32 }
        else if base@ == "l"@ { SystemType::I64 }
        else if base@ == "i16"@ { SystemType::I16 }
        else if base@ == "b"@ { SystemType::Bool }
        else if base@ == "f"@ { SystemType::F64 }
        else if base@ == "null"@ { SystemType::Null }
        else if base@ == "li"@ { SystemType::Ints }
        else if base@ == "ls"@ { SystemType::Strings }
        else if base@ == "date"@ { SystemType::Date }
        else if base@ == "duration"@ { SystemType::Duration }
        else if base@ == "instant"@ { SystemType::Instant }
        else if base@ == "tags"@ { SystemType::Tags }
        else if base@ == "temporal"@ { SystemType::Temporal }
        else { SystemType::Unknown },
))]
pub(crate) fn system_type(base: &str) -> SystemType {
    if base == "s" { SystemType::Text }
    else if base == "i" { SystemType::I32 }
    else if base == "l" { SystemType::I64 }
    else if base == "i16" { SystemType::I16 }
    else if base == "b" { SystemType::Bool }
    else if base == "f" { SystemType::F64 }
    else if base == "null" { SystemType::Null }
    else if base == "li" { SystemType::Ints }
    else if base == "ls" { SystemType::Strings }
    else if base == "date" { SystemType::Date }
    else if base == "duration" { SystemType::Duration }
    else if base == "instant" { SystemType::Instant }
    else if base == "tags" { SystemType::Tags }
    else if base == "temporal" { SystemType::Temporal }
    else { SystemType::Unknown }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out == match binding {
        Some(table) => if components == 1 { Ok(table) } else { Err(Some(table)) },
        None => Err(None),
    },
))]
pub(crate) fn first_table_wins<T>(components: usize, binding: Option<T>) -> Result<T, Option<T>> {
    match binding {
        Some(table) if components == 1 => Ok(table),
        other => Err(other),
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out == (same_table && same_database),
))]
pub(crate) fn same_lookup_chain(same_table: bool, same_database: bool) -> bool {
    same_table && same_database
}

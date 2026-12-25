//! Pure catalog-visibility, OID-consensus, definition-cut and memory-reservation
//! decision steps for database and catalog snapshots.

#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg_attr(verus_keep_ghost, verus_verify)]
pub(crate) const TABLE_NAME_BASE_BYTES: usize = 4096;
#[cfg_attr(verus_keep_ghost, verus_verify)]
pub(crate) const TABLE_NAME_ENTRY_OVERHEAD: usize = 512;
#[cfg_attr(verus_keep_ghost, verus_verify)]
pub(crate) const BINDING_BASE_OVERHEAD: usize = 4096;
#[cfg_attr(verus_keep_ghost, verus_verify)]
pub(crate) const DEFINED_TYPE_OVERHEAD: usize = 1024;
#[cfg_attr(verus_keep_ghost, verus_verify)]
pub(crate) const DEFINED_BACKFILL_OVERHEAD: usize = 4096;
#[cfg_attr(verus_keep_ghost, verus_verify)]
pub(crate) const RELATION_OID_RESERVE_OVERHEAD: usize = 256;

/// Outcome of folding one partition's OID into a snapshot's running OID consensus.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(crate) enum OidStep {
    /// Across shards, the first partition holding the object names its OID immediately.
    ReturnImmediate(i32),
    /// At one shard, the partition agrees with any previously seen OID.
    Accept(i32),
    /// Two partitions on one shard disagree on the OID.
    Conflict,
}

/// How a stored table is bound for a given reader and snapshot state.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(crate) enum BindingMode {
    /// Table is not visible or not yet defined at this cut.
    Absent,
    /// Reader sees only declared column types, with no values or backfills.
    DeclarationsOnly,
    /// Reader sees full column types, definitions, and backfills.
    Full,
}

/// Decides how one partition's `next` OID combines with the previously seen `held` OID.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    shared ==> out == OidStep::ReturnImmediate(next),
    !shared && held is None ==> out == OidStep::Accept(next),
    !shared && (held matches Some(prev) && prev == next) ==> out == OidStep::Accept(next),
    !shared && (held matches Some(prev) && prev != next) ==> out == OidStep::Conflict,
))]
pub(crate) fn merge_partition_oid(held: Option<i32>, next: i32, shared: bool) -> OidStep {
    if shared {
        return OidStep::ReturnImmediate(next);
    }
    match held {
        Some(prev) => {
            if prev == next {
                OidStep::Accept(next)
            } else {
                OidStep::Conflict
            }
        }
        None => OidStep::Accept(next),
    }
}

/// Advances the definition-reachability accumulator with one partition's reachability flag.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out.0 == true,
    out.1 == (reached_any || reached_now),
))]
pub(crate) fn awaits_definition_step(
    _seen_any: bool,
    reached_any: bool,
    reached_now: bool,
) -> (bool, bool) {
    (true, reached_any || reached_now)
}

/// Whether a typed table awaits its first definition after the statement's cut:
/// at least one partition reported reachability and none reached the definition.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out <==> (seen_any && !reached_any),
))]
pub(crate) fn awaits_definition_verdict(seen_any: bool, reached_any: bool) -> bool {
    seen_any && !reached_any
}

/// Adds one table identity's reservation contribution `schema_len + table_len + 512`.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out matches Some(total) ==> total as int == acc as int + schema_len as int + table_len as int + TABLE_NAME_ENTRY_OVERHEAD as int,
    out is None <==> (acc as int + schema_len as int + table_len as int + TABLE_NAME_ENTRY_OVERHEAD as int > usize::MAX as int),
))]
pub(crate) fn table_name_entry_bytes(acc: usize, schema_len: usize, table_len: usize) -> Option<usize> {
    if acc > usize::MAX - schema_len {
        return None;
    }
    let a = acc + schema_len;
    if a > usize::MAX - table_len {
        return None;
    }
    let b = a + table_len;
    if b > usize::MAX - TABLE_NAME_ENTRY_OVERHEAD {
        return None;
    }
    Some(b + TABLE_NAME_ENTRY_OVERHEAD)
}

/// Computes the base metadata reservation `4096 + db_len + schema_len + table_len`.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out matches Some(total) ==> total as int == BINDING_BASE_OVERHEAD as int + db_len as int + schema_len as int + table_len as int,
    out is None <==> (BINDING_BASE_OVERHEAD as int + db_len as int + schema_len as int + table_len as int > usize::MAX as int),
))]
pub(crate) fn binding_base_bytes(db_len: usize, schema_len: usize, table_len: usize) -> Option<usize> {
    let base = BINDING_BASE_OVERHEAD;
    if base > usize::MAX - db_len {
        return None;
    }
    let a = base + db_len;
    if a > usize::MAX - schema_len {
        return None;
    }
    let b = a + schema_len;
    if b > usize::MAX - table_len {
        return None;
    }
    Some(b + table_len)
}

/// Adds one defined column type's reservation `1024 + name_len * 4 + type_bytes * 8`.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out matches Some(total) ==> total as int == acc as int + DEFINED_TYPE_OVERHEAD as int + (name_len as int) * 4 + (type_bytes as int) * 8,
    out is None <==> (acc as int + DEFINED_TYPE_OVERHEAD as int + (name_len as int) * 4 + (type_bytes as int) * 8 > usize::MAX as int),
))]
pub(crate) fn defined_type_entry_bytes(acc: usize, name_len: usize, type_bytes: usize) -> Option<usize> {
    if acc > usize::MAX - DEFINED_TYPE_OVERHEAD {
        return None;
    }
    let a = acc + DEFINED_TYPE_OVERHEAD;
    if name_len > usize::MAX / 4 {
        return None;
    }
    let nb = name_len * 4;
    if a > usize::MAX - nb {
        return None;
    }
    let b = a + nb;
    if type_bytes > usize::MAX / 8 {
        return None;
    }
    let tb = type_bytes * 8;
    if b > usize::MAX - tb {
        return None;
    }
    Some(b + tb)
}

/// Adds one defined backfill's reservation `4096 + name_len * 4 + value_bytes * 4`.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out matches Some(total) ==> total as int == acc as int + DEFINED_BACKFILL_OVERHEAD as int + (name_len as int) * 4 + (value_bytes as int) * 4,
    out is None <==> (acc as int + DEFINED_BACKFILL_OVERHEAD as int + (name_len as int) * 4 + (value_bytes as int) * 4 > usize::MAX as int),
))]
pub(crate) fn defined_backfill_entry_bytes(acc: usize, name_len: usize, value_bytes: usize) -> Option<usize> {
    if acc > usize::MAX - DEFINED_BACKFILL_OVERHEAD {
        return None;
    }
    let a = acc + DEFINED_BACKFILL_OVERHEAD;
    if name_len > usize::MAX / 4 {
        return None;
    }
    let nb = name_len * 4;
    if a > usize::MAX - nb {
        return None;
    }
    let b = a + nb;
    if value_bytes > usize::MAX / 4 {
        return None;
    }
    let vb = value_bytes * 4;
    if b > usize::MAX - vb {
        return None;
    }
    Some(b + vb)
}

/// Whether a stored relation is exposed in the SQL relation catalog.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out <==> (!retired_owned && !is_router && !is_xt_role_membership),
))]
pub(crate) fn stored_relation_permitted(
    retired_owned: bool,
    is_router: bool,
    is_xt_role_membership: bool,
) -> bool {
    !retired_owned && !is_router && !is_xt_role_membership
}

/// Whether a reader may inspect a system relation family under schema restriction.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out <==> (!restricts_schema || !is_inventory),
))]
pub(crate) fn system_family_permitted(restricts_schema: bool, is_inventory: bool) -> bool {
    !restricts_schema || !is_inventory
}

/// Whether a governed table is restricted to declared schema only.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out <==> (restricts_schema && has_label_column),
))]
pub(crate) fn declared_schema_restricted(restricts_schema: bool, has_label_column: bool) -> bool {
    restricts_schema && has_label_column
}

/// Decides whether a relation is listed among a database's visible catalog entries.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    is_system ==> (out <==> (system_permitted && auth_available)),
    !is_system ==> (out <==> (stored_permitted && !declared_only && !awaits_def && exists_in_partition)),
))]
pub(crate) fn relation_listed_decision(
    is_system: bool,
    system_permitted: bool,
    auth_available: bool,
    stored_permitted: bool,
    declared_only: bool,
    awaits_def: bool,
    exists_in_partition: bool,
) -> bool {
    if is_system {
        system_permitted && auth_available
    } else {
        stored_permitted && !declared_only && !awaits_def && exists_in_partition
    }
}

/// Decides whether a relation or schema is writable by the current connection.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out <==> (writes_in_db && !is_system && untyped_writable),
))]
pub(crate) fn relation_writable(writes_in_db: bool, is_system: bool, untyped_writable: bool) -> bool {
    writes_in_db && !is_system && untyped_writable
}

/// Selects the binding mode for a non-system table.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out is Absent <==> (!contains_table || awaits_definition),
    out is DeclarationsOnly <==> (contains_table && !awaits_definition && declarations_only),
    out is Full <==> (contains_table && !awaits_definition && !declarations_only),
))]
pub(crate) fn stored_binding_mode(
    contains_table: bool,
    awaits_definition: bool,
    declarations_only: bool,
) -> BindingMode {
    if !contains_table || awaits_definition {
        BindingMode::Absent
    } else if declarations_only {
        BindingMode::DeclarationsOnly
    } else {
        BindingMode::Full
    }
}

/// Whether a stored column survives filtering to a table's definition at a cut.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out <==> (in_defined || is_system_column),
))]
pub(crate) fn column_retained_at_cut(in_defined: bool, is_system_column: bool) -> bool {
    in_defined || is_system_column
}

/// Computes the saturating scratch reservation for a relation OID lookup.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    (schema_len as int + table_len as int + RELATION_OID_RESERVE_OVERHEAD as int <= usize::MAX as int)
        ==> out as int == schema_len as int + table_len as int + RELATION_OID_RESERVE_OVERHEAD as int,
    (schema_len as int + table_len as int + RELATION_OID_RESERVE_OVERHEAD as int > usize::MAX as int)
        ==> out == usize::MAX,
))]
pub(crate) fn relation_oid_lookup_bytes(schema_len: usize, table_len: usize) -> usize {
    let a = if schema_len > usize::MAX - table_len {
        usize::MAX
    } else {
        schema_len + table_len
    };
    if a > usize::MAX - RELATION_OID_RESERVE_OVERHEAD {
        usize::MAX
    } else {
        a + RELATION_OID_RESERVE_OVERHEAD
    }
}

// What a client's write may touch: one law for each row of `verification/rtdb/TRACE.md`, "State that only RTDB writes".
// `rtdb_typed_model::client_write` reads a table's name into its `Owner` and a unit's bytes into its `UnitName`, and admits
// nothing that these functions refuse. `owner_of` gives the owner from what the name says. That each name says it is tested
// by name and is not proved here.
use crate::gate::{may_maintain, may_name, may_touch, owner_of, posts_units, Act, Caller, Named, Owner, UnitName, UnitUse};
use vstd::prelude::*;

verus! {

/// An untyped write reaches only a table outside the engine's schemas and the typed ones.
pub fn an_untyped_write_reaches_no_reserved_name(named: Named, act: Act)
    requires named.engine || named.typed_schema,
{
    let may = may_touch(Caller::Untyped, owner_of(named), act);
    assert(!may);
}

/// Receipts, batch times, counts, unit markers and the catalog.
pub fn no_client_writes_the_engine_s_tables(caller: Caller, act: Act) {
    let may = may_touch(caller, Owner::Engine, act);
    assert(!may);
}

/// `rtdb._tables`.
pub fn no_client_writes_the_registry(caller: Caller, act: Act) {
    let may = may_touch(caller, Owner::Registry, act);
    assert(!may);
}

/// `app.docs$units` and the others.
pub fn no_client_writes_an_index_table(caller: Caller, act: Act) {
    let may = may_touch(caller, Owner::Index, act);
    assert(!may);
}

/// `rtdb.bounds` and the four other bound tables.
pub fn no_client_writes_a_bound_table(caller: Caller, act: Act) {
    let may = may_touch(caller, Owner::Bounds, act);
    assert(!may);
}

/// `rtdb.unit_bindings` and `rtdb.unit_lineage_attachments`: a typed caller may define them and write no row.
pub fn no_client_writes_a_binding(caller: Caller, act: Act)
    requires !(act is Define),
{
    let may = may_touch(caller, Owner::Bindings, act);
    assert(!may);
}

/// `rtdb.held`: a typed caller puts and removes, and does nothing else.
pub fn a_hold_is_only_put_and_removed(caller: Caller, act: Act) {
    let may = may_touch(caller, Owner::Hold, act);
    assert(may ==> caller is Typed && (act is Put || act is Remove));
}

/// Rows of typed tables, whose index entries only the judge writes.
pub fn an_untyped_write_reaches_no_typed_storage(owner: Owner, act: Act) {
    let may = may_touch(Caller::Untyped, owner, act);
    assert(may ==> owner is Untyped);
}

/// A typed submission writes typed storage and no other table.
pub fn a_typed_write_reaches_only_typed_storage(owner: Owner, act: Act) {
    let may = may_touch(Caller::Typed, owner, act);
    assert(may ==> owner is Bindings || owner is Hold || owner is Typed);
}

/// A row that a typed submission puts, and a delete that it makes, have an entry in the unit index for each of their units.
pub fn a_typed_row_has_its_units_posted(owner: Owner, act: Act)
    requires act is Put || act is PutBound || act is Remove,
{
    let may = may_touch(Caller::Typed, owner, act);
    let posted = posts_units(owner);
    assert(may ==> posted);
}

/// No untyped write reaches a table with a unit index, so none of them has a unit to post.
pub fn an_untyped_write_reaches_no_posted_unit(owner: Owner, act: Act) {
    let may = may_touch(Caller::Untyped, owner, act);
    let posted = posts_units(owner);
    assert(may ==> !posted);
}

/// Sweeps, the pages of a bound's ledger and the end of an index stage.
pub fn no_client_runs_the_writer_s_maintenance(page: bool) {
    let may = may_maintain(false, page);
    assert(!may);
}

/// Bound units in `_units`.
pub fn no_client_attaches_a_bound_unit() {
    let may = may_name(UnitUse::Attach, UnitName::Binding);
    assert(!may);
}

/// Entries of a receipt in `_units`, and as a unit to erase.
pub fn no_client_names_an_entry_of_a_receipt(used: UnitUse) {
    let may = may_name(used, UnitName::Receipt);
    assert(!may);
}

}

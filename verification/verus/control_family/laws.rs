// What the readers of a control-plane register rely on (`rtdb_cell_records::records`, `rtdb_iam`).
use crate::control_family::{ControlFamily, CreateOnlyScope};
use crate::family::{creates_only, GrantClass, RegisterFamily, ScopeKind};
use vstd::prelude::*;

verus! {

/// Two families keep their records under two names, so a read or a listing of one never meets a record of the other.
pub fn two_families_have_two_names(one: ControlFamily, other: ControlFamily)
    requires one != other,
{
    let (one, other) = (one.declaration().family(), other.declaration().family());
    assert(one@ != other@);
}

/// Where the grant only creates, the register refuses to replace a value.
pub fn a_create_only_grant_never_replaces(family: ControlFamily) {
    let declared = family.declaration();
    let class = declared.grant_class();
    let discipline = declared.write_discipline();
    let replaces = discipline.allows_replace();
    assert(creates_only(class) ==> !replaces);
}

/// A family that a pool node only creates is create-only whatever discipline it is given.
pub fn a_node_created_family_is_create_only(scope: CreateOnlyScope, cas: bool) {
    let discipline = if cas { crate::WriteDiscipline::Cas } else { crate::WriteDiscipline::CreateOnly };
    let declared = ControlFamily::create_only(scope, discipline, "probe", 1);
    let class = declared.grant_class();
    let kind = declared.scope_kind();
    assert(creates_only(class));
    assert((kind is Pool) == (scope is Pool));
}

/// Two grant classes have two key segments, so a policy over the keys of one class covers no key of another.
pub fn two_classes_have_two_segments(one: GrantClass, other: GrantClass)
    requires one != other,
{
    let (one, other) = (one.as_str(), other.as_str());
    assert(one@ != other@);
}

/// So have two scopes.
pub fn two_scopes_have_two_segments(one: ScopeKind, other: ScopeKind)
    requires one != other,
{
    let (one, other) = (one.as_str(), other.as_str());
    assert(one@ != other@);
}

/// What a family was declared with is what its readers see.
pub fn a_declaration_reads_back(declared: RegisterFamily) {
    let again = RegisterFamily::new(
        declared.grant_class(), declared.write_discipline(), declared.owner(), declared.family(), declared.format(),
    );
    assert(again.class() == declared.class() && again.discipline() == declared.discipline());
    assert(again.holder() == declared.holder() && again.name() == declared.name() && again.version() == declared.version());
}

/// An owner's key segment is the one that it was made of.
pub fn an_owner_keeps_its_segment() {
    let owner = crate::family::Owner::__from_macro_segment("rtdb-cell-records");
    let word = owner.as_str();
    assert(word@ == "rtdb-cell-records"@);
}

}

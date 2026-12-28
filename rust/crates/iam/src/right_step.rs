//! The one access decision of the registers bucket: what a role may read and write in the records of a grant class.
//!
//! [`super`] renders each statement from [`grant`], and the bucket's own policy from [`shields`].
//! Verus area `register_rights`.

#![allow(unexpected_cfgs)]

use rtdb_register_schema::register::{GrantClass, RegisterFamily, ScopeKind};
#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

use GrantClass::{
    CellAdmin, CellControlOnly, CellCreateOnly, CellMutable, CellTrustCreateOnly, DomainMutable, PoolCreateOnly, PoolMutable, SelfOwned,
};
use Principal::{Control, Follower, Ingress, Node, Worker};
use Reach::{EveryPool, OwnPool, Scope};

/// The principal classes that touch the registers bucket, one per process role.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub enum Principal {
    Node,
    Worker,
    /// A read follower: it reads what a node reads and writes membership only in its own pool.
    Follower,
    Ingress,
    Control,
}

/// Which scopes of a class a grant reaches: a pool-scoped class's own pool or every pool of the cell (the wildcard pool
/// scope, never a list of pools), or the one cell or domain of a cell- or domain-scoped class.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub enum Reach {
    OwnPool,
    EveryPool,
    Scope,
}

/// What a policy selects below the namespace after binding its scope.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(super) enum RegisterSelection {
    Child(&'static str),
    Descendants,
}

#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(super) struct RegisterAccess {
    pub(super) family: RegisterFamily,
    pub(super) reach: Reach,
    pub(super) selection: RegisterSelection,
}

/// A cell family grant or denial covers all records of that family in the bound scope.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out.family == family,
    out.reach is Scope,
    out.selection is Descendants,
))]
pub(super) const fn cell_family(family: RegisterFamily) -> RegisterAccess {
    RegisterAccess { family, reach: Reach::Scope, selection: RegisterSelection::Descendants }
}

/// What a principal may write under a class.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub enum Write {
    /// `s3:PutObject` only with `s3:if-none-match = "*"`.
    CreateOnly,
    /// Put and delete; the bucket policy refuses every unconditional put.
    Conditional,
    /// Put subject to the bucket policy and delete under an observed ETag.
    Membership,
    /// Put only over an observed ETag: it neither creates nor deletes.
    Swap,
}

/// One principal's access to one grant class.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub struct Grant {
    pub read: Option<Reach>,
    pub write: Option<(Write, Reach)>,
}

/// The scopes that one pattern of a policy names.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(super) enum RegisterScope {
    Cell,
    Domain,
    OwnPool,
    EveryPool,
}

#[cfg(verus_keep_ghost)]
verus! {

/// The class covers one pool (mirrors `rtdb_register_schema::register::family::pool_scoped`).
pub open spec fn is_pool_scoped(class: GrantClass) -> bool {
    class is SelfOwned || class is PoolCreateOnly || class is PoolMutable
}

/// The class lets its holder create a record and never replace one (mirrors `rtdb_register_schema::register::family::creates_only`).
pub open spec fn is_create_only(class: GrantClass) -> bool {
    class is PoolCreateOnly || class is CellCreateOnly || class is CellTrustCreateOnly
}

/// Only the records of a pool are told apart by pool.
pub open spec fn suits(class: GrantClass, reach: Reach) -> bool { reach is Scope <==> !is_pool_scoped(class) }

/// The records by which Control rules the cell.
pub open spec fn rules_the_cell(class: GrantClass) -> bool {
    class is CellAdmin || class is CellTrustCreateOnly || class is CellControlOnly
}

/// The write can replace or delete a record that stands.
pub open spec fn overwrites(write: Option<(Write, Reach)>) -> bool {
    write matches Some((how, _)) && !(how is CreateOnly)
}

/// The write can replace a record with the tag that was read, by a right that the bucket's policy could take away.
pub open spec fn overwrites_by_condition(write: Option<(Write, Reach)>) -> bool {
    write matches Some((how, _)) && (how is Conditional || how is Membership)
}

/// What a grant of `principal` under `class` must keep to.
pub open spec fn keeps_to(principal: Principal, class: GrantClass, out: Grant) -> bool {
    &&& out.read matches Some(reach) ==> suits(class, reach)
    &&& out.write matches Some((_, reach)) ==> suits(class, reach)
    // Who writes a record reads it, at least where they write it.
    &&& out.write matches Some((_, there)) ==> (out.read matches Some(seen) && (seen == there || seen is EveryPool))
    // In another pool, and in the records that rule the cell, only Control writes.
    &&& !(principal is Control) ==> (out.write matches Some((_, reach)) ==> !(reach is EveryPool) && !rules_the_cell(class))
    &&& !(principal is Control) && class is CellControlOnly ==> out.read is None
    // Only the writers, which judge a commit by the trust facts, and Control read them.
    &&& !(principal is Control || principal is Node) && class is CellTrustCreateOnly ==> out.read is None
    &&& !(principal is Control) && is_create_only(class) ==> !overwrites(out.write)
    // Trust is told once, also by Control.
    &&& class is CellTrustCreateOnly ==> !overwrites(out.write)
    // Control never makes or removes a member's presence.
    &&& principal is Control && class is SelfOwned ==> (out.write matches Some((how, _)) && how is Swap)
    &&& principal is Ingress ==> out.write is None
    &&& principal is Follower && !(class is SelfOwned) ==> out.write is None
    &&& principal is Worker && !(class is SelfOwned) ==> out.read is None && out.write is None
}

/// What each role needs in order to work at all.
pub open spec fn suffices(principal: Principal, class: GrantClass, out: Grant) -> bool {
    &&& principal is Node ==> (out.write is Some <==> !rules_the_cell(class)) && (out.read is Some <==> !(class is CellControlOnly))
    &&& principal is Node && !rules_the_cell(class) && !is_create_only(class) ==> overwrites_by_condition(out.write)
    &&& principal is Control && rules_the_cell(class) ==> out.read is Some && out.write is Some
    &&& class is SelfOwned ==> out.read is Some
}

}

#[cfg_attr(verus_keep_ghost, verus_verify)]
impl Grant {
    const NONE: Self = Self { read: None, write: None };

    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out.read == Some(reach), out.write is None))]
    const fn read(reach: Reach) -> Self {
        Self { read: Some(reach), write: None }
    }

    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out.read == Some(read), out.write == Some((write, reach))))]
    const fn write(read: Reach, write: Write, reach: Reach) -> Self {
        Self { read: Some(read), write: Some((write, reach)) }
    }
}

/// The one access decision: what `principal` may do under `class`.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures keeps_to(principal, class, out), suffices(principal, class, out)))]
pub const fn grant(principal: Principal, class: GrantClass) -> Grant {
    match (principal, class) {
        (Control, CellControlOnly) => Grant::write(Scope, Write::Conditional, Scope),
        (Node | Follower | Worker | Ingress, CellControlOnly) => Grant::NONE,
        (Node | Follower | Worker, SelfOwned) => Grant::write(OwnPool, Write::Membership, OwnPool),
        (Node, PoolCreateOnly) => Grant::write(EveryPool, Write::CreateOnly, OwnPool),
        (Node, PoolMutable) => Grant::write(EveryPool, Write::Conditional, OwnPool),
        (Node, CellCreateOnly) => Grant::write(Scope, Write::CreateOnly, Scope),
        (Node, CellMutable | DomainMutable) => Grant::write(Scope, Write::Conditional, Scope),
        (Node, CellAdmin | CellTrustCreateOnly) => Grant::read(Scope),
        (Worker, PoolCreateOnly | PoolMutable | CellCreateOnly | CellMutable | CellAdmin | CellTrustCreateOnly | DomainMutable) => Grant::NONE,
        (Follower, PoolCreateOnly | PoolMutable) => Grant::read(EveryPool),
        (Follower, CellCreateOnly | CellMutable | CellAdmin | DomainMutable) => Grant::read(Scope),
        (Follower, CellTrustCreateOnly) => Grant::NONE,
        (Ingress, SelfOwned) => Grant::read(EveryPool),
        (Ingress, CellCreateOnly | CellAdmin) => Grant::read(Scope),
        (Ingress, PoolCreateOnly | PoolMutable | CellMutable | CellTrustCreateOnly | DomainMutable) => Grant::NONE,
        (Control, SelfOwned) => Grant::write(EveryPool, Write::Swap, EveryPool),
        (Control, PoolMutable) => Grant::write(EveryPool, Write::Conditional, EveryPool),
        (Control, CellCreateOnly | CellAdmin) => Grant::write(Scope, Write::Conditional, Scope),
        (Control, CellTrustCreateOnly) => Grant::write(Scope, Write::CreateOnly, Scope),
        (Control, PoolCreateOnly | CellMutable | DomainMutable) => Grant::NONE,
    }
}

/// Whether a role that lists the records of a cell by class lists this one, given its grant there. The names of records say
/// something too, so who may not read a class doesn't learn its names.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == (own.read is Some)))]
pub(super) const fn may_list(own: Grant) -> bool { own.read.is_some() }

/// Whether the bucket's own policy refuses a node every replacement and deletion in a class, given the node's grant there: it
/// reads the records and may overwrite none. So a wrong role policy alone gives no node such a right.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == (node.read is Some && !overwrites_by_condition(node.write))))]
pub(super) const fn shields(node: Grant) -> bool {
    node.read.is_some() && !matches!(node.write, Some((Write::Conditional | Write::Membership, _)))
}

/// Bucket denials cover every pool for a protected pool class, even when the caller belongs to just one.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out is Some <==> (is_create_only(class) || class is CellAdmin),
    out matches Some(reach) ==> reach == (if is_pool_scoped(class) { EveryPool } else { Scope }),
))]
pub(super) const fn protected_reach(class: GrantClass) -> Option<Reach> {
    if !shields(grant(Node, class)) {
        return None;
    }
    match class.scope_kind() {
        ScopeKind::Pool => Some(EveryPool),
        ScopeKind::Cell | ScopeKind::Domain => Some(Scope),
    }
}

/// The pattern that a grant writes for the scope, or `None` for a reach that the scope kind does not have.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out is Some <==> (reach is Scope <==> !(kind is Pool)),
    out matches Some(scope) ==> match scope {
        RegisterScope::Cell => kind is Cell,
        RegisterScope::Domain => kind is Domain,
        RegisterScope::OwnPool => kind is Pool && reach is OwnPool,
        RegisterScope::EveryPool => kind is Pool && reach is EveryPool,
    },
))]
pub(super) const fn scope_of(kind: ScopeKind, reach: Reach) -> Option<RegisterScope> {
    match (kind, reach) {
        (ScopeKind::Cell, Scope) => Some(RegisterScope::Cell),
        (ScopeKind::Domain, Scope) => Some(RegisterScope::Domain),
        (ScopeKind::Pool, OwnPool) => Some(RegisterScope::OwnPool),
        (ScopeKind::Pool, EveryPool) => Some(RegisterScope::EveryPool),
        (ScopeKind::Pool, Scope) | (ScopeKind::Cell | ScopeKind::Domain, OwnPool | EveryPool) => None,
    }
}

//! Which process may write: the decisions behind a certificate's role (X-23).
//!
//! A certificate names a pool, at most one reading role and at most one Logkeeper access. `stated` reads the role from
//! them, and only a data pool's certificate that states the writer's access and no reading role makes a `Member`.
//! `access` is what a certificate of a role states, so a follower's or an analytical reader's never states the writer's.
//! `may_write` gives the right to write to exactly the
//! role whose certificate states the writer's access. `runs` lets a process start, and advertise itself, only under the role that its kind requires.
//!
//! Verus area `pool_role` checks each decision, and `an_issued_role_is_read_back` and `only_a_member_runs_a_writer` join
//! them. A keeper's refusal of a write under any other access is Logkeeper's. That the issuance function certifies a
//! follower's task as a follower rests on the platform identity that it reads.

#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// What a certificate's holder is to its pool. A member holds, moves or compacts its data pool's databases (a node or a
/// worker, which no certificate tells apart); a read follower serves the reads its pool's nodes relay to it and writes
/// nothing; an analytical reader serves cut views of its pool's databases to its own clients, writes nothing and
/// sends no cell act. The processes of the three reserved pools are kinds of their own, so no check that admits a member
/// admits one of them. The issuance function decides the role from the caller's platform identity, so a process never
/// takes it from its own configuration.
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, Eq, Hash, PartialEq, serde::Serialize, serde::Deserialize))]
#[derive(Clone, Copy)]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify(external_derive(Serialize), external_derive(Deserialize)))]
pub enum PoolRole {
    /// The one role that may write customer data. Its certificate says so (`urn:logkeeper:role:writer`).
    Member,
    Follower,
    AnalyticalReader,
    Control,
    Ingress,
    Keeper,
}

/// A pool by what its processes are: a data pool, or one of the three reserved ones.
#[derive(Clone, Copy)]
pub enum PoolKind {
    Data,
    Control,
    Ingress,
    Keeper,
}

/// The Logkeeper access of a data pool's certificate.
#[derive(Clone, Copy)]
pub enum Access {
    Writer,
    Reader,
}

/// The Logkeeper access as a certificate states it. `Unknown` is a value that names neither access.
#[derive(Clone, Copy)]
pub enum StatedAccess {
    Absent,
    Known(Access),
    Unknown,
}

/// What a process is started, or advertises itself, as.
#[derive(Clone, Copy)]
pub enum ProcessKind {
    Node,
    Worker,
    Follower,
    /// A node that only serves cut views (`is_stateless_analytical_reader`).
    AnalyticalReader,
    Control,
    Ingress,
}

#[cfg(verus_keep_ghost)]
verus! {

pub open spec fn held(role: PoolRole, pool: PoolKind) -> bool {
    match role {
        PoolRole::Member | PoolRole::Follower | PoolRole::AnalyticalReader => pool is Data,
        PoolRole::Control => pool is Control,
        PoolRole::Ingress => pool is Ingress,
        PoolRole::Keeper => pool is Keeper,
    }
}

/// The access that a certificate of `role` states.
pub open spec fn access_of(role: PoolRole) -> Option<Access> {
    match role {
        PoolRole::Member => Some(Access::Writer),
        PoolRole::Follower | PoolRole::AnalyticalReader => Some(Access::Reader),
        PoolRole::Control | PoolRole::Ingress | PoolRole::Keeper => None,
    }
}

/// The reading role that a certificate of `role` names beside its access.
pub open spec fn named_of(role: PoolRole) -> Option<PoolRole> {
    match role {
        PoolRole::Follower | PoolRole::AnalyticalReader => Some(role),
        _ => None,
    }
}

pub open spec fn as_stated(access: Option<Access>) -> StatedAccess {
    match access { Some(access) => StatedAccess::Known(access), None => StatedAccess::Absent }
}

/// The role that a certificate states: the one whose own certificate has exactly these names.
pub open spec fn states(pool: PoolKind, named: Option<PoolRole>, access: StatedAccess, role: PoolRole) -> bool {
    held(role, pool) && named == named_of(role) && access == as_stated(access_of(role))
}

/// The processes that write a pool's databases.
pub open spec fn writes(process: ProcessKind) -> bool { process is Node || process is Worker }

pub open spec fn required_of(process: ProcessKind) -> PoolRole {
    match process {
        ProcessKind::Node | ProcessKind::Worker => PoolRole::Member,
        ProcessKind::Follower => PoolRole::Follower,
        ProcessKind::AnalyticalReader => PoolRole::AnalyticalReader,
        ProcessKind::Control => PoolRole::Control,
        ProcessKind::Ingress => PoolRole::Ingress,
    }
}

/// The names of an issued certificate state its role and no other.
pub proof fn an_issued_role_is_read_back(pool: PoolKind, role: PoolRole, read: PoolRole)
    requires
        held(role, pool),
        states(pool, named_of(role), as_stated(access_of(role)), read),
    ensures read == role,
{}

/// A process that writes runs only under a certificate that states the writer's access, for a data pool.
pub proof fn only_a_member_runs_a_writer(
    pool: PoolKind, named: Option<PoolRole>, access: StatedAccess, certified: PoolRole, process: ProcessKind,
)
    requires
        states(pool, named, access, certified),
        certified == required_of(process),
        writes(process),
    ensures
        pool is Data,
        named is None,
        access == StatedAccess::Known(Access::Writer),
{}

}

/// The role of a pool's own process: the member of a data pool, or the single kind of a reserved pool.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures held(out, pool), out is Member <==> pool is Data))]
pub const fn of_pool(pool: PoolKind) -> PoolRole {
    match pool {
        PoolKind::Data => PoolRole::Member,
        PoolKind::Control => PoolRole::Control,
        PoolKind::Ingress => PoolRole::Ingress,
        PoolKind::Keeper => PoolRole::Keeper,
    }
}

/// Whether a process of `pool` can have `role`.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == held(role, pool)))]
pub const fn held_in(role: PoolRole, pool: PoolKind) -> bool {
    match (role, pool) {
        (PoolRole::Member | PoolRole::Follower | PoolRole::AnalyticalReader, PoolKind::Data) => true,
        (PoolRole::Control, PoolKind::Control) => true,
        (PoolRole::Ingress, PoolKind::Ingress) => true,
        (PoolRole::Keeper, PoolKind::Keeper) => true,
        _ => false,
    }
}

/// The Logkeeper access this role's certificate states. A reserved pool's certificate states none.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == access_of(role)))]
pub const fn access(role: PoolRole) -> Option<Access> {
    match role {
        PoolRole::Member => Some(Access::Writer),
        PoolRole::Follower | PoolRole::AnalyticalReader => Some(Access::Reader),
        PoolRole::Control | PoolRole::Ingress | PoolRole::Keeper => None,
    }
}

/// The role a certificate of `pool` states. Nothing is read from an absent URI: a data-pool certificate that states no
/// access, or an access and a role that disagree, names no role.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out matches Some(role) ==> states(pool, named, access, role),
        out is None ==> forall|role: PoolRole| !states(pool, named, access, role),
))]
pub const fn stated(pool: PoolKind, named: Option<PoolRole>, access: StatedAccess) -> Option<PoolRole> {
    match (pool, named, access) {
        (PoolKind::Data, None, StatedAccess::Known(Access::Writer)) => Some(PoolRole::Member),
        (PoolKind::Data, Some(PoolRole::Follower), StatedAccess::Known(Access::Reader)) => Some(PoolRole::Follower),
        (PoolKind::Data, Some(PoolRole::AnalyticalReader), StatedAccess::Known(Access::Reader)) => Some(PoolRole::AnalyticalReader),
        (PoolKind::Control, None, StatedAccess::Absent) => Some(PoolRole::Control),
        (PoolKind::Ingress, None, StatedAccess::Absent) => Some(PoolRole::Ingress),
        (PoolKind::Keeper, None, StatedAccess::Absent) => Some(PoolRole::Keeper),
        _ => None,
    }
}

/// Whether a process under a certificate of this role may write its pool's databases: exactly when the certificate states
/// the writer's access, which a keeper asks for too.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> access_of(role) == Some(Access::Writer)))]
pub const fn may_write(role: PoolRole) -> bool { matches!(role, PoolRole::Member) }

/// Whether a process of this kind may run, or advertise itself, under a certificate of `certified`.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == (certified == required_of(process))))]
pub const fn runs(certified: PoolRole, process: ProcessKind) -> bool {
    match (process, certified) {
        (ProcessKind::Node | ProcessKind::Worker, PoolRole::Member) => true,
        (ProcessKind::Follower, PoolRole::Follower) => true,
        (ProcessKind::AnalyticalReader, PoolRole::AnalyticalReader) => true,
        (ProcessKind::Control, PoolRole::Control) => true,
        (ProcessKind::Ingress, PoolRole::Ingress) => true,
        _ => false,
    }
}

impl PoolRole {
    /// Whether a process of this kind may run, or advertise itself, under a certificate of this role.
    pub const fn runs(self, process: ProcessKind) -> bool { runs(self, process) }
}

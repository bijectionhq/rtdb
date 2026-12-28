//! What a register family declares: who may write it, how, and under which key.
//!
//! Each grant class and each scope has a key segment of its own, so an access policy over one never reaches another.
//! `verification/verus/control_family` mounts this file.

#![allow(unexpected_cfgs)]

#[cfg(all(verus_keep_ghost, feature = "verus"))]
use vstd::prelude::*;

use super::WriteDiscipline;

/// The durable `<owner>` key segment of a [`RegisterFamily`], declared by [`register_owner!`](crate::register_owner).
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Hash)]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub struct Owner {
    pub(super) segment: &'static str,
}

#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verus_verify)]
impl Owner {
    /// Internal constructor used only by [`register_owner!`](crate::register_owner).
    #[doc(hidden)]
    #[cfg_attr(all(verus_keep_ghost, feature = "verus"), verus_spec(out => ensures out.word() == segment@))]
    pub const fn __from_macro_segment(segment: &'static str) -> Self {
        Self { segment }
    }

    #[cfg_attr(all(verus_keep_ghost, feature = "verus"), verus_spec(out => ensures out@ == self.word()))]
    pub const fn as_str(self) -> &'static str {
        self.segment
    }
}

/// Scope kind leading every register key: `rtdb/<scope-kind>/<scope>/<class>/<owner>/<family>/...`.
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Hash)]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub enum ScopeKind {
    Pool,
    Cell,
    Domain,
}

#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verus_verify)]
impl ScopeKind {
    #[cfg_attr(all(verus_keep_ghost, feature = "verus"), verus_spec(out => ensures kind_named(out@) == Some(self)))]
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::Pool => "pool",
            Self::Cell => "cell",
            Self::Domain => "domain",
        }
    }
}

/// IAM grant class carried in every register key so Terraform writes one statement per
/// `(role, scope kind, class)` without enumerating families (T45).
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Hash)]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub enum GrantClass {
    /// Process-owned key confined by a principal-tag IAM variable (e.g. member presence). Control may replace the value
    /// it observed, and neither creates nor deletes one.
    SelfOwned,
    /// Pool-scoped create-only records (e.g. pool domain binding, immutable index pages).
    PoolCreateOnly,
    /// Pool-scoped CAS and deletable records (e.g. due reports, receipts, names).
    PoolMutable,
    /// Cell-scoped create-only records (e.g. route/birth claims, terminal and quarantine evidence).
    CellCreateOnly,
    /// Cell-scoped CAS and deletable records written by pool nodes (e.g. census fence).
    CellMutable,
    /// Cell-scoped admin-managed records (e.g. routes/named operator swaps, grant roots).
    CellAdmin,
    /// Cell-scoped immutable trust facts created by Control and read by writers.
    CellTrustCreateOnly,
    /// Cell-scoped register contents accessible only through Control.
    CellControlOnly,
    /// Domain-scoped CAS and deletable records (e.g. masking marks, placed reclaim).
    DomainMutable,
}

#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verus_verify)]
impl GrantClass {
    #[cfg_attr(all(verus_keep_ghost, feature = "verus"), verus_spec(out => ensures
        (out is Domain) == (self is DomainMutable),
        (out is Pool) == pool_scoped(self),
    ))]
    pub const fn scope_kind(self) -> ScopeKind {
        match self {
            Self::SelfOwned | Self::PoolCreateOnly | Self::PoolMutable => ScopeKind::Pool,
            Self::CellCreateOnly | Self::CellMutable | Self::CellAdmin | Self::CellTrustCreateOnly => ScopeKind::Cell,
            Self::CellControlOnly => ScopeKind::Cell,
            Self::DomainMutable => ScopeKind::Domain,
        }
    }

    #[cfg_attr(all(verus_keep_ghost, feature = "verus"), verus_spec(out => ensures class_named(out@) == Some(self)))]
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::SelfOwned => "self",
            Self::PoolCreateOnly => "pool-create",
            Self::PoolMutable => "pool-mutable",
            Self::CellCreateOnly => "cell-create",
            Self::CellMutable => "cell-mutable",
            Self::CellAdmin => "cell-admin",
            Self::CellTrustCreateOnly => "cell-trust-create",
            Self::CellControlOnly => "cell-control",
            Self::DomainMutable => "domain-mutable",
        }
    }
}

/// Declared register family: scope kind, grant class, write discipline, durable owner, family name
/// and envelope format version.
///
/// Its [`key`](Self::key) and [`prefix`](Self::prefix) methods are the sole key builders, emitting
/// `rtdb/<scope-kind>/<scope>/<class>/<owner>/<family>/...` with no format-version segment.
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Hash)]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub struct RegisterFamily {
    pub(super) grant_class: GrantClass,
    pub(super) write_discipline: WriteDiscipline,
    pub(super) owner: Owner,
    pub(super) family: &'static str,
    pub(super) format: u32,
}

/// The physical, unqualified register namespace before choosing a scope name.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub enum RegisterNamespace {
    Scope(ScopeKind),
    Class(GrantClass),
    Family(RegisterFamily),
}

#[cfg(all(verus_keep_ghost, feature = "verus"))]
verus! {

broadcast use vstd::string::axiom_new_strlit_view_id;

/// The scope whose key segment is `word`.
pub open spec fn kind_named(word: Seq<char>) -> Option<ScopeKind> {
    if word == "pool"@ {
        Some(ScopeKind::Pool)
    } else if word == "cell"@ {
        Some(ScopeKind::Cell)
    } else if word == "domain"@ {
        Some(ScopeKind::Domain)
    } else {
        None
    }
}

/// The grant class whose key segment is `word`.
pub open spec fn class_named(word: Seq<char>) -> Option<GrantClass> {
    if word == "self"@ {
        Some(GrantClass::SelfOwned)
    } else if word == "pool-create"@ {
        Some(GrantClass::PoolCreateOnly)
    } else if word == "pool-mutable"@ {
        Some(GrantClass::PoolMutable)
    } else if word == "cell-create"@ {
        Some(GrantClass::CellCreateOnly)
    } else if word == "cell-mutable"@ {
        Some(GrantClass::CellMutable)
    } else if word == "cell-admin"@ {
        Some(GrantClass::CellAdmin)
    } else if word == "cell-trust-create"@ {
        Some(GrantClass::CellTrustCreateOnly)
    } else if word == "cell-control"@ {
        Some(GrantClass::CellControlOnly)
    } else if word == "domain-mutable"@ {
        Some(GrantClass::DomainMutable)
    } else {
        None
    }
}

/// The class covers one pool.
pub open spec fn pool_scoped(class: GrantClass) -> bool {
    class is SelfOwned || class is PoolCreateOnly || class is PoolMutable
}

/// The class lets its holder create a record and never replace one.
pub open spec fn creates_only(class: GrantClass) -> bool {
    class is PoolCreateOnly || class is CellCreateOnly || class is CellTrustCreateOnly
}

impl Owner {
    pub closed spec fn word(self) -> Seq<char> { self.segment@ }
}

impl RegisterFamily {
    pub closed spec fn class(self) -> GrantClass { self.grant_class }

    pub closed spec fn discipline(self) -> WriteDiscipline { self.write_discipline }

    pub closed spec fn holder(self) -> Owner { self.owner }

    pub closed spec fn name(self) -> Seq<char> { self.family@ }

    pub closed spec fn version(self) -> u32 { self.format }
}

} // verus!

#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verus_verify)]
impl RegisterFamily {
    #[cfg_attr(all(verus_keep_ghost, feature = "verus"), verus_spec(out => ensures
        out.class() == grant_class, out.discipline() == write_discipline, out.holder() == owner,
        out.name() == family@, out.version() == format,
    ))]
    pub const fn new(
        grant_class: GrantClass,
        write_discipline: WriteDiscipline,
        owner: Owner,
        family: &'static str,
        format: u32,
    ) -> Self {
        Self { grant_class, write_discipline, owner, family, format }
    }

    #[cfg_attr(all(verus_keep_ghost, feature = "verus"), verus_spec(out => ensures (out is Domain) == (self.class() is DomainMutable), (out is Pool) == pool_scoped(self.class())))]
    pub const fn scope_kind(self) -> ScopeKind { self.grant_class.scope_kind() }
    #[cfg_attr(all(verus_keep_ghost, feature = "verus"), verus_spec(out => ensures out == self.class()))]
    pub const fn grant_class(self) -> GrantClass { self.grant_class }
    #[cfg_attr(all(verus_keep_ghost, feature = "verus"), verus_spec(out => ensures out == self.discipline()))]
    pub const fn write_discipline(self) -> WriteDiscipline { self.write_discipline }
    #[cfg_attr(all(verus_keep_ghost, feature = "verus"), verus_spec(out => ensures out == self.holder()))]
    pub const fn owner(self) -> Owner { self.owner }
    #[cfg_attr(all(verus_keep_ghost, feature = "verus"), verus_spec(out => ensures out@ == self.name()))]
    pub const fn family(self) -> &'static str { self.family }
    #[cfg_attr(all(verus_keep_ghost, feature = "verus"), verus_spec(out => ensures out == self.version()))]
    pub const fn format(self) -> u32 { self.format }
}

#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verus_verify)]
impl RegisterNamespace {
    #[cfg_attr(all(verus_keep_ghost, feature = "verus"), verus_spec(out => ensures match self {
        RegisterNamespace::Scope(kind) => out == kind,
        RegisterNamespace::Class(class) => (out is Domain) == (class is DomainMutable) && (out is Pool) == pool_scoped(class),
        RegisterNamespace::Family(family) =>
            (out is Domain) == (family.class() is DomainMutable) && (out is Pool) == pool_scoped(family.class()),
    }))]
    pub const fn scope_kind(self) -> ScopeKind {
        match self {
            Self::Scope(kind) => kind,
            Self::Class(class) => class.scope_kind(),
            Self::Family(family) => family.scope_kind(),
        }
    }

    /// The one grant class of the namespace, unless it spans every class of its scope.
    #[cfg_attr(all(verus_keep_ghost, feature = "verus"), verus_spec(out => ensures match self {
        RegisterNamespace::Scope(_) => out is None,
        RegisterNamespace::Class(class) => out == Some(class),
        RegisterNamespace::Family(family) => out == Some(family.class()),
    }))]
    pub const fn grant_class(self) -> Option<GrantClass> {
        match self {
            Self::Scope(_) => None,
            Self::Class(class) => Some(class),
            Self::Family(family) => Some(family.grant_class()),
        }
    }

    /// The one family of the namespace, unless it spans several.
    #[cfg_attr(all(verus_keep_ghost, feature = "verus"), verus_spec(out => ensures match self {
        RegisterNamespace::Family(family) => out == Some(family),
        _ => out is None,
    }))]
    pub const fn family(self) -> Option<RegisterFamily> {
        match self {
            Self::Family(family) => Some(family),
            Self::Scope(_) | Self::Class(_) => None,
        }
    }
}

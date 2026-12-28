//! Which Terraform module owns each role and policy, and where its template lives.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

use super::grant_types::Principal;

/// The Terraform module a section is rendered in.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub enum Root {
    /// The cell module, `aws/terraform/rtdb-cell`: the cell-wide roles and the bucket policies, over no pool.
    Cell,
    /// The pool module, `aws/terraform/rtdb-pool`: one pool's node, worker and follower roles.
    Pool,
}

#[cfg_attr(verus_keep_ghost, verus_verify)]
impl Root {
    /// The root whose module renders `principal`'s statements.
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
        out is Pool <==> (principal is Node || principal is Worker || principal is Follower),
        out is Cell <==> (principal is Ingress || principal is Control),
    ))]
    pub const fn of(principal: Principal) -> Self {
        match principal {
            Principal::Node | Principal::Worker | Principal::Follower => Self::Pool,
            Principal::Ingress | Principal::Control => Self::Cell,
        }
    }

    /// The module directory, from the repository root, that holds this root's templates.
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
        self is Cell ==> out@ == "aws/terraform/rtdb-cell"@,
        self is Pool ==> out@ == "aws/terraform/rtdb-pool"@,
    ))]
    pub const fn module(self) -> &'static str {
        match self {
            Self::Cell => "aws/terraform/rtdb-cell",
            Self::Pool => "aws/terraform/rtdb-pool",
        }
    }
}

/// What a template covers, and the root whose module renders it.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub enum Policy {
    /// RTDB's registers bucket, and what the control process and the bucket's own policy say of Logkeeper's.
    Registers(Root),
    /// RTDB's key home, and what a role of RTDB asks or refuses beside Logkeeper's rights in the log's.
    KeyHome(Root),
    /// What a node and a follower of any pool may do with the stores of the log, in Logkeeper's own words.
    /// The cell renders it once for all of its pools.
    Log,
    /// Recovery witness identities and table policies, including both halves of a commissioned partnership.
    Witness,
}

#[cfg_attr(verus_keep_ghost, verus_verify)]
impl Policy {
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
        self matches Policy::Registers(root) ==> out == root,
        self matches Policy::KeyHome(root) ==> out == root,
        (self is Log || self is Witness) ==> out is Cell,
    ))]
    pub const fn root(self) -> Root {
        match self {
            Self::Registers(root) | Self::KeyHome(root) => root,
            Self::Log | Self::Witness => Root::Cell,
        }
    }

    /// The template's name in its root's module.
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
        self is Registers ==> out@ == "registers-policy.generated.json.tftpl"@,
        self is KeyHome ==> out@ == "key-home-policy.generated.json.tftpl"@,
        self is Log ==> out@ == "log-policy.generated.json.tftpl"@,
        self is Witness ==> out@ == "witness-policy.generated.json.tftpl"@,
    ))]
    pub const fn template_file(self) -> &'static str {
        match self {
            Self::Registers(_) => "registers-policy.generated.json.tftpl",
            Self::KeyHome(_) => "key-home-policy.generated.json.tftpl",
            Self::Log => "log-policy.generated.json.tftpl",
            Self::Witness => "witness-policy.generated.json.tftpl",
        }
    }
}

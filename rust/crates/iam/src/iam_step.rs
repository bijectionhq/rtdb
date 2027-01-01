//! What a statement of the registers bucket asks of a request, and which statements and sections a role has.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

use super::grant_types::{Principal, Write};

/// What the condition of a put says of the record that stands.
#[derive(Clone, Copy)]
pub(super) enum PutTag {
    /// No record may stand.
    Absent,
    /// The record that stands is the one that was read.
    Seen,
}

/// What the role grants for keeper sidecars beside the log heads.
#[derive(Clone, Copy)]
pub(super) enum HeadRight {
    None,
    Read,
    Write,
}

/// The pool that the statements of a section are bound to.
#[derive(Clone, Copy)]
pub(super) enum SectionPool {
    /// The pool of the calling member, which its principal tag names.
    Caller,
    /// The pool of the deployment, if it has one.
    Deployed,
}

#[cfg(verus_keep_ghost)]
verus! {
/// The put cannot replace a record that the role did not read.
pub(super) open spec fn tag_of(form: Write) -> Option<PutTag> {
    match form {
        Write::CreateOnly => Some(PutTag::Absent),
        Write::Swap => Some(PutTag::Seen),
        Write::Conditional | Write::Membership => None,
    }
}

pub(super) open spec fn deletes(form: Write) -> bool {
    form is Conditional || form is Membership
}

pub(super) open spec fn right(principal: Principal) -> HeadRight {
    if principal is Node { HeadRight::Write } else if principal is Follower { HeadRight::Read } else { HeadRight::None }
}
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == tag_of(form)))]
pub(super) fn put_tag(form: Write) -> Option<PutTag> {
    match form {
        Write::CreateOnly => Some(PutTag::Absent),
        Write::Swap => Some(PutTag::Seen),
        Write::Conditional => None,
        Write::Membership => None,
    }
}

/// Whether the statement that lets a role put also lets it delete.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> (deletes(form) && !(form is Membership))))]
pub(super) fn deletes_as_it_puts(form: Write) -> bool {
    match form {
        Write::Conditional => true,
        Write::CreateOnly => false,
        Write::Swap => false,
        Write::Membership => false,
    }
}

/// Whether a statement of its own lets a role delete, and only by the tag that it read.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> (deletes(form) && !(form is Conditional))))]
pub(super) fn deletes_by_tag(form: Write) -> bool {
    match form {
        Write::Membership => true,
        Write::CreateOnly => false,
        Write::Swap => false,
        Write::Conditional => false,
    }
}

/// A node writes keeper sidecars, a follower only reads them, and no other pool role sees them.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == right(principal)))]
pub(super) fn head_right(principal: Principal) -> HeadRight {
    match principal {
        Principal::Node => HeadRight::Write,
        Principal::Follower => HeadRight::Read,
        Principal::Worker | Principal::Ingress | Principal::Control => HeadRight::None,
    }
}

/// Only the worker gets the extra point reads of its pool binding and domain media.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> principal is Worker))]
pub(super) fn worker_binding(principal: Principal) -> bool {
    match principal {
        Principal::Worker => true,
        Principal::Node | Principal::Follower | Principal::Ingress | Principal::Control => false,
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> !(right is None)))]
pub(super) fn reads_heads(right: HeadRight) -> bool {
    match right {
        HeadRight::Read => true,
        HeadRight::Write => true,
        HeadRight::None => false,
    }
}

/// Whether a role gets a statement that lists: one without a prefix would list the whole bucket or nothing.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> prefixes > 0))]
pub(super) fn lists_bucket(prefixes: usize) -> bool {
    prefixes > 0
}

/// Whether a root renders the statements of a role: a pool root those of the pool's roles, the cell root the others.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> (pool_root <==> pool_role)))]
pub(super) fn hosts_role(pool_root: bool, pool_role: bool) -> bool {
    pool_root == pool_role
}

/// Whether the policy of a pool root must be refused, since no pool is bound to it.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> (pool_root && !bound)))]
pub(super) fn lacks_pool(pool_root: bool, bound: bool) -> bool {
    pool_root && !bound
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out is Caller <==> member, out is Deployed <==> !member))]
pub(super) fn section_pool(member: bool) -> SectionPool {
    if member { SectionPool::Caller } else { SectionPool::Deployed }
}

/// Object paths carry the store variable only in an ARN list.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (if arn { Some(store) } else { None }),
))]
pub(super) fn path_prefix_step<T>(arn: bool, store: T) -> Option<T> {
    if arn { Some(store) } else { None }
}

/// Whether a list of resources is the expression of its one resource. Every other count is joined, zero as well.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> resources == 1))]
pub(super) fn stands_alone(resources: usize) -> bool {
    resources == 1
}

#[cfg_attr(verus_keep_ghost, vstd::prelude::verus_verify)]
pub(super) enum ExtraGrant { Binding, Sidecars }

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out == Some(ExtraGrant::Binding) <==> principal is Worker,
    out == Some(ExtraGrant::Sidecars) <==> principal is Node,
    out is None <==> !(principal is Node || principal is Worker),
))]
pub(super) fn extra_grant(principal: Principal) -> Option<ExtraGrant> {
    if worker_binding(principal) { return Some(ExtraGrant::Binding); }
    match head_right(principal) {
        HeadRight::Write => Some(ExtraGrant::Sidecars),
        HeadRight::None | HeadRight::Read => None,
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out == if member { Some(caller) } else { deployed },
))]
pub(super) fn bound_pool<T>(member: bool, caller: T, deployed: Option<T>) -> Option<T> {
    match section_pool(member) {
        SectionPool::Caller => Some(caller),
        SectionPool::Deployed => deployed,
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out == if tagged_delete { specific } else { present },
))]
pub(super) fn match_headers<T>(tagged_delete: bool, present: T, specific: T) -> T {
    if tagged_delete { specific } else { present }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out == if evidence { all_evidence } else { domain },
))]
pub(super) fn sidecar_scope<T>(evidence: bool, domain: T, all_evidence: T) -> T {
    if evidence { all_evidence } else { domain }
}

/// The callers that a condition tells apart by the ARN of their role.
#[cfg_attr(verus_keep_ghost, vstd::prelude::verus_verify)]
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(super) enum Callers {
    /// Every pool's node role.
    Nodes,
    Control,
    /// Every pool's worker role, as the key buckets know it.
    KeyWorkers,
    /// The control role, as the key buckets know it.
    KeyControl,
    /// The designated recovery node of each partner cell.
    PartnerNodes,
    /// Every role of the partner cells.
    Partners,
}

#[cfg_attr(verus_keep_ghost, vstd::prelude::verus_verify)]
pub(super) enum CallerArns<S, L> { One(S), Many(L) }

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures match callers {
    Callers::Nodes => out == CallerArns::<S, L>::One(nodes),
    Callers::Control => out == CallerArns::<S, L>::One(control),
    Callers::KeyWorkers => out == CallerArns::<S, L>::Many(workers),
    Callers::KeyControl => out == CallerArns::<S, L>::Many(key_control),
    Callers::PartnerNodes => out == CallerArns::<S, L>::Many(partner_nodes),
    Callers::Partners => out == CallerArns::<S, L>::Many(partners),
}))]
pub(super) fn caller_arns<S, L>(
    callers: Callers, nodes: S, control: S, workers: L, key_control: L, partner_nodes: L, partners: L,
) -> CallerArns<S, L> {
    match callers {
        Callers::Nodes => CallerArns::One(nodes),
        Callers::Control => CallerArns::One(control),
        Callers::KeyWorkers => CallerArns::Many(workers),
        Callers::KeyControl => CallerArns::Many(key_control),
        Callers::PartnerNodes => CallerArns::Many(partner_nodes),
        Callers::Partners => CallerArns::Many(partners),
    }
}

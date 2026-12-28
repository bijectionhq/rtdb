//! What a statement of the registers bucket asks of a request, and which statements and sections a role has.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// How a role writes the records of a class.
#[derive(Clone, Copy)]
pub(super) enum WriteForm {
    Create,
    /// It replaces and deletes. The bucket policy refuses a put without a condition.
    Replace,
    Swap,
    /// It keeps its own presence record, which it deletes only by the tag that it read.
    Presence,
}

/// What the condition of a put says of the record that stands.
#[derive(Clone, Copy)]
pub(super) enum PutTag {
    /// No record may stand.
    Absent,
    /// The record that stands is the one that was read.
    Seen,
}

/// What a role does with the heads of the log.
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
pub(super) open spec fn tag_of(form: WriteForm) -> Option<PutTag> {
    match form {
        WriteForm::Create => Some(PutTag::Absent),
        WriteForm::Swap => Some(PutTag::Seen),
        WriteForm::Replace | WriteForm::Presence => None,
    }
}

pub(super) open spec fn deletes(form: WriteForm) -> bool {
    form is Replace || form is Presence
}

pub(super) open spec fn right(node: bool, follower: bool) -> HeadRight {
    if node { HeadRight::Write } else if follower { HeadRight::Read } else { HeadRight::None }
}
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == tag_of(form)))]
pub(super) fn put_tag(form: WriteForm) -> Option<PutTag> {
    match form {
        WriteForm::Create => Some(PutTag::Absent),
        WriteForm::Swap => Some(PutTag::Seen),
        WriteForm::Replace => None,
        WriteForm::Presence => None,
    }
}

/// Whether the statement that lets a role put also lets it delete.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> (deletes(form) && !(form is Presence))))]
pub(super) fn deletes_as_it_puts(form: WriteForm) -> bool {
    match form {
        WriteForm::Replace => true,
        WriteForm::Create => false,
        WriteForm::Swap => false,
        WriteForm::Presence => false,
    }
}

/// Whether a statement of its own lets a role delete, and only by the tag that it read.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> (deletes(form) && !(form is Replace))))]
pub(super) fn deletes_by_tag(form: WriteForm) -> bool {
    match form {
        WriteForm::Presence => true,
        WriteForm::Create => false,
        WriteForm::Swap => false,
        WriteForm::Replace => false,
    }
}

/// A node writes the heads of its domain, a follower only reads them, and no other role sees them.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == right(node, follower)))]
pub(super) fn head_right(node: bool, follower: bool) -> HeadRight {
    if node {
        HeadRight::Write
    } else if follower {
        HeadRight::Read
    } else {
        HeadRight::None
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

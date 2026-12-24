// What a reader and a revoker may rely on when an answer leaves.
use crate::authority::DatabaseAdmission;
use crate::carried::{Authorized, DatabaseTarget, ReaderScope};
use crate::delivery_step::{may_leave, Withheld};
use vstd::prelude::*;

verus! {

/// Once the access or the authority of a caller is gone, no later page leaves, and the caller hears that before all else.
pub fn a_withdrawn_right_ends_the_answer(access: Result<(), u64>, authority: Result<(), u64>, interrupted: bool, current: bool)
    requires access is Err || authority is Err,
{
    let out = may_leave(access, authority, interrupted, current);
    assert(out matches Err(Withheld::Refused(_)));
}

/// An answer that was read from an attachment does not leave once another one has its name.
pub fn a_replaced_attachment_delivers_nothing(access: Result<(), u64>, authority: Result<(), u64>, interrupted: bool) {
    let out = may_leave(access, authority, interrupted, false);
    assert(out is Err);
}

/// A caller that keeps its rights is never refused as one that lost them.
pub fn a_kept_right_is_never_told_as_lost(interrupted: bool, current: bool) {
    let out = may_leave::<u64>(Ok(()), Ok(()), interrupted, current);
    assert(!(out matches Err(Withheld::Refused(_))));
}

/// A configured account reads under the labels of its own grant.
pub(crate) fn a_configured_read_sees_its_own_labels(granted: ReaderScope) {
    let ghost labels = granted;
    let admission = DatabaseAdmission::Configured(granted);
    let seen = admission.reader_scope();
    assert(*seen == labels);
}

/// A chain that is refused in the middle of an answer ends it. It is never carried on as a configured account.
pub(crate) fn a_refused_chain_admits_nothing_more(permit: Authorized<DatabaseTarget>, why: u64) {
    let admission = DatabaseAdmission::Capability(permit);
    let refuse = |_admitted: &Authorized<DatabaseTarget>| -> (out: Result<Authorized<DatabaseTarget>, u64>)
        ensures out == Err::<Authorized<DatabaseTarget>, u64>(why)
    { Err(why) };
    let out = admission.advanced_by(refuse);
    assert(out == Err::<DatabaseAdmission, u64>(why));
}

}

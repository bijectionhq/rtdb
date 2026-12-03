use crate::{ack::may_acknowledge, admission_bounds::fold_matches, ready::{Readiness, readiness}};
use vstd::prelude::*;

verus! {

pub fn admit_requires_fold(announced: &[u8; 32], decoded: &[u8; 32])
    requires announced@ != decoded@,
{
    let matches = fold_matches(announced, decoded);
    assert(!matches);
}

pub fn readiness_has_no_grant(cut: u64, head: u64, linearizable: bool, target: u64)
    requires !linearizable || cut <= head,
{
    let verdict = readiness(cut, head, linearizable, Some(cut), target, true);
    assert(verdict == Readiness::Writable(cut));
}

pub fn sealed_but_unapplied_is_never_writable(cut: u64, seal: u64)
    requires cut < seal,
{
    let verdict = readiness(cut, seal, true, Some(seal), seal, true);
    assert(verdict is Replaying);
}

pub fn acknowledged_head_cannot_prove_regression(cut: u64, head: u64)
    requires head < cut,
{
    let verdict = readiness(cut, head, false, None, cut, false);
    assert(verdict is AtCut);
}

pub fn unapplied_record_cannot_be_acknowledged(at: u64, durable: u64, applied: u64)
    requires applied < at,
{
    let ack = may_acknowledge(at, durable, applied, true);
    assert(!ack);
}

}

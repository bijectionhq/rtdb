use crate::{ack::may_acknowledge, ready::readiness};
use vstd::prelude::*;

verus! {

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

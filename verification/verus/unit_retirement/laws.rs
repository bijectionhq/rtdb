//! What the steps of a retirement mean for a unit that somebody may still read.

use crate::{
    admission::{Admission, Payment, RecoveryTarget},
    close_run::{self, sendless, CloseRun, Compare},
    contract::{Law, Next},
    family::KeyFamily,
    gate::{admits, unread, Job},
    pay_run::{self, absent, copy_gone, erased, settled, PayRun},
    send_run::{self, admitted, announced, counted_off, never_sent, refused, stands, SendRun},
};
use vstd::prelude::*;

verus! {

/// A family that has registers is never deleted without them, and a scan resumes only what a retirement could have begun.
fn a_family_has_one_way_out(family: KeyFamily) {
    let closed_first = admits(Job::Retire, family, true);
    let unfenced = admits(Job::Unfenced, family, true);
    let resumed = admits(Job::Resume, family, true);
    let lease = admits(Job::Lease, family, true);
    assert(closed_first != unfenced);
    assert(resumed ==> closed_first);
    assert(lease ==> unfenced);
}

/// A name is told as paid for only when its copy in the recovery bucket and its object are gone.
proof fn a_paid_name_is_empty<T, E>(bucket: String, tag: T)
    requires
        <PayRun<'_, T> as Law<pay_run::Ask<'_, T>, pay_run::Told<E>, pay_run::End<E>>>::meets(
            Payment::Erase(RecoveryTarget::Bucket(bucket), tag), Ok(())),
    ensures copy_gone(bucket@), erased(), absent(), settled(tag),
{
}

/// The register says that nothing is owed only after a read found nothing under the name.
proof fn the_register_is_settled_last<T, E>(run: PayRun<'_, T>, tag: &T)
    requires
        <PayRun<'_, T> as Law<pay_run::Ask<'_, T>, pay_run::Told<E>, pay_run::End<E>>>::awaits(
            &run, pay_run::Ask::Settle(tag)),
    ensures erased(), absent(),
{
}

/// Whoever holds an open name, by a lease, a hold, a fork or a publication on its way, is asked for nothing: the payment ends
/// without an act.
fn a_held_name_loses_nothing(ships: bool) {
    let payment: Payment<u64> = Payment::Held;
    let next = pay_run::begin::<u64, u64>(&payment, ships);
    assert(next matches Next::Done(Err(_)));
}

/// No name closes on evidence that is about another object, or that was read before the register was sampled.
fn no_name_closes_on_early_evidence(names: bool, follows: bool, ended: Option<bool>, family: KeyFamily, state: Admission)
    requires state.valid(),
{
    let next = close_run::begin::<u64, u64>(close_run::judged(names, follows, ended, family), state, 0);
    assert(next is Ask ==> names && follows && ended != Some(false));
}

/// A send without an answer holds its name open wherever a reader would take what it stores.
fn an_unanswered_send_holds_a_readable_name(family: KeyFamily, state: Admission)
    requires state.valid(), !unread(family), !sendless(state),
{
    let next = close_run::begin::<u64, u64>(close_run::judged(true, true, None, family), state, 0);
    assert(!(next is Ask));
}

/// A caller hears that a name is closed only where its register is.
proof fn a_closed_name_has_a_closed_register<T, E>()
    requires <CloseRun as Law<Compare<T>, close_run::Told<E>, close_run::End<E>>>::meets((), Ok(true)),
    ensures close_run::closed(),
{
}

/// A caller that hears of an object, and may name it, hears so after the provider stored the bytes, and the name was still open
/// after that.
proof fn an_object_is_told_of_only_after_it_stands<T, E>(receipt: T)
    requires <SendRun<T, E> as Law<send_run::Ask, send_run::Told<T, E>, send_run::End<T, E>>>::meets((), Ok(receipt)),
    ensures announced(), admitted(), stands(receipt), counted_off(),
{
}

/// The register counts a send off only where the bytes stand, were refused for good, or never left. So a name can't be closed
/// for a reader's bytes that may still arrive.
proof fn a_send_that_may_still_arrive_stays_counted<T, E>(run: SendRun<T, E>)
    requires
        <SendRun<T, E> as Law<send_run::Ask, send_run::Told<T, E>, send_run::End<T, E>>>::awaits(&run, send_run::Ask::CountOff),
    ensures (exists|receipt: T| #[trigger] stands(receipt)) || refused() || never_sent(),
{
}

}

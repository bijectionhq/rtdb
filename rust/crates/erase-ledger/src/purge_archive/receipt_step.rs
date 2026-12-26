//! What the proposer of a purge receipt writes over the record that it was shown. `P` is the receipt itself.
//!
//! A published receipt is final: no step here writes over one. [`publishing`] alone makes it.
//! A receipt that was given up is final too, so only one of the two answers is ever told.
//! Verus areas `purge_proposal`, `erase_last_word` and `receipt_published`.

#![allow(unexpected_cfgs)]

use rtdb_store::register::Ruling;
#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// A proposal reserves the first complete observation but does not close admission.
/// Only the publisher after a durable arm, or the invitation itself, makes it visible.
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(serde::Serialize, serde::Deserialize))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify(external_derive(Serialize), external_derive(Deserialize)))]
pub(super) enum Receipt<P> {
    Prepared(P),
    // Only reviewed nonmembers remain in evidence.databases on disk.
    PublishedDelta(P),
    /// No proposal stands. One that did was older than a write, a failed audit or a debt of its erase. The next one takes its place.
    Withdrawn,
    /// The issuer ended and its erase can not be proved ([`crate::unproven`]). No receipt is published here any more.
    GivenUp,
}

/// The receipt that stands was published, so it is not taken back.
pub(super) struct Published;

/// Proposes `receipt` where none stands. The first proposal wins.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures match out {
    Ruling::Keep => held matches Some(held) && !(held is Withdrawn),
    Ruling::Write(next) => {
        &&& held matches Some(held) ==> held is Withdrawn
        &&& next matches Receipt::Prepared(proposed) && cloned::<P>(*receipt, proposed)
    },
    Ruling::Refuse(_) => false,
}))]
pub(super) fn preparing<P: Clone>(held: Option<&Receipt<P>>, receipt: &P) -> Ruling<Receipt<P>, Published> {
    match held {
        None | Some(Receipt::Withdrawn) => Ruling::Write(Receipt::Prepared(receipt.clone())),
        Some(Receipt::Prepared(_) | Receipt::PublishedDelta(_)) => Ruling::Keep,
        Some(Receipt::GivenUp) => Ruling::Keep,
    }
}

/// Takes back a proposal that is not published.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures match out {
    Ruling::Keep => held matches Some(held) ==> (held is Withdrawn || held is GivenUp),
    Ruling::Write(next) => next is Withdrawn && (held matches Some(held) && held is Prepared),
    Ruling::Refuse(_) => held matches Some(held) && held is PublishedDelta,
}))]
pub(super) fn withdrawing<P>(held: Option<&Receipt<P>>) -> Ruling<Receipt<P>, Published> {
    match held {
        None | Some(Receipt::Withdrawn | Receipt::GivenUp) => Ruling::Keep,
        Some(Receipt::Prepared(_)) => Ruling::Write(Receipt::Withdrawn),
        Some(Receipt::PublishedDelta(_)) => Ruling::Refuse(Published),
    }
}

/// The record of the register. A debt is a root that a relative publishes over files that can still hold what the erase covers
/// ([`owing`]). Each one moves the count, so neither a last word nor a proposal that was judged before it lands.
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(serde::Serialize, serde::Deserialize), serde(deny_unknown_fields))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify(external_derive(Serialize), external_derive(Deserialize)))]
pub(super) struct Standing<P, L> {
    pub(super) owed: u64,
    pub(super) receipt: Receipt<P>,
    /// Who owed a root after the receipt was given up. Whoever is told the last word is told this beside it.
    #[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), serde(default = "Option::default", skip_serializing_if = "Option::is_none"))]
    pub(super) late: Option<L>,
}

/// Why a receipt is not given up.
pub(super) enum Stays {
    Published,
    /// A root was owed to the erase since the caller read what is missing.
    OwedSince,
}

#[cfg(verus_keep_ghost)]
verus! {

/// The debts that a reading of the register shows.
pub(crate) open spec fn debts<P, L>(held: Option<&Standing<P, L>>) -> u64 {
    match held { Some(held) => held.owed, None => 0 }
}

}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == debts(held)))]
pub(super) fn owed<P, L>(held: Option<&Standing<P, L>>) -> u64 {
    match held { Some(held) => held.owed, None => 0 }
}

/// A ruling on a receipt that is not given up, as a ruling on the record: the count of the debts stays as it is.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures match ruling {
    Ruling::Keep => out is Keep,
    Ruling::Write(receipt) => out == Ruling::<Standing<P, L>, R>::Write(Standing { owed: debts(held), receipt, late: None }),
    Ruling::Refuse(refusal) => out == Ruling::<Standing<P, L>, R>::Refuse(refusal),
}))]
pub(super) fn beside_debts<P, L, R>(held: Option<&Standing<P, L>>, ruling: Ruling<Receipt<P>, R>) -> Ruling<Standing<P, L>, R> {
    match ruling {
        Ruling::Keep => Ruling::Keep,
        Ruling::Write(receipt) => Ruling::Write(Standing { owed: owed(held), receipt, late: None }),
        Ruling::Refuse(refusal) => Ruling::Refuse(refusal),
    }
}

/// Proposes `receipt` where none stands and no root was owed since `judged`, the count that was read before the evidence of the
/// receipt. A proposal over another count could hide a root that the evidence did not know, so nothing is written then.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures match out {
    Ruling::Keep => judged != debts(held) || (held matches Some(held) && !(held.receipt is Withdrawn)),
    Ruling::Write(next) => {
        &&& judged == debts(held) && next.owed == judged && next.late is None
        &&& held matches Some(held) ==> held.receipt is Withdrawn
        &&& next.receipt matches Receipt::Prepared(proposed) && cloned::<P>(*receipt, proposed)
    },
    Ruling::Refuse(_) => false,
}))]
pub(super) fn proposing<P: Clone, L>(held: Option<&Standing<P, L>>, receipt: &P, judged: u64) -> Ruling<Standing<P, L>, Published> {
    if owed(held) != judged { return Ruling::Keep; }
    let proposed = match held {
        Some(held) => preparing(Some(&held.receipt), receipt),
        None => preparing(None, receipt),
    };
    beside_debts(held, proposed)
}

/// A fresh debt cannot reuse a count that an earlier judge may still hold.
pub(super) struct DebtExhausted;

/// Counts one more root that is owed to the erase. A proposal goes, since it was made without that root. A published receipt
/// stays. A receipt that was given up stays so too, and `late` is told beside it: every debt since then, this one included.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures match out {
    Ruling::Keep => held matches Some(held) && held.receipt is PublishedDelta,
    Ruling::Write(next) => {
        &&& next.owed == debts(held) + 1
        &&& (held matches Some(held) && held.receipt is GivenUp) ==> next.receipt is GivenUp && next.late == Some(late)
        &&& !(held matches Some(held) && held.receipt is GivenUp) ==> next.receipt is Withdrawn && next.late is None
        &&& held matches Some(held) ==> !(held.receipt is PublishedDelta)
    },
    Ruling::Refuse(DebtExhausted) => debts(held) == u64::MAX
        && (held matches Some(held) && !(held.receipt is PublishedDelta)),
}))]
pub(super) fn owing<P, L>(held: Option<&Standing<P, L>>, late: L) -> Ruling<Standing<P, L>, DebtExhausted> {
    let (receipt, next_late) = match held {
        Some(Standing { receipt: Receipt::PublishedDelta(_), .. }) => return Ruling::Keep,
        Some(Standing { receipt: Receipt::GivenUp, .. }) => (Receipt::GivenUp, Some(late)),
        None | Some(Standing { receipt: Receipt::Prepared(_) | Receipt::Withdrawn, .. }) => (Receipt::Withdrawn, None),
    };
    let counted = owed(held);
    let Some(next) = counted.checked_add(1) else { return Ruling::Refuse(DebtExhausted) };
    Ruling::Write(Standing { owed: next, receipt, late: next_late })
}

/// Gives the receipt up for good, also a proposal of it. `judged` is the count of debts that the caller read before it read what
/// is missing. With another count here a root is owed that the caller may not know.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures match out {
    Ruling::Keep => held matches Some(held) && held.receipt is GivenUp,
    Ruling::Write(next) => {
        &&& next.receipt is GivenUp && next.late is None && next.owed == judged && judged == debts(held)
        &&& held matches Some(held) ==> (held.receipt is Prepared || held.receipt is Withdrawn)
    },
    Ruling::Refuse(Stays::Published) => held matches Some(held) && held.receipt is PublishedDelta,
    Ruling::Refuse(Stays::OwedSince) => judged != debts(held)
        && (held matches Some(held) ==> (held.receipt is Prepared || held.receipt is Withdrawn)),
}))]
pub(super) fn giving_up<P, L>(held: Option<&Standing<P, L>>, judged: u64) -> Ruling<Standing<P, L>, Stays> {
    match held {
        Some(Standing { receipt: Receipt::GivenUp, .. }) => Ruling::Keep,
        Some(Standing { receipt: Receipt::PublishedDelta(_), .. }) => Ruling::Refuse(Stays::Published),
        None | Some(Standing { receipt: Receipt::Prepared(_) | Receipt::Withdrawn, .. }) => {
            if owed(held) != judged { return Ruling::Refuse(Stays::OwedSince); }
            Ruling::Write(Standing { owed: judged, receipt: Receipt::GivenUp, late: None })
        }
    }
}

/// What a publisher does with the record that it read.
pub(super) enum Publication<'a, P, L> {
    /// It is published already, and this is what every reader is told.
    Stands(&'a P),
    /// No proposal stands: it was taken back, or the receipt was given up.
    Nothing,
    /// The record to store over the one that was read, and the proposal that it publishes.
    Write(Standing<P, L>, &'a P),
}

/// Publishes the proposal that stands. `checked` checks it whole and gives what is stored of it. The count of the debts goes
/// over as it was read, so a root that is owed since then stops the write.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires forall|receipt: &P| #[trigger] call_requires(checked, (receipt,)),
    ensures match out {
        Ok(Publication::Stands(receipt)) => held.receipt == Receipt::PublishedDelta(*receipt),
        Ok(Publication::Nothing) => held.receipt is Withdrawn || held.receipt is GivenUp,
        Ok(Publication::Write(next, proposed)) => {
            &&& held.receipt == Receipt::Prepared(*proposed)
            &&& next.owed == held.owed && next.late is None
            &&& next.receipt matches Receipt::PublishedDelta(kept) && call_ensures(checked, (proposed,), Ok::<P, E>(kept))
        },
        Err(refused) => held.receipt matches Receipt::Prepared(proposed) && call_ensures(checked, (&proposed,), Err::<P, E>(refused)),
    },
))]
pub(super) fn publishing<'a, P, L, E, Check: FnOnce(&P) -> Result<P, E>>(
    held: &'a Standing<P, L>, checked: Check,
) -> Result<Publication<'a, P, L>, E> {
    match &held.receipt {
        Receipt::PublishedDelta(receipt) => Ok(Publication::Stands(receipt)),
        Receipt::Withdrawn | Receipt::GivenUp => Ok(Publication::Nothing),
        Receipt::Prepared(proposed) => match checked(proposed) {
            Ok(kept) => Ok(Publication::Write(Standing { owed: held.owed, receipt: Receipt::PublishedDelta(kept), late: None }, proposed)),
            Err(refused) => Err(refused),
        },
    }
}

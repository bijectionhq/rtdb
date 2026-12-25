//! How the disposal of one member of a frozen census goes on. Verus area `census_disposal`.

#![allow(unexpected_cfgs)]

use rtdb_store::register::Ruling;
#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// How far the disposal of the member is.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(super) enum Stage {
    Pending,
    Disposing,
    /// Its writer is suspended. `same_epoch` says that the caller names the epoch that is frozen, and `ordered` that its Drop
    /// has an issuance time.
    Frozen { same_epoch: bool, ordered: bool },
    Disposed,
}

/// What a caller asks of the disposal.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(super) enum Act { Begin, Freeze, OrderDrop, Settle }

#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(super) enum Blocked {
    /// The head of the member contradicts itself, so nobody can read its holds.
    Damaged,
    /// The disposal belongs to another caller, or to none yet.
    OtherCaller,
    NotFrozen,
    /// The hold decision was made about another epoch than the one that is frozen.
    OtherEpoch,
}

/// Judges one act. `own` says that the disposal is bound to the label of this caller, and `sound` that the head of the member
/// does not contradict itself. A write is what the act names.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    stage is Disposed ==> !(out is Write),
    !(stage is Pending) && !own ==> out is Refuse,
    act is Begin ==> (out is Write <==> stage is Pending && sound),
    act is Freeze ==> (out is Write <==> own && (stage is Disposing || stage == (Stage::Frozen { same_epoch: false, ordered: true })
        || stage == (Stage::Frozen { same_epoch: false, ordered: false }))),
    act is OrderDrop ==> (out is Write <==> own && stage == (Stage::Frozen { same_epoch: true, ordered: false })),
    act is Settle ==> (out is Write <==> own && (stage is Disposing || stage is Frozen)),
    out is Keep ==> own && !(stage is Pending),
    act is OrderDrop && out is Keep ==> stage == (Stage::Frozen { same_epoch: true, ordered: true }),
    act is Settle && out is Keep ==> stage is Disposed,
    own && stage is Disposed && !(act is OrderDrop) ==> out is Keep,
))]
pub(super) fn disposing(stage: Stage, own: bool, sound: bool, act: Act) -> Ruling<(), Blocked> {
    match (act, stage) {
        (Act::Begin, Stage::Pending) => if sound { Ruling::Write(()) } else { Ruling::Refuse(Blocked::Damaged) },
        (Act::OrderDrop, Stage::Pending | Stage::Disposing) => Ruling::Refuse(Blocked::NotFrozen),
        (Act::OrderDrop, Stage::Disposed) | (_, Stage::Pending) => Ruling::Refuse(Blocked::OtherCaller),
        _ => if !own {
            Ruling::Refuse(Blocked::OtherCaller)
        } else {
            match (act, stage) {
                (Act::Freeze, Stage::Disposing | Stage::Frozen { same_epoch: false, .. }) => Ruling::Write(()),
                (Act::OrderDrop, Stage::Frozen { same_epoch: false, .. }) => Ruling::Refuse(Blocked::OtherEpoch),
                (Act::OrderDrop, Stage::Frozen { ordered: false, .. }) => Ruling::Write(()),
                (Act::Settle, Stage::Disposing | Stage::Frozen { .. }) => Ruling::Write(()),
                _ => Ruling::Keep,
            }
        },
    }
}

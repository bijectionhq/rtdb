use crate::kind::{BusyKind, ConflictKind, Kind, UnavailableKind};
use crate::outcome::{classify, Fate, Recourse};
use vstd::prelude::*;

verus! {

/// What a caller is told of the attempt that a refusal of this kind ended. A refusal and a transient failure are told
/// only where nothing was applied, and an attempt that only its receipt settles is never sent again.
fn the_fate_of_a_kind(kind: &Kind) -> (out: Fate)
    ensures
        out is Refused || out is Transient ==> !kind.may_have_applied(),
        kind.may_have_applied() ==> out is Unknown,
        kind.only_a_receipt_settles() ==> out == (Fate::Unknown { recourse: Recourse::Resolve }),
        *kind is Busy ==> out is Transient,
        *kind is Incorrect || *kind is Unsupported || *kind is NotFound || *kind is Forbidden ==> out is Refused,
        *kind matches Kind::Fault(fault) ==> (fault is UnrecordableDecision ==> out is Refused),
        *kind matches Kind::Fault(fault) ==> (!(fault is UnrecordableDecision) ==> out == (Fate::Unknown { recourse: Recourse::Resolve })),
{
    let family = kind.category();
    let retry = kind.retry();
    let effect = kind.effect();
    assert(*kind == Kind::Conflict(ConflictKind::Conflict) ==> family is Conflict && retry is Never && effect is NotApplied);
    assert(*kind == Kind::Busy(BusyKind::Busy) ==> family is Busy && retry is Later && effect is NotApplied);
    assert(*kind == Kind::Unavailable(UnavailableKind::Unavailable) ==> family is Unavailable && retry is Later && effect is MayHaveApplied);
    assert(*kind is Incorrect || *kind is Unsupported || *kind is NotFound || *kind is Forbidden ==> retry is Never && effect is NotApplied);
    classify(kind.effect(), kind.retry(), false, false)
}

}

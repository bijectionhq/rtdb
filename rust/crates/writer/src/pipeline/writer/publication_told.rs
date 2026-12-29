//! Which failures of a publication leave its outcome open.
//!
//! A caller that hears "nothing was applied" may publish the same rows under another key, so a wrong word doubles or loses a
//! publication. The kind of a failure says what its own attempt did. What it says of an earlier send under the key depends on
//! the step that failed, and the two tables here add that. Neither ever takes a doubt away.
//! `verification/verus/publication_told` mounts this file.

#![allow(unexpected_cfgs)]

use rtdb_value::error::public;
use rtdb_effects::plan::Outcome;
use rtdb_value::{ending::WriteState, error::{ConflictKind, Kind, OutcomeEffect, PublicationMoveCause}};
#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg(verus_keep_ghost)]
verus! {

broadcast use public::Detail::of_wire_injective;

/// The lookup read a release that stands for this publication: its stock was let go undecided, by a lapse too, or the key is another
/// manifest's. An unreadable release is told as open by its own kind.
pub open spec fn reads_a_release(kind: Kind, detail: Option<public::Detail>) -> bool {
    kind matches Kind::Conflict(conflict) && ((conflict is Conflict && detail == Some(public::Detail::of_wire(27))) || conflict is PublicationAbandoned
        || conflict is StagedErased || conflict is StagedRestored || conflict is RetryUnverifiable
        || (conflict matches ConflictKind::PublicationMoved { cause } && cause is Lease))
}

/// The writer or its database moved on under the order.
pub open spec fn moved_on(kind: Kind, detail: Option<public::Detail>) -> bool {
    ||| kind is Route
    ||| kind matches Kind::Conflict(conflict) && (conflict is Fenced || (conflict is Conflict && (detail == Some(public::Detail::of_wire(61)) || detail == Some(public::Detail::of_wire(28)))) || conflict is CutUndone)
}

}

/// What a failed release lookup says of earlier sends. Only a release that stands excludes them. One past its retention does
/// not: a receipt of the same key may be gone by then.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out is NotSent || out is MaybeHeld,
    out is NotSent <==> reads_a_release(*kind, detail),
))]
pub fn after_release_lookup(kind: &Kind, detail: Option<public::Detail>) -> WriteState {
    match kind {
        Kind::Conflict(ConflictKind::Conflict) if matches!(detail, Some(public::KEY_CONFLICT)) => WriteState::NotSent,
        Kind::Conflict(
            ConflictKind::PublicationAbandoned { .. }
            | ConflictKind::StagedErased { .. }
            | ConflictKind::StagedRestored { .. }
            | ConflictKind::PublicationMoved { cause: PublicationMoveCause::Lease }
            | ConflictKind::RetryUnverifiable { .. },
        ) => WriteState::NotSent,
        _ => WriteState::MaybeHeld,
    }
}

/// What a refused decision says of earlier sends. `rechecked` says that the refusal names the grant or the reserved turn, which
/// the order checks again after the staged parts were opened. Such a refusal judged the order and not the publication.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out is NotSent || out is MaybeHeld,
    out is MaybeHeld <==> rechecked || moved_on(*kind, detail),
))]
pub fn after_order(kind: &Kind, detail: Option<public::Detail>, rechecked: bool) -> WriteState {
    if rechecked { return WriteState::MaybeHeld; }
    match kind {
        Kind::Conflict(ConflictKind::Conflict) if matches!(detail, Some(public::WRITER_EPOCH_STALE | public::SUSPENDED)) => WriteState::MaybeHeld,
        Kind::Route(_) | Kind::Conflict(ConflictKind::Fenced | ConflictKind::CutUndone) => WriteState::MaybeHeld,
        _ => WriteState::NotSent,
    }
}

/// What the run hears of an act that failed with `why`, whose effect is `effect`.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    effect is NotApplied ==> out == Outcome::<T, E, E>::NotDone(why),
    effect is MayHaveApplied ==> out == Outcome::<T, E, E>::Unknown(why),
))]
pub fn failed<T, E>(effect: OutcomeEffect, why: E) -> Outcome<T, E, E> {
    match effect {
        OutcomeEffect::NotApplied => Outcome::NotDone(why),
        OutcomeEffect::MayHaveApplied => Outcome::Unknown(why),
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use rtdb_value::error::{InterruptedKind, NotFoundKind, UnavailableKind};

    #[test]
    fn only_a_release_that_stands_excludes_an_earlier_send() {
        assert_eq!(after_release_lookup(&public::KEY_CONFLICT.code().kind, Some(public::KEY_CONFLICT)), WriteState::NotSent);
        let moved = |cause| Kind::Conflict(ConflictKind::PublicationMoved { cause });
        assert_eq!(after_release_lookup(&moved(PublicationMoveCause::Lease), None), WriteState::NotSent);
        assert_eq!(after_release_lookup(&moved(PublicationMoveCause::Root), None), WriteState::MaybeHeld);
        for open in [Kind::NotFound(NotFoundKind::KeyExpired), Kind::Unavailable(UnavailableKind::Unavailable), Kind::Conflict(ConflictKind::Fenced)] {
            assert_eq!(after_release_lookup(&open, None), WriteState::MaybeHeld, "{open:?}");
        }
    }

    #[test]
    fn a_failure_that_may_have_applied_is_never_told_as_not_done() {
        for open in [Kind::Interrupted(InterruptedKind::CompletionUnknown), public::LOG_UNAVAILABLE.code().kind] {
            assert!(matches!(failed::<(), _>(open.effect(), "why"), Outcome::Unknown("why")), "{open:?}");
        }
        assert!(matches!(failed::<(), _>(public::KEY_CONFLICT.code().kind.effect(), "why"), Outcome::NotDone("why")));
    }
}

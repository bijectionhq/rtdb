//! Which failures of a publication leave its outcome open.
//!
//! A caller that hears "nothing was applied" may publish the same rows under another key, so a wrong word doubles or loses a
//! publication. The kind of a failure says what its own attempt did. What it says of an earlier send under the key depends on
//! the step that failed, and the two tables here add that. Neither ever takes a doubt away.
//! `verification/verus/publication_told` mounts this file.

#![allow(unexpected_cfgs)]

use rtdb_effects::plan::Outcome;
use rtdb_value::{ending::WriteState, error::{ConflictKind, Kind, OutcomeEffect, PublicationMoveCause}};
#[cfg(all(verus_keep_ghost, not(feature = "verus")))]
use vstd::prelude::*;

#[cfg(all(verus_keep_ghost, not(feature = "verus")))]
verus! {

/// The lookup read a release that stands for this publication: its stock was let go undecided, by a lapse too, or the key is another
/// manifest's. An unreadable release is told as open by its own kind.
pub open spec fn reads_a_release(kind: Kind) -> bool {
    kind matches Kind::Conflict(conflict) && (conflict is KeyConflict || conflict is PublicationAbandoned
        || conflict is StagedErased || conflict is StagedRestored || conflict is RetryUnverifiable
        || (conflict matches ConflictKind::PublicationMoved { cause } && cause is Lease))
}

/// The writer or its database moved on under the order.
pub open spec fn moved_on(kind: Kind) -> bool {
    ||| kind is Route
    ||| kind matches Kind::Conflict(conflict) && (conflict is Fenced || conflict is WriterEpochStale
            || conflict is Suspended || conflict is CutUndone)
}

}

/// What a failed release lookup says of earlier sends. Only a release that stands excludes them. One past its retention does
/// not: a receipt of the same key may be gone by then.
#[cfg_attr(all(verus_keep_ghost, not(feature = "verus")), verus_spec(out => ensures
    out is NotSent || out is MaybeHeld,
    out is NotSent <==> reads_a_release(*kind),
))]
pub fn after_release_lookup(kind: &Kind) -> WriteState {
    match kind {
        Kind::Conflict(
            ConflictKind::KeyConflict
            | ConflictKind::PublicationAbandoned { .. }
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
#[cfg_attr(all(verus_keep_ghost, not(feature = "verus")), verus_spec(out => ensures
    out is NotSent || out is MaybeHeld,
    out is MaybeHeld <==> rechecked || moved_on(*kind),
))]
pub fn after_order(kind: &Kind, rechecked: bool) -> WriteState {
    if rechecked { return WriteState::MaybeHeld; }
    match kind {
        Kind::Route(_)
        | Kind::Conflict(
            ConflictKind::Fenced | ConflictKind::WriterEpochStale | ConflictKind::Suspended | ConflictKind::CutUndone,
        ) => WriteState::MaybeHeld,
        _ => WriteState::NotSent,
    }
}

/// What the run hears of an act that failed with `why`, whose effect is `effect`.
#[cfg_attr(all(verus_keep_ghost, not(feature = "verus")), verus_spec(out => ensures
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
        assert_eq!(after_release_lookup(&Kind::Conflict(ConflictKind::KeyConflict)), WriteState::NotSent);
        let moved = |cause| Kind::Conflict(ConflictKind::PublicationMoved { cause });
        assert_eq!(after_release_lookup(&moved(PublicationMoveCause::Lease)), WriteState::NotSent);
        assert_eq!(after_release_lookup(&moved(PublicationMoveCause::Root)), WriteState::MaybeHeld);
        for open in [Kind::NotFound(NotFoundKind::KeyExpired), Kind::Unavailable(UnavailableKind::Unavailable), Kind::Conflict(ConflictKind::Fenced)] {
            assert_eq!(after_release_lookup(&open), WriteState::MaybeHeld, "{open:?}");
        }
    }

    #[test]
    fn a_failure_that_may_have_applied_is_never_told_as_not_done() {
        for open in [Kind::Interrupted(InterruptedKind::CompletionUnknown), Kind::Unavailable(UnavailableKind::LogUnavailable)] {
            assert!(matches!(failed::<(), _>(open.effect(), "why"), Outcome::Unknown("why")), "{open:?}");
        }
        assert!(matches!(failed::<(), _>(Kind::Conflict(ConflictKind::KeyConflict).effect(), "why"), Outcome::NotDone("why")));
    }
}

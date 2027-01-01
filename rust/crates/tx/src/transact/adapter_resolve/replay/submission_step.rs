//! Which parts of a borrowed submission are available to replay.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

use super::Answered;

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> !(answered is Refused),
))]
pub(super) fn kept(answered: Answered) -> bool {
    matches!(answered, Answered::Applied | Answered::Full)
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> !(answered is Refused) && !whole,
))]
pub(super) fn recorded_premises(answered: Answered, whole: bool) -> bool {
    !whole && kept(answered)
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == if has_counter { actor } else { None },
))]
pub(super) fn counter_actor<T>(has_counter: bool, actor: Option<T>) -> Option<T> {
    if has_counter { actor } else { None }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == if answered is Refused || guarded { None } else { Some(submit) },
))]
pub(super) fn sole<T>(answered: Answered, guarded: bool, submit: &T) -> Option<&T> {
    if kept(answered) && !guarded { Some(submit) } else { None }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == if !sweep || publishes { None } else { whole },
))]
pub(super) fn maintenance<T>(whole: Option<T>, sweep: bool, publishes: bool) -> Option<T> {
    if sweep && !publishes { whole } else { None }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == if answered is Applied { Some(ops) } else { None },
))]
pub(super) fn applied_ops<T>(answered: Answered, ops: &[T]) -> Option<&[T]> {
    match answered {
        Answered::Applied => Some(ops),
        Answered::Full | Answered::Refused => None,
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures !out <==> !seated || !same_slot || !same_digest,
))]
pub(super) fn author_matches(seated: bool, same_slot: bool, same_digest: bool) -> bool {
    seated && same_slot && same_digest
}

#[cfg(all(test, not(verus_keep_ghost)))]
#[test]
fn full_keeps_the_arm_without_applying_it() {
    let ops = &[1u8, 2];
    assert!(kept(Answered::Full));
    assert!(recorded_premises(Answered::Full, false));
    assert!(!recorded_premises(Answered::Refused, false));
    assert_eq!(applied_ops(Answered::Full, ops), None);
    assert_eq!(applied_ops(Answered::Applied, ops), Some(ops.as_slice()));
    assert_eq!(sole(Answered::Full, false, ops), Some(ops));
    assert_eq!(sole(Answered::Applied, true, ops), None);
    assert_eq!(maintenance(Some(ops), true, true), None);
    assert_eq!(maintenance(Some(ops), true, false), Some(ops));
    assert_eq!(counter_actor(false, Some(1)), None);
    assert!(!author_matches(true, true, false));
}

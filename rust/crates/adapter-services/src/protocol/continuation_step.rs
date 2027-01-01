//! Classify page events without carrying any request, row or evidence into the decision.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[derive(Clone, Copy)]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub enum Event {
    Busy(bool),
    Erase,
    Retire,
    Restore,
    Stale,
    Unrelated,
}

#[cfg(verus_keep_ghost)]
verus! {
pub open spec fn erased(event: Event) -> bool {
    event == Event::Erase || event == Event::Busy(true)
}

pub open spec fn cause<T>(event: Event, erase: T, retire: T, restore: T, stale: T) -> Option<T> {
    match event {
        Event::Erase | Event::Busy(true) => Some(erase),
        Event::Retire => Some(retire),
        Event::Restore => Some(restore),
        Event::Stale => Some(stale),
        Event::Busy(false) | Event::Unrelated => None,
    }
}
}

#[allow(clippy::indexing_slicing, reason = "The loop stays inside both equal lengths.")]
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (left@ == right@),
))]
pub(crate) fn same_code(left: &[u8], right: &[u8]) -> bool {
    if left.len() != right.len() { return false; }
    let mut i = 0usize;
    #[cfg_attr(verus_keep_ghost, verus_spec(
        invariant
            i <= left@.len(),
            left@.len() == right@.len(),
            forall|j: int| 0 <= j < i ==> #[trigger] left@[j] == right@[j],
        decreases left@.len() - i,
    ))]
    while i < left.len() {
        if left[i] != right[i] {
            #[cfg(verus_keep_ghost)]
            proof! { assert(left@[i as int] != right@[i as int]); }
            return false;
        }
        i += 1;
    }
    #[cfg(verus_keep_ghost)]
    proof! { assert(left@ =~= right@); }
    true
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == Event::Busy(code@ == erase_code@),
))]
pub(crate) fn busy_event(code: &[u8], erase_code: &[u8]) -> Event {
    Event::Busy(same_code(code, erase_code))
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> erased(event),
))]
pub(crate) fn is_erase(event: Event) -> bool {
    matches!(event, Event::Erase | Event::Busy(true))
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (event == Event::Retire),
))]
pub(crate) fn is_retired(event: Event) -> bool {
    matches!(event, Event::Retire)
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (event == Event::Restore),
))]
pub(crate) fn is_restored(event: Event) -> bool {
    matches!(event, Event::Restore)
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (event == Event::Stale),
))]
pub(crate) fn is_stale(event: Event) -> bool {
    matches!(event, Event::Stale)
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == cause(event, erase, retire, restore, stale),
))]
pub(crate) fn loss<T>(event: Event, erase: T, retire: T, restore: T, stale: T) -> Option<T> {
    if is_erase(event) { Some(erase) }
    else if is_retired(event) { Some(retire) }
    else if is_restored(event) { Some(restore) }
    else if is_stale(event) { Some(stale) }
    else { None }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out@ == "This page cannot be continued. Begin the read again."@,
))]
pub(crate) fn restart_message() -> &'static str {
    "This page cannot be continued. Begin the read again."
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out is Erase <==> erased, out is Retire <==> !erased && retired, out is Restore <==> !erased && !retired && restored, out is Stale <==> !erased && !retired && !restored,
))]
pub(crate) fn history_event(erased: bool, retired: bool, restored: bool) -> Event {
    if erased { Event::Erase } else if retired { Event::Retire } else if restored { Event::Restore } else { Event::Stale }
}

#[cfg(all(test, not(verus_keep_ghost)))]
#[test]
fn history_loss_preserves_the_first_applicable_cause() {
    assert!(matches!(history_event(true, true, true), Event::Erase));
    assert!(matches!(history_event(false, true, false), Event::Retire));
    assert!(matches!(history_event(false, false, true), Event::Restore));
    assert!(matches!(history_event(false, false, false), Event::Stale));
}

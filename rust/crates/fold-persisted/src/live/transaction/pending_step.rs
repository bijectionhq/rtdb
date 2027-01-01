//! Pending write paths, checked assembly size and field selection.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg(verus_keep_ghost)]
verus! {
pub open spec fn can_join(batches: usize, only_batches: bool) -> bool {
    batches >= 2 && only_batches
}

pub open spec fn can_reuse(batches: usize, only_batches: bool) -> bool {
    batches == 1 && only_batches
}
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (events != old_events || batches != old_batches),
))]
pub(crate) fn changed(events: usize, batches: usize, old_events: usize, old_batches: usize) -> bool {
    events != old_events || batches != old_batches
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == can_join(count, only_batches),
))]
pub(crate) fn join_candidate(count: usize, only_batches: bool) -> bool {
    only_batches && count >= 2
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (can_concat && same_schema),
))]
pub(crate) fn compatible(can_concat: bool, same_schema: bool) -> bool {
    can_concat && same_schema
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == can_reuse(count, only_batches),
))]
pub(crate) fn reuse_candidate(count: usize, only_batches: bool) -> bool {
    only_batches && count == 1
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> count == 0,
))]
pub(crate) fn events_only(count: usize) -> bool {
    count == 0
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> count + more <= usize::MAX,
))]
pub(crate) fn fits_total(count: usize, more: usize) -> bool {
    more <= usize::MAX - count
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out is Some <==> count + more <= usize::MAX,
        out matches Some(rows) ==> rows == count + more,
))]
pub(crate) fn total(count: usize, more: usize) -> Option<usize> {
    if fits_total(count, more) { Some(count + more) } else { None }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (documents > 0 || declared > 0),
))]
pub(crate) fn include_fields(documents: usize, declared: usize) -> bool {
    documents != 0 || declared != 0
}

#[cfg_attr(verus_keep_ghost, vstd::prelude::verus_verify)]
pub(crate) enum PendingEvents<T> {
    Empty,
    One(T),
    Many(Vec<T>),
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        events is Empty ==> out == PendingEvents::One(event),
        events matches PendingEvents::One(first) ==> (out matches PendingEvents::Many(v) && v@ == seq![first, event]),
        events matches PendingEvents::Many(old_events) ==> (out matches PendingEvents::Many(v) && v@ == old_events@.push(event)),
))]
pub(super) fn append_event<T>(events: PendingEvents<T>, event: T) -> PendingEvents<T> {
    match events {
        PendingEvents::Empty => PendingEvents::One(event),
        PendingEvents::One(first) => {
            let mut pair = Vec::with_capacity(2);
            pair.push(first);
            pair.push(event);
            PendingEvents::Many(pair)
        }
        PendingEvents::Many(mut many) => {
            many.push(event);
            PendingEvents::Many(many)
        }
    }
}

#[cfg(all(test, not(verus_keep_ghost)))]
mod tests {
    use super::*;

    #[test]
    fn promotion_preserves_the_first_event_and_append_order() {
        let one = append_event(PendingEvents::Empty, 3);
        assert!(matches!(one, PendingEvents::One(3)));
        let pair = append_event(one, 1);
        let three = append_event(pair, 2);
        assert!(matches!(three, PendingEvents::Many(events) if events == [3, 1, 2]));
    }
}

#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;
#[cfg(verus_keep_ghost)]
use vstd::std_specs::iter::IteratorSpec;

pub(super) struct Candidate<T> {
    pub generation: u64,
    pub basis_applies: bool,
    pub lower: i64,
    pub upper: i64,
    pub image: Option<T>,
}

pub(super) enum Winner<T> {
    NoMatch,
    Masked,
    Visible(T),
}

#[cfg(verus_keep_ghost)]
#[cfg_attr(verus_keep_ghost, verus_spec(candidate => ensures
    candidate.generation == generation && candidate.basis_applies == basis_applies
        && candidate.lower == lower && candidate.upper == upper
        && candidate.image == Some(event),
))]
pub(super) fn event_candidate<T>(
    generation: u64, basis_applies: bool, lower: i64, upper: i64, event: T,
) -> Candidate<T> {
    Candidate { generation, basis_applies, lower, upper, image: Some(event) }
}

#[cfg(verus_keep_ghost)]
verus! {
    pub(super) open spec fn applies<T>(candidate: Candidate<T>, generation: u64, at: i64) -> bool {
        candidate.generation == generation && candidate.basis_applies
            && candidate.lower <= at && at < candidate.upper
    }

    pub(super) open spec fn exact_winner<T>(
        events: Seq<Candidate<T>>, generation: u64, at: i64, result: Winner<T>,
    ) -> bool {
        match result {
            Winner::NoMatch => forall|i: int| 0 <= i < events.len() ==> !applies(#[trigger] events[i], generation, at),
            _ => exists|i: int| 0 <= i < events.len()
                && applies(#[trigger] events[i], generation, at)
                && (forall|j: int| 0 <= j < i ==> !applies(#[trigger] events[j], generation, at))
                && match events[i].image {
                    None => result == Winner::Masked,
                    Some(image) => result == Winner::Visible(image),
                },
        }
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires events.obeys_prophetic_iter_laws(), events.decrease() is Some,
    ensures exact_winner(events.remaining(), generation, at, out),
))]
pub(super) fn first_at<T>(events: impl Iterator<Item = Candidate<T>>, generation: u64, at: i64) -> Winner<T> {
    #[cfg(verus_keep_ghost)]
    proof_decl! { let ghost all = events.remaining(); }
    let mut remaining = events;
    #[cfg_attr(verus_keep_ghost, verus_spec(invariant
        all == events.remaining(),
        remaining.obeys_prophetic_iter_laws(), remaining.decrease() is Some,
        remaining.remaining().len() <= all.len(),
        remaining.remaining() == all.skip(all.len() - remaining.remaining().len()),
        forall|i: int| 0 <= i < all.len() - remaining.remaining().len()
            ==> !applies(#[trigger] all[i], generation, at),
        decreases remaining.decrease()->0,
    ))]
    loop {
        #[cfg(verus_keep_ghost)]
        proof_decl! { let ghost seen = all.len() - remaining.remaining().len(); }
        let Some(event) = remaining.next() else { return Winner::NoMatch; };
        #[cfg(verus_keep_ghost)]
        proof! { assert(event == all[seen]); };
        if event.generation == generation && event.basis_applies && event.lower <= at && at < event.upper {
            return match event.image {
                Some(image) => Winner::Visible(image),
                None => Winner::Masked,
            };
        }
        #[cfg(verus_keep_ghost)]
        proof! { assert(remaining.remaining() =~= all.skip(seen + 1)); };
    }
}

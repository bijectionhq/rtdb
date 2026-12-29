//! What the answers of a commit's bounds decide together, and how one bound's net change meets its credit.
#![allow(unexpected_cfgs)]

use rtdb_bounds::bound::exposure::Unread;
#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg(verus_keep_ghost)]
verus! {
    pub(crate) type Asked<T, K, R> = Seq<Result<Option<T>, Unread<K, R>>>;

    /// What the answers hold, in the order asked.
    #[verifier::opaque]
    pub(crate) open spec fn answers<T, K, R>(asked: Asked<T, K, R>) -> Seq<T>
        decreases asked.len()
    {
        if asked.len() == 0 { Seq::empty() } else {
            match asked.last() {
                Ok(Some(answer)) => answers(asked.drop_last()).push(answer),
                _ => answers(asked.drop_last()),
            }
        }
    }

    #[verifier::opaque]
    pub(crate) open spec fn unread<T, K, R>(asked: Asked<T, K, R>) -> Seq<K>
        decreases asked.len()
    {
        if asked.len() == 0 { Seq::empty() } else {
            unread(asked.drop_last()) + (match asked.last() { Err(Unread::Keys(keys)) => keys@, _ => Seq::empty() })
        }
    }

    pub(crate) open spec fn read<T, K, R>(asked: Asked<T, K, R>) -> bool {
        forall|i: int| 0 <= i < asked.len() ==> (#[trigger] asked[i]) is Ok
    }

    pub(crate) open spec fn refused<T, K, R>(asked: Asked<T, K, R>) -> bool {
        exists|i: int| 0 <= i < asked.len() && (#[trigger] asked[i]) matches Err(Unread::Refused(_))
    }

    /// Every answer is kept, and nothing else is.
    pub(crate) proof fn answers_are_the_asked<T, K, R>(asked: Asked<T, K, R>)
        ensures
            forall|i: int| 0 <= i < asked.len() ==>
                ((#[trigger] asked[i]) matches Ok(Some(answer)) ==> answers(asked).contains(answer)),
            forall|j: int| 0 <= j < answers(asked).len() ==>
                exists|i: int| 0 <= i < asked.len() && #[trigger] asked[i] == Ok::<Option<T>, Unread<K, R>>(Some(#[trigger] answers(asked)[j])),
        decreases asked.len(),
    {
        reveal(answers);
        if asked.len() > 0 {
            let before = asked.drop_last();
            let last = asked.len() - 1;
            answers_are_the_asked(before);
            assert forall|i: int| 0 <= i < asked.len() implies
                ((#[trigger] asked[i]) matches Ok(Some(answer)) ==> answers(asked).contains(answer))
            by {
                if let Ok(Some(answer)) = asked[i] {
                    if i < last {
                        assert(before[i] == asked[i]);
                        let j = choose|j: int| 0 <= j < answers(before).len() && answers(before)[j] == answer;
                        assert(answers(asked)[j] == answer);
                    } else {
                        assert(answers(asked).last() == answer);
                    }
                }
            }
            assert forall|j: int| 0 <= j < answers(asked).len() implies
                exists|i: int| 0 <= i < asked.len() && #[trigger] asked[i] == Ok::<Option<T>, Unread<K, R>>(Some(#[trigger] answers(asked)[j]))
            by {
                if j < answers(before).len() {
                    let i = choose|i: int| 0 <= i < before.len()
                        && #[trigger] before[i] == Ok::<Option<T>, Unread<K, R>>(Some(answers(before)[j]));
                    assert(asked[i] == before[i]);
                } else {
                    assert(asked[last] == Ok::<Option<T>, Unread<K, R>>(Some(answers(asked)[j])));
                }
            }
        }
    }

    pub(crate) type Precedes<T> = spec_fn(T, T) -> bool;

    pub(crate) open spec fn strict<T>(before: Precedes<T>) -> bool {
        &&& forall|a: T| !#[trigger] before(a, a)
        &&& forall|a: T, b: T, c: T| #[trigger] before(a, b) && #[trigger] before(b, c) ==> before(a, c)
    }

    /// No row comes before the one at `at`.
    pub(crate) open spec fn leads<T>(before: spec_fn(T, T) -> bool, found: Seq<T>, at: int) -> bool {
        &&& 0 <= at < found.len()
        &&& forall|j: int| 0 <= j < found.len() ==> !before(#[trigger] found[j], found[at])
    }

    pub(crate) open spec fn tells_precedes<T, P: Fn(&T, &T) -> bool>(precedes: P, before: Precedes<T>) -> bool {
        &&& forall|a: &T, b: &T| #[trigger] precedes.requires((a, b))
        &&& forall|a: &T, b: &T, yes: bool| #[trigger] precedes.ensures((a, b), yes) ==> yes == before(*a, *b)
    }

    /// What an owner's rows add up to: gross spent less the credit beyond a full refund.
    pub(crate) open spec fn stock(spent: int, credit: int) -> int { spent - credit }
}

/// Every answer, or every key still to read. A refusal wins over a key, and no answer is given while one bound is open.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out matches Ok(found) ==> read(asked@) && found@ == answers(asked@),
        out matches Err(Unread::Keys(keys)) ==> !read(asked@) && !refused(asked@) && keys@ == unread(asked@),
        out matches Err(Unread::Refused(_)) ==> refused(asked@),
))]
pub(crate) fn gathered<T, K, R>(asked: Vec<Result<Option<T>, Unread<K, R>>>) -> Result<Vec<T>, Unread<K, R>> {
    #[cfg(verus_keep_ghost)]
    proof_decl! { let ghost all = asked@; }
    let mut found = Vec::new();
    let mut open: Vec<K> = Vec::new();
    let mut whole = true;
    #[cfg(verus_keep_ghost)]
    proof! {
        reveal(answers);
        reveal(unread);
        assert(found@ =~= answers(all.take(0)));
        assert(open@ =~= unread(all.take(0)));
    }
    #[cfg_attr(verus_keep_ghost, verus_spec(iter =>
        invariant
            iter.seq() == all, all == asked@,
            found@ == answers(all.take(iter.index@)),
            open@ == unread(all.take(iter.index@)),
            whole == read(all.take(iter.index@)),
            !refused(all.take(iter.index@)),
    ))]
    for item in asked {
        #[cfg(verus_keep_ghost)]
        proof! {
            reveal(answers);
            reveal(unread);
            let i = iter.index@;
            let (now, next) = (all.take(i), all.take(i + 1));
            assert(next.drop_last() == now);
            assert(next.last() == all[i] && item == all[i]);
            assert forall|j: int| 0 <= j < i implies #[trigger] next[j] == now[j] by {}
            if read(now) && item is Ok {
                assert forall|j: int| 0 <= j < next.len() implies (#[trigger] next[j]) is Ok by {
                    if j < i { assert(now[j] is Ok); }
                }
            }
            if !read(now) {
                let j = choose|j: int| 0 <= j < now.len() && (#[trigger] now[j]) is Err;
                assert(next[j] is Err);
            }
            if item is Err { assert(next[i] is Err); }
            if refused(next) {
                let j = choose|j: int| 0 <= j < next.len() && (#[trigger] next[j]) matches Err(Unread::Refused(_));
                if j < i { assert(now[j] matches Err(Unread::Refused(_))); }
            }
        }
        match item {
            Ok(Some(answer)) => found.push(answer),
            Ok(None) => {}
            Err(Unread::Keys(mut keys)) => {
                open.append(&mut keys);
                whole = false;
            }
            Err(Unread::Refused(cause)) => {
                #[cfg(verus_keep_ghost)]
                proof! { assert(all[iter.index@] matches Err(Unread::Refused(_))); }
                return Err(Unread::Refused(cause));
            }
        }
    }
    #[cfg(verus_keep_ghost)]
    proof! { assert(all.take(all.len() as int) == all); }
    if whole { Ok(found) } else { Err(Unread::Keys(open)) }
}

/// The place of the row that no other precedes.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires forall|a: &T, b: &T| #[trigger] precedes.requires((a, b)),
    ensures
        out is None ==> found@.len() == 0,
        out matches Some(at) ==> at < found@.len()
            && forall|before: Precedes<T>| #[trigger] tells_precedes(precedes, before) && strict(before)
                ==> leads(before, found@, at as int),
))]
pub(crate) fn earliest<T, P: Fn(&T, &T) -> bool>(found: &[T], precedes: P) -> Option<usize> {
    if found.is_empty() { return None; }
    let mut at = 0;
    let mut next = 1;
    #[cfg_attr(verus_keep_ghost, verus_spec(
        invariant
            forall|a: &T, b: &T| #[trigger] precedes.requires((a, b)),
            at < next <= found@.len(),
            forall|before: Precedes<T>| #[trigger] tells_precedes(precedes, before) && strict(before) ==>
                forall|j: int| 0 <= j < next ==> !before(#[trigger] found@[j], found@[at as int]),
        decreases found@.len() - next,
    ))]
    while next < found.len() {
        if precedes(&found[next], &found[at]) {
            #[cfg(verus_keep_ghost)]
            proof! {
                assert forall|before: Precedes<T>| #[trigger] tells_precedes(precedes, before) && strict(before) implies
                    forall|j: int| 0 <= j <= next ==> !before(#[trigger] found@[j], found@[next as int]) by {
                    assert forall|j: int| 0 <= j <= next implies !before(#[trigger] found@[j], found@[next as int]) by {
                        if j < next && before(found@[j], found@[next as int]) {
                            assert(before(found@[next as int], found@[at as int]));
                            assert(before(found@[j], found@[at as int]));
                        }
                    }
                }
            }
            at = next;
        }
        next += 1;
    }
    Some(at)
}

/// An owner's credit after a change, and what the change still asks of the owner's block.
pub(crate) struct Netted {
    pub(crate) credit: u64,
    pub(crate) delta: i64,
}

/// A credit absorbs a debit before the block spends, and a refund past everything spent becomes credit.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out matches Some(netted) ==> {
            &&& stock(spent + netted.delta, netted.credit as int) == stock(spent as int, credit as int) + delta
            &&& spent + netted.delta >= 0
            &&& netted.credit == 0 || spent + netted.delta == 0
        },
        out is None ==> spent > i64::MAX || !(i64::MIN <= stock(spent as int, credit as int) + delta <= i64::MAX),
))]
pub(crate) fn netted(spent: u64, credit: u64, delta: i128) -> Option<Netted> {
    let net = (i128::from(spent) - i128::from(credit)).checked_add(delta)?;
    if spent > i64::MAX as u64 || net < i64::MIN as i128 || net > i64::MAX as i128 { return None; }
    if net < 0 {
        Some(Netted { credit: (0 - net) as u64, delta: 0 - spent as i64 })
    } else {
        Some(Netted { credit: 0, delta: (net - spent as i128) as i64 })
    }
}

#[cfg(all(test, not(verus_keep_ghost)))]
mod tests {
    use super::*;

    type Item = Result<Option<u64>, Unread<u64, &'static str>>;

    #[test]
    fn one_open_bound_withholds_every_answer_and_a_refusal_wins() {
        let asked: Vec<Item> = vec![Ok(Some(4)), Ok(None), Ok(Some(2))];
        assert!(matches!(gathered(asked), Ok(found) if found == [4, 2]));
        let asked: Vec<Item> = vec![Ok(Some(4)), Err(Unread::Keys(vec![7])), Err(Unread::Keys(vec![8, 9]))];
        assert!(matches!(gathered(asked), Err(Unread::Keys(keys)) if keys == [7, 8, 9]));
        let asked: Vec<Item> = vec![Err(Unread::Keys(Vec::new())), Ok(Some(4))];
        assert!(matches!(gathered(asked), Err(Unread::Keys(_))));
        let asked: Vec<Item> = vec![Err(Unread::Keys(vec![7])), Err(Unread::Refused("contradicts"))];
        assert!(matches!(gathered(asked), Err(Unread::Refused("contradicts"))));
    }

    #[test]
    fn the_earliest_leads_every_other() {
        let precedes = |a: &(u64, u64), b: &(u64, u64)| a < b;
        assert_eq!(earliest(&[], precedes), None);
        assert_eq!(earliest(&[(3, 1), (2, 9), (2, 4), (5, 0)], precedes), Some(2));
    }

    #[test]
    fn a_credit_absorbs_a_debit_and_a_deep_refund_becomes_credit() {
        for (spent, credit, delta, expected) in [
            (0, 5, 3, Some((2, 0))), (0, 5, 8, Some((0, 3))), (4, 0, -9, Some((5, -4))), (4, 0, -4, Some((0, -4))), (4, 0, 2, Some((0, 2))),
            (0, 1 << 63, -1, None), (0, 0, i128::from(i64::MAX) + 1, None), (1 << 63, 0, -1, None),
        ] {
            assert_eq!(netted(spent, credit, delta).map(|netted| (netted.credit, netted.delta)), expected);
        }
        assert_eq!(netted(0, 0, i128::from(i64::MIN)).map(|netted| netted.credit), Some(1 << 63));
    }
}

//! The page of pairs of a maintained ranked join.
//!
//! Every left row has its partners in their order. [`page`] joins the left rows one after another in the mode of the join and
//! ends where one more pair would exceed the limit. The Verus area `joined_page` proves it against the four modes.

#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

use rtdb_typed_model::query::equijoin::{left_alone, shows_right, Mode};
#[cfg(verus_keep_ghost)]
use rtdb_typed_model::query::join_mode::{right_shown, stands_alone};

/// Stored representation of one admitted partner row inside a maintained ranked join.
/// `Inner` and `Left` retain the partner row payload; `Semi` and `Anti` retain only a
/// zero-payload marker because `pair["right"]` is always null.
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Clone, Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub enum PartnerStored<R> {
    Row(R),
    Marker,
}

/// The first pairs of the join, up to the limit.
pub(super) struct JoinedPage<'a, R> {
    /// The ordinal of the left row, and its partner where the pair has one.
    pub pairs: Vec<(usize, Option<&'a R>)>,
    /// The left rows before the end of the page that give no pair.
    pub omitted: u64,
    /// The join has a pair that the page leaves out.
    pub has_more: bool,
}

#[cfg(verus_keep_ghost)]
verus! {
pub open spec fn row_of<R>(stored: PartnerStored<R>) -> Option<R> {
    match stored { PartnerStored::Row(row) => Some(row), PartnerStored::Marker => None }
}

/// The pairs that one left row gives.
pub open spec fn given<R>(mode: Mode, left: int, partners: Seq<PartnerStored<R>>) -> Seq<(int, Option<R>)> {
    let alone = seq![(left, None::<R>)];
    let each = Seq::new(partners.len(), |i: int| (left, row_of(partners[i])));
    let matched = partners.len() > 0;
    if matched && right_shown(mode) { each } else if stands_alone(mode, matched) { alone } else { Seq::empty() }
}

/// `found` holds the first of `partners`, no more than `most`, and says whether there are others.
pub open spec fn starts<R>(partners: Seq<PartnerStored<R>>, most: nat, found: (Vec<&PartnerStored<R>>, bool)) -> bool {
    &&& found.1 == (partners.len() > most)
    &&& found.0@.len() == if found.1 { most } else { partners.len() }
    &&& forall|i: int| 0 <= i < found.0@.len() ==> *#[trigger] found.0@[i] == partners[i]
}

/// The whole join.
pub open spec fn joined<R>(mode: Mode, lefts: Seq<Seq<PartnerStored<R>>>) -> Seq<(int, Option<R>)>
    decreases lefts.len(),
{
    if lefts.len() == 0 {
        Seq::empty()
    } else {
        joined(mode, lefts.drop_last()) + given(mode, lefts.len() - 1, lefts.last())
    }
}

/// A marker can prevent delivery only if this mode displays the right row
/// and the missing payload lies inside the requested prefix.
pub open spec fn missing_payload<R>(mode: Mode, limit: int, all: Seq<Seq<PartnerStored<R>>>) -> bool {
    right_shown(mode) && exists|left: int, at: int| {
        &&& 0 <= left < all.len()
        &&& 0 <= at < all[left].len()
        &&& joined(mode, all.take(left)).len() + at < limit
        &&& #[trigger] all[left][at] is Marker
    }
}

/// How many left rows give no pair.
pub open spec fn unpaired<R>(mode: Mode, lefts: Seq<Seq<PartnerStored<R>>>) -> nat
    decreases lefts.len(),
{
    if lefts.len() == 0 {
        0
    } else {
        unpaired(mode, lefts.drop_last()) + if given(mode, lefts.len() - 1, lefts.last()).len() == 0 { 1nat } else { 0 }
    }
}

pub open spec fn shown<R>(pairs: Seq<(usize, Option<&R>)>) -> Seq<(int, Option<R>)> {
    Seq::new(pairs.len(), |i: int| (pairs[i].0 as int, match pairs[i].1 { Some(row) => Some(*row), None => None }))
}

/// `end` is the left row whose pairs do not all fit, or the number of left rows where every pair fits.
pub open spec fn ends<R>(mode: Mode, limit: int, lefts: Seq<Seq<PartnerStored<R>>>, end: int) -> bool {
    &&& 0 <= end <= lefts.len()
    &&& joined(mode, lefts.take(end)).len() <= limit
    &&& end < lefts.len() ==> joined(mode, lefts.take(end + 1)).len() > limit
}

/// The join of the first left rows is where the whole join starts.
pub proof fn a_join_grows_at_its_end<R>(mode: Mode, lefts: Seq<Seq<PartnerStored<R>>>, n: int)
    requires 0 <= n <= lefts.len(),
    ensures
        joined(mode, lefts.take(n)).len() <= joined(mode, lefts).len(),
        joined(mode, lefts).take(joined(mode, lefts.take(n)).len() as int) == joined(mode, lefts.take(n)),
    decreases lefts.len(),
{
    let first = joined(mode, lefts.take(n));
    if n == lefts.len() {
        assert(lefts.take(n) =~= lefts);
        assert(joined(mode, lefts).take(first.len() as int) =~= first);
    } else {
        let rest = lefts.drop_last();
        a_join_grows_at_its_end(mode, rest, n);
        assert(rest.take(n) =~= lefts.take(n));
        assert(joined(mode, lefts).take(first.len() as int) =~= joined(mode, rest).take(first.len() as int));
    }
}

proof fn one_more_left<R>(mode: Mode, lefts: Seq<Seq<PartnerStored<R>>>, n: int)
    requires 0 <= n < lefts.len(),
    ensures
        joined(mode, lefts.take(n + 1)) == joined(mode, lefts.take(n)) + given(mode, n, lefts[n]),
        unpaired(mode, lefts.take(n + 1))
            == unpaired(mode, lefts.take(n)) + if given(mode, n, lefts[n]).len() == 0 { 1nat } else { 0 },
{
    assert(lefts.take(n + 1).drop_last() =~= lefts.take(n));
    assert(lefts.take(n + 1).last() == lefts[n]);
}

/// A page that is full at the left row `n`, whose pairs do not all fit, is the start of the whole join.
proof fn a_full_page<R>(mode: Mode, lefts: Seq<Seq<PartnerStored<R>>>, n: int, page: Seq<(int, Option<R>)>)
    requires
        0 <= n < lefts.len(),
        joined(mode, lefts.take(n)).len() <= page.len() < joined(mode, lefts.take(n + 1)).len(),
        page == joined(mode, lefts.take(n + 1)).take(page.len() as int),
    ensures
        page == joined(mode, lefts).take(page.len() as int),
        joined(mode, lefts).len() > page.len(),
        ends(mode, page.len() as int, lefts, n),
{
    a_join_grows_at_its_end(mode, lefts, n + 1);
    let longer = joined(mode, lefts.take(n + 1));
    assert(joined(mode, lefts).take(longer.len() as int).take(page.len() as int) =~= joined(mode, lefts).take(page.len() as int));
}
}

/// The first `limit` pairs of the join of `lefts` left rows. `any` says whether a left row has a partner. `first` gives the first
/// partners of a left row, no more than it is asked for, and says whether there are others.
///
/// There is no page where the limit is zero, or where a pair of it needs a partner that is stored without its row.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    with Ghost(all): Ghost<Seq<Seq<PartnerStored<R>>>>
    requires
        lefts == all.len(),
        forall|left: usize| left < all.len() ==> #[trigger] call_requires(any, (left,)),
        forall|left: usize, matched: bool| left < all.len() && #[trigger] call_ensures(any, (left,), matched)
            ==> matched == (all[left as int].len() > 0),
        forall|left: usize, most: usize| left < all.len() ==> #[trigger] call_requires(first, (left, most)),
        forall|left: usize, most: usize, found: (Vec<&'a PartnerStored<R>>, bool)|
            left < all.len() && #[trigger] call_ensures(first, (left, most), found)
                ==> starts(all[left as int], most as nat, found),
    ensures
        limit == 0 ==> out is None,
        out is None ==> limit == 0 || missing_payload(mode, limit as int, all),
        out matches Some(page) ==> {
            let whole = joined(mode, all);
            &&& page.has_more == (whole.len() > limit)
            &&& shown(page.pairs@) == if page.has_more { whole.take(limit as int) } else { whole }
            &&& exists|end: int| #[trigger] ends(mode, limit as int, all, end) && (page.has_more == (end < all.len()))
                && page.omitted == unpaired(mode, all.take(end))
        },
))]
pub(super) fn page<'a, R, Any: Fn(usize) -> bool, First: Fn(usize, usize) -> (Vec<&'a PartnerStored<R>>, bool)>(
    mode: Mode, limit: usize, lefts: usize, any: Any, first: First,
) -> Option<JoinedPage<'a, R>> {
    if limit == 0 {
        return None;
    }
    let mut pairs: Vec<(usize, Option<&R>)> = Vec::new();
    let mut omitted: u64 = 0;
    let mut left: usize = 0;
    #[cfg_attr(verus_keep_ghost, verus_spec(
        invariant
            forall|left: usize| left < all.len() ==> #[trigger] call_requires(any, (left,)),
            forall|left: usize, matched: bool| left < all.len() && #[trigger] call_ensures(any, (left,), matched)
                ==> matched == (all[left as int].len() > 0),
            forall|left: usize, most: usize| left < all.len() ==> #[trigger] call_requires(first, (left, most)),
            forall|left: usize, most: usize, found: (Vec<&'a PartnerStored<R>>, bool)|
                left < all.len() && #[trigger] call_ensures(first, (left, most), found)
                    ==> starts(all[left as int], most as nat, found),
            lefts == all.len(),
            left <= lefts,
            limit > 0,
            pairs@.len() <= limit,
            shown(pairs@) == joined(mode, all.take(left as int)),
            omitted == unpaired(mode, all.take(left as int)),
            omitted <= left,
        decreases lefts - left,
    ))]
    while left < lefts {
        let matched = any(left);
        #[cfg(verus_keep_ghost)]
        proof_decl! {
            let ghost before = shown(pairs@);
            let ghost gives = given(mode, left as int, all[left as int]);
        }
        #[cfg(verus_keep_ghost)]
        proof! { one_more_left(mode, all, left as int); }
        if matched && shows_right(mode) {
            let (found, more) = first(left, limit - pairs.len());
            let mut at: usize = 0;
            #[cfg_attr(verus_keep_ghost, verus_spec(
                invariant
                    at <= found@.len(),
                    left < all.len(),
                    right_shown(mode),
                    before == joined(mode, all.take(left as int)),
                    found@.len() <= all[left as int].len(),
                    before.len() + found@.len() <= limit,
                    pairs@.len() == before.len() + at,
                    gives == Seq::new(all[left as int].len(), |i: int| (left as int, row_of(all[left as int][i]))),
                    forall|i: int| 0 <= i < found@.len() ==> *#[trigger] found@[i] == all[left as int][i],
                    shown(pairs@) == before + gives.take(at as int),
                decreases found@.len() - at,
            ))]
            while at < found.len() {
                match found[at] {
                    PartnerStored::Row(row) => pairs.push((left, Some(row))),
                    PartnerStored::Marker => {
                        #[cfg(verus_keep_ghost)]
                        proof! {
                            assert(*found@[at as int] == all[left as int][at as int]);
                            assert(all[left as int][at as int] is Marker);
                            assert(missing_payload(mode, limit as int, all));
                        }
                        return None;
                    }
                }
                #[cfg(verus_keep_ghost)]
                proof! {
                    assert(*found@[at as int] == all[left as int][at as int]);
                    let last = pairs@.len() - 1;
                    let now = pairs@.take(last);
                    assert(shown(now) == before + gives.take(at as int));
                    assert(shown(pairs@)[last] == gives[at as int]);
                    assert(shown(pairs@) =~= shown(now).push(gives[at as int]));
                    assert(gives.take(at + 1) =~= gives.take(at as int).push(gives[at as int]));
                    assert(shown(pairs@) =~= before + gives.take(at + 1));
                }
                at += 1;
            }
            if more {
                #[cfg(verus_keep_ghost)]
                proof! {
                    assert(shown(pairs@) =~= (before + gives).take(limit as int));
                    a_full_page(mode, all, left as int, shown(pairs@));
                }
                return Some(JoinedPage { pairs, omitted, has_more: true });
            }
            #[cfg(verus_keep_ghost)]
            proof! { assert(gives.take(at as int) =~= gives); }
        } else if left_alone(mode, matched) {
            if pairs.len() == limit {
                #[cfg(verus_keep_ghost)]
                proof! {
                    assert(shown(pairs@) =~= (before + gives).take(limit as int));
                    a_full_page(mode, all, left as int, shown(pairs@));
                }
                return Some(JoinedPage { pairs, omitted, has_more: true });
            }
            pairs.push((left, None));
            #[cfg(verus_keep_ghost)]
            proof! { assert(shown(pairs@) =~= before + gives); }
        } else {
            omitted += 1;
            #[cfg(verus_keep_ghost)]
            proof! { assert(before + gives =~= before); }
        }
        left += 1;
    }
    #[cfg(verus_keep_ghost)]
    proof! {
        assert(all.take(left as int) =~= all);
        assert(ends(mode, limit as int, all, left as int));
    }
    Some(JoinedPage { pairs, omitted, has_more: false })
}

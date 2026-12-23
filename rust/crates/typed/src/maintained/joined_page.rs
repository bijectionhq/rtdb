//! The page of pairs of a maintained ranked join.
//!
//! Every left row has its partners in their order. [`page`] joins the left rows one after another in the mode of the join and
//! ends where one more pair would exceed the limit. The Verus area `joined_page` proves it against the four modes.

#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// Equality-join mode supported by bounded maintained ranked joins.
#[cfg_attr(not(verus_keep_ghost), derive(Debug, PartialEq, Eq, Hash))]
#[derive(Clone, Copy)]
pub enum JoinedMode {
    /// A pair for each partner.
    Inner,
    /// A pair for each partner, and the left row alone where it has none.
    Left,
    /// The left row alone where it has a partner.
    Semi,
    /// The left row alone where it has no partner.
    Anti,
}

/// Stored representation of one admitted partner row inside a maintained ranked join.
/// `Inner` and `Left` retain the partner row payload; `Semi` and `Anti` retain only a
/// zero-payload marker because `pair["right"]` is always null.
#[cfg_attr(not(verus_keep_ghost), derive(Clone, Debug, PartialEq, Eq))]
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

#[cfg(not(verus_keep_ghost))]
pub(super) trait Partnered<R> {}
#[cfg(not(verus_keep_ghost))]
impl<R, P> Partnered<R> for P {}

#[cfg(verus_keep_ghost)]
verus! {

pub trait Partnered<R> {
    /// The partners of each left row, in their order.
    spec fn partners(&self) -> Seq<Seq<PartnerStored<R>>>;
}

pub open spec fn row_of<R>(stored: PartnerStored<R>) -> Option<R> {
    match stored { PartnerStored::Row(row) => Some(row), PartnerStored::Marker => None }
}

/// The pairs that one left row gives. This is the meaning of the four modes.
pub open spec fn given<R>(mode: JoinedMode, left: int, partners: Seq<PartnerStored<R>>) -> Seq<(int, Option<R>)> {
    let alone = seq![(left, None::<R>)];
    let each = Seq::new(partners.len(), |i: int| (left, row_of(partners[i])));
    match mode {
        JoinedMode::Inner => each,
        JoinedMode::Left => if partners.len() == 0 { alone } else { each },
        JoinedMode::Semi => if partners.len() == 0 { Seq::empty() } else { alone },
        JoinedMode::Anti => if partners.len() == 0 { alone } else { Seq::empty() },
    }
}

/// The whole join.
pub open spec fn joined<R>(mode: JoinedMode, lefts: Seq<Seq<PartnerStored<R>>>) -> Seq<(int, Option<R>)>
    decreases lefts.len(),
{
    if lefts.len() == 0 {
        Seq::empty()
    } else {
        joined(mode, lefts.drop_last()) + given(mode, lefts.len() - 1, lefts.last())
    }
}

/// How many left rows give no pair.
pub open spec fn unpaired<R>(mode: JoinedMode, lefts: Seq<Seq<PartnerStored<R>>>) -> nat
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
pub open spec fn ends<R>(mode: JoinedMode, limit: int, lefts: Seq<Seq<PartnerStored<R>>>, end: int) -> bool {
    &&& 0 <= end <= lefts.len()
    &&& joined(mode, lefts.take(end)).len() <= limit
    &&& end < lefts.len() ==> joined(mode, lefts.take(end + 1)).len() > limit
}

/// The join of the first left rows is where the whole join starts.
pub proof fn a_join_grows_at_its_end<R>(mode: JoinedMode, lefts: Seq<Seq<PartnerStored<R>>>, n: int)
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

proof fn one_more_left<R>(mode: JoinedMode, lefts: Seq<Seq<PartnerStored<R>>>, n: int)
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
proof fn a_full_page<R>(mode: JoinedMode, lefts: Seq<Seq<PartnerStored<R>>>, n: int, page: Seq<(int, Option<R>)>)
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

/// The partners of the left rows.
#[cfg_attr(verus_keep_ghost, verus_verify)]
pub(super) trait Partners<R>: Partnered<R> {
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == self.partners().len()))]
    fn lefts(&self) -> usize;

    #[cfg_attr(verus_keep_ghost, verus_spec(out =>
        requires left < self.partners().len(),
        ensures out == (self.partners()[left as int].len() > 0),
    ))]
    fn any(&self, left: usize) -> bool;

    /// The first partners of a left row, no more than `most`, and whether it has others.
    #[cfg_attr(verus_keep_ghost, verus_spec(out =>
        requires left < self.partners().len(),
        ensures
            out.1 == (self.partners()[left as int].len() > most),
            out.0@.len() == if out.1 { most as nat } else { self.partners()[left as int].len() },
            forall|i: int| 0 <= i < out.0@.len() ==> *#[trigger] out.0@[i] == self.partners()[left as int][i],
    ))]
    fn first(&self, left: usize, most: usize) -> (Vec<&PartnerStored<R>>, bool);
}

/// Whether a left row gives itself alone, where its partners give no pair of their own.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == match mode {
    JoinedMode::Inner => false,
    JoinedMode::Left => !matched,
    JoinedMode::Semi => matched,
    JoinedMode::Anti => !matched,
}))]
fn alone(mode: JoinedMode, matched: bool) -> bool {
    match mode {
        JoinedMode::Inner => false,
        JoinedMode::Left | JoinedMode::Anti => !matched,
        JoinedMode::Semi => matched,
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == (mode is Inner || mode is Left)))]
fn shows_partners(mode: JoinedMode) -> bool {
    match mode {
        JoinedMode::Inner | JoinedMode::Left => true,
        JoinedMode::Semi | JoinedMode::Anti => false,
    }
}

/// The first `limit` pairs of the join. There is none where the limit is zero, or where a pair of the page needs a partner that
/// is stored without its row.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        limit == 0 ==> out is None,
        out matches Some(page) ==> {
            let lefts = partners.partners();
            let all = joined(mode, lefts);
            &&& page.has_more == (all.len() > limit)
            &&& shown(page.pairs@) == if page.has_more { all.take(limit as int) } else { all }
            &&& exists|end: int| #[trigger] ends(mode, limit as int, lefts, end) && (page.has_more == (end < lefts.len()))
                && page.omitted == unpaired(mode, lefts.take(end))
        },
))]
pub(super) fn page<R, P: Partners<R>>(mode: JoinedMode, limit: usize, partners: &P) -> Option<JoinedPage<'_, R>> {
    if limit == 0 {
        return None;
    }
    let lefts = partners.lefts();
    let mut pairs: Vec<(usize, Option<&R>)> = Vec::new();
    let mut omitted: u64 = 0;
    let mut left: usize = 0;
    #[cfg(verus_keep_ghost)]
    proof_decl! { let ghost all = partners.partners(); }
    #[cfg_attr(verus_keep_ghost, verus_spec(
        invariant
            all == partners.partners(),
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
        let matched = partners.any(left);
        #[cfg(verus_keep_ghost)]
        proof_decl! {
            let ghost before = shown(pairs@);
            let ghost gives = given(mode, left as int, all[left as int]);
        }
        #[cfg(verus_keep_ghost)]
        proof! { one_more_left(mode, all, left as int); }
        if matched && shows_partners(mode) {
            let (found, more) = partners.first(left, limit - pairs.len());
            let mut at: usize = 0;
            #[cfg_attr(verus_keep_ghost, verus_spec(
                invariant
                    at <= found@.len(),
                    left < all.len(),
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
                    PartnerStored::Marker => return None,
                }
                #[cfg(verus_keep_ghost)]
                proof! {
                    assert(*found@[at as int] == all[left as int][at as int]);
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
        } else if alone(mode, matched) {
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

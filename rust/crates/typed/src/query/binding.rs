//! For which read a cursor is taken.
//!
//! A page names its read by the cut and by a digest of everything else that the answer follows from: the request, the scope
//! of the reader, the erased units, the incarnation of the database and the index. The next page is served where both are the
//! same, and for no other read. The digests of all cursors have one form: what names the index, who reads, the request.
//!
//! The keyset of plain rows has no digest. It is a lower bound that a caller can also write himself, and it says nothing of a
//! row. A read that gets one is admitted by itself, and shows its own rows behind that bound.
//!
//! The Verus area is `cursor_binding`.

#![allow(unexpected_cfgs)]

use rtdb_value::coord::Cut;
#[cfg(verus_keep_ghost)]
use rtdb_value::place::row_key_spec;
use rtdb_value::place::split_key;
#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// What a cursor is to a read.
#[derive(Clone, Copy)]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(crate) enum Taken {
    GoesOn,
    /// It names another database, so it never was a cursor of this one.
    OtherDatabase,
    /// The read that it goes on with has ended.
    Ended,
}

/// How a page behind a ranked cursor ranks.
#[derive(Clone, Copy)]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(super) enum Ranking {
    AsAsked,
    /// Approximately, as a page before it did.
    Approximate,
    /// The cursor names another ranking.
    Other,
}

#[cfg(verus_keep_ghost)]
verus! {

/// Everything besides the request itself that decides what a reader sees at a cut.
pub(crate) struct Admission {
    pub scope: [u8; 32],
    pub erasures: [u8; 32],
    pub incarnation: Seq<u8>,
}

/// What the digest of a cursor is made of. `ahead` names the index and `request` comes last. The joins, a fusion and a strict
/// scan name their indexes in the request, and a ranked cursor names its request by a second digest.
pub(crate) open spec fn named(ahead: Seq<u8>, read: Admission, request: Seq<u8>) -> Seq<u8> {
    ahead + (read.incarnation + read.scope@ + read.erasures@) + request
}

/// No two texts of these two have one digest.
pub(crate) open spec fn tells_apart(digest: spec_fn(Seq<u8>) -> Seq<u8>, one: Seq<u8>, other: Seq<u8>) -> bool {
    digest(one) == digest(other) ==> one == other
}

proof fn a_joined_text_gives_its_parts(a: Seq<u8>, b: Seq<u8>, c: Seq<u8>, d: Seq<u8>)
    requires a.len() == c.len(), a + b == c + d,
    ensures a == c, b == d,
{
    assert((a + b).subrange(0, a.len() as int) =~= a);
    assert((c + d).subrange(0, c.len() as int) =~= c);
    assert((a + b).subrange(a.len() as int, (a + b).len() as int) =~= b);
    assert((c + d).subrange(c.len() as int, (c + d).len() as int) =~= d);
}

/// Two reads with one digest are one read: the same index, scope, erased units, incarnation and request. So a cursor that is
/// taken by its digest was made for this read. That the digest tells the two texts apart is what SHA-256 is trusted for.
pub(crate) proof fn a_digest_names_one_read(
    digest: spec_fn(Seq<u8>) -> Seq<u8>, ahead: (Seq<u8>, Seq<u8>), reads: (Admission, Admission), requests: (Seq<u8>, Seq<u8>),
)
    requires
        ahead.0.len() == ahead.1.len(),
        reads.0.incarnation.len() == reads.1.incarnation.len(),
        digest(named(ahead.0, reads.0, requests.0)) == digest(named(ahead.1, reads.1, requests.1)),
        tells_apart(digest, named(ahead.0, reads.0, requests.0), named(ahead.1, reads.1, requests.1)),
    ensures
        ahead.0 == ahead.1,
        reads.0 == reads.1,
        requests.0 == requests.1,
{
    let (a, b) = reads;
    let one = a.incarnation + a.scope@ + a.erasures@;
    let other = b.incarnation + b.scope@ + b.erasures@;
    a_joined_text_gives_its_parts(ahead.0 + one, requests.0, ahead.1 + other, requests.1);
    a_joined_text_gives_its_parts(ahead.0, one, ahead.1, other);
    a_joined_text_gives_its_parts(a.incarnation + a.scope@, a.erasures@, b.incarnation + b.scope@, b.erasures@);
    a_joined_text_gives_its_parts(a.incarnation, a.scope@, b.incarnation, b.scope@);
    assert(a.scope =~= b.scope);
    assert(a.erasures =~= b.erasures);
}

/// Two ranked cursors with one seal were made for one index and reader, under one ranking, at one position.
pub(crate) proof fn a_seal_names_one_page(
    digest: spec_fn(Seq<u8>) -> Seq<u8>, reads: (Seq<u8>, Seq<u8>), rankings: (Seq<u8>, Seq<u8>), positions: (Seq<u8>, Seq<u8>),
)
    requires
        reads.0.len() == reads.1.len(),
        rankings.0.len() == rankings.1.len(),
        digest(reads.0 + rankings.0 + positions.0) == digest(reads.1 + rankings.1 + positions.1),
        tells_apart(digest, reads.0 + rankings.0 + positions.0, reads.1 + rankings.1 + positions.1),
    ensures
        reads.0 == reads.1,
        rankings.0 == rankings.1,
        positions.0 == positions.1,
{
    a_joined_text_gives_its_parts(reads.0 + rankings.0, positions.0, reads.1 + rankings.1, positions.1);
    a_joined_text_gives_its_parts(reads.0, rankings.0, reads.1, rankings.1);
}

/// A row may have a key part of this length.
pub(crate) open spec fn may_name(part: Seq<u8>, most: usize) -> bool { 1 <= part.len() <= most }

}

/// Two parts of a text whose lengths are fixed.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out@ == ahead@ + then@))]
pub(crate) fn joined(ahead: &[u8], then: &[u8]) -> Vec<u8> {
    let mut out = Vec::with_capacity(64);
    out.extend_from_slice(ahead);
    out.extend_from_slice(then);
    #[cfg(verus_keep_ghost)]
    proof! { assert(out@ =~= ahead@ + then@); }
    out
}

/// The text of a digest up to its request (`named`): what names the index, then who reads and at which incarnation.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out@ == ahead@ + (incarnation@ + scope@ + erasures@)))]
pub(crate) fn before_request(ahead: &[u8], incarnation: [u8; 8], scope: [u8; 32], erasures: [u8; 32]) -> Vec<u8> {
    let mut out = Vec::with_capacity(112);
    out.extend_from_slice(ahead);
    out.extend_from_slice(&incarnation);
    out.extend_from_slice(&scope);
    out.extend_from_slice(&erasures);
    #[cfg(verus_keep_ghost)]
    proof! { assert(out@ =~= ahead@ + (incarnation@ + scope@ + erasures@)); }
    out
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == (held == asked)))]
pub(crate) fn same_digest(held: [u8; 32], asked: [u8; 32]) -> bool {
    let same = held == asked;
    #[cfg(verus_keep_ghost)]
    proof! { if same { assert(held =~= asked); } }
    same
}

/// Whether a cursor made at the cut `held` goes on at the cut of the read.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out is GoesOn <==> held == read,
        out is OtherDatabase <==> held.database != read.database,
))]
pub(crate) fn at_cut(held: Cut, read: Cut) -> Taken {
    if !held.database.same(read.database) {
        Taken::OtherDatabase
    } else if held.is_at(read.database_id(), read.position()) {
        Taken::GoesOn
    } else {
        Taken::Ended
    }
}

/// Whether a cursor goes on with the read that has this cut and digest.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == (held.0 == read.0 && held.1 == read.1)))]
pub(crate) fn goes_on(held: (Cut, [u8; 32]), read: (Cut, [u8; 32])) -> bool {
    match at_cut(held.0, read.0) {
        Taken::GoesOn => same_digest(held.1, read.1),
        Taken::OtherDatabase | Taken::Ended => false,
    }
}

/// How the page behind a cursor ranks. `seal` is what the cursor holds, and the other two are what it would hold of this
/// request. A page of a ranking that is always exact has no approximate one.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out is Other <==> seal != as_asked && approximate != Some(seal),
        // No page behind an approximate one says that it is exact.
        out is Approximate <==> approximate == Some(seal),
))]
pub(super) fn ranking(seal: [u8; 32], as_asked: [u8; 32], approximate: Option<[u8; 32]>) -> Ranking {
    if let Some(approximate) = approximate {
        if same_digest(seal, approximate) { return Ranking::Approximate; }
    }
    if same_digest(seal, as_asked) { Ranking::AsAsked } else { Ranking::Other }
}

/// The place and the id that a storage key names, where a row may have them.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out matches Some(row) ==> key@ == row_key_spec(row.0@, row.1@) && may_name(row.0@, most) && may_name(row.1@, most),
        // No page is refused its own last row.
        out is None ==> forall|place: Seq<u8>, id: Seq<u8>| may_name(place, most) && may_name(id, most) && place.len() <= 65535
            ==> key@ != #[trigger] row_key_spec(place, id),
))]
pub(crate) fn row_named(key: &[u8], most: usize) -> Option<(&[u8], &[u8])> {
    let row = split_key(key)?;
    if row.0.len() == 0 || row.0.len() > most || row.1.len() == 0 || row.1.len() > most {
        #[cfg(verus_keep_ghost)]
        proof! {
            assert forall|place: Seq<u8>, id: Seq<u8>| may_name(place, most) && may_name(id, most) && place.len() <= 65535
                implies key@ != #[trigger] row_key_spec(place, id) by {
                if key@ == row_key_spec(place, id) { one_key_names_one_row(row.0@, row.1@, place, id); }
            }
        }
        return None;
    }
    Some(row)
}

#[cfg(verus_keep_ghost)]
verus! {

proof fn one_key_names_one_row(place: Seq<u8>, id: Seq<u8>, other: Seq<u8>, named: Seq<u8>)
    requires place.len() <= 65535, other.len() <= 65535, row_key_spec(place, id) == row_key_spec(other, named),
    ensures place == other, id == named,
{
    let (a, b) = (row_key_spec(place, id), row_key_spec(other, named));
    let (m, n) = (place.len(), other.len());
    assert(a[0] == (m / 256) as u8 && a[1] == (m % 256) as u8);
    assert(b[0] == (n / 256) as u8 && b[1] == (n % 256) as u8);
    assert(m / 256 == n / 256 && m % 256 == n % 256);
    assert(m == n);
    assert(a.subrange(2, a.len() as int) =~= place + id);
    assert(b.subrange(2, b.len() as int) =~= other + named);
    a_joined_text_gives_its_parts(place, id, other, named);
}

}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_cursor_goes_on_with_the_read_that_made_it_and_no_other() {
        let (cut, digest) = (Cut::new([1; 16], 7), [3; 32]);
        assert!(goes_on((cut, digest), (cut, digest)));
        assert!(!goes_on((cut, digest), (Cut::new([1; 16], 8), digest)));
        assert!(!goes_on((cut, digest), (Cut::new([2; 16], 7), digest)));
        assert!(!goes_on((cut, digest), (cut, [4; 32])));
    }

    #[test]
    fn a_page_behind_an_approximate_one_stays_approximate() {
        assert!(matches!(ranking([1; 32], [1; 32], Some([2; 32])), Ranking::AsAsked));
        assert!(matches!(ranking([2; 32], [1; 32], Some([2; 32])), Ranking::Approximate));
        assert!(matches!(ranking([2; 32], [1; 32], None), Ranking::Other));
    }

    #[test]
    fn a_key_names_a_row_only_within_the_length_of_a_key() {
        let key = rtdb_value::place::row_key(b"p", b"id");
        assert_eq!(row_named(&key, 4), Some((b"p".as_slice(), b"id".as_slice())));
        assert_eq!(row_named(&key, 1), None);
        assert_eq!(row_named(&rtdb_value::place::row_key(b"p", b""), 4), None);
        assert_eq!(row_named(b"\0", 4), None);
    }
}

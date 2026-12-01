#[path = "../../../rust/crates/flight-sql/src/v1/store/read_reply.rs"]
mod read_reply;

use read_reply::{Header, PageBasisMatch, header, match_page_basis};
use vstd::prelude::*;

verus! {

fn admitted_batch_reply(
    incarnation: [u8; 16],
    exact: Option<([u8; 16], u64)>,
    expected_pages: usize,
    served: &[([u8; 16], u64)],
    raw: i64,
) -> (out: Option<Header>)
    ensures
        out.is_some() <==> (
            served@.len() == expected_pages && served@.len() > 0
            && (exact matches Some((expected_incarnation, expected_at)) ==>
                served@[0].0@ == expected_incarnation@ && served@[0].1 == expected_at)
            && (forall|i: int| 0 <= i < served@.len() ==> {
                let page = #[trigger] served@[i];
                page.0@ == incarnation@ && page.1 == served@[0].1
            })
        ),
        out matches Some(reply) ==> (
            served@.len() == expected_pages && served@.len() > 0
            && reply.incarnation@ == incarnation@
            && reply.clock_micros == Some(raw)
            && (exact matches Some((expected_incarnation, expected_at)) ==>
                reply.incarnation@ == expected_incarnation@ && reply.at == expected_at)
            && (forall|i: int| 0 <= i < served@.len() ==> {
                let page = #[trigger] served@[i];
                page.0@ == reply.incarnation@ && page.1 == reply.at
            })
        ),
{
    if served.len() == 0 || served.len() != expected_pages { return None; }
    let (observed_incarnation, observed_at) = served[0];
    if let Some((expected_incarnation, expected_at)) = exact {
        let matched = match_page_basis(expected_incarnation, expected_at, observed_incarnation, observed_at);
        if !matches!(matched, PageBasisMatch::Exact) { return None; }
    }
    let mut i = 0;
    while i < served.len()
        invariant
            i <= served@.len(),
            served@.len() == expected_pages && served@.len() > 0,
            observed_incarnation@ == served@[0].0@ && observed_at == served@[0].1,
            exact matches Some((expected_incarnation, expected_at)) ==>
                observed_incarnation@ == expected_incarnation@ && observed_at == expected_at,
            forall|j: int| 0 <= j < i as int ==> {
                let page = #[trigger] served@[j];
                page.0@ == incarnation@ && page.1 == observed_at
            },
        decreases served@.len() - i,
    {
        let (page_incarnation, page_at) = served[i];
        let matched = match_page_basis(incarnation, observed_at, page_incarnation, page_at);
        if !matches!(matched, PageBasisMatch::Exact) {
            assert(served@[i as int].0@ != incarnation@ || served@[i as int].1 != served@[0].1);
            return None;
        }
        i += 1;
    }
    assert(served@[0].0@ == incarnation@);
    Some(header(observed_incarnation, observed_at, raw))
}

fn wire_clock_preserves_zero_and_regressions() {
    let incarnation = [5u8; 16];
    let zero = header(incarnation, 7, 0);
    let negative: i64 = -3;
    let raw = header(incarnation, 7, negative);
    assert(zero.at == 7 && zero.clock_micros == Some(0));
    assert(raw.at == 7 && raw.clock_micros == Some(negative) && negative < 0);

    let wrong_version = match_page_basis(incarnation, 7, incarnation, 8);
    assert(wrong_version is WrongVersion);
}

}

fn main() {}

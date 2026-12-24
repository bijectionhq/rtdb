// What a caller may conclude from the births beside the answer for an ancestor's erase.
use crate::ancestry::{Birth, leads_to};
use vstd::prelude::*;

verus! {

/// ISSUER-1: the same births never show two issuers. So a node can not answer the receipt of one database under the proof of
/// another.
fn births_show_one_issuer(asked: [u8; 16], births: &[Birth], one: [u8; 16], other: [u8; 16], position: u64) {
    let (first, second) = (leads_to(asked, births, one, position), leads_to(asked, births, other, position));
    assert(first && second ==> one == other);
}

/// ISSUER-2: without a birth only the database that was asked is the issuer.
fn a_name_without_a_birth_is_refused(asked: [u8; 16], births: &[Birth], issuer: [u8; 16], position: u64)
    requires births@.len() == 0, asked != issuer,
{
    let shown = leads_to(asked, births, issuer, position);
    assert(!shown);
}

/// ISSUER-3: a position above the cut of one of the births was not written by the source of that birth for this history.
fn a_position_above_a_birth_is_refused(asked: [u8; 16], births: &[Birth], issuer: [u8; 16], position: u64, at: usize)
    requires at < births@.len(), births@[at as int].through < position,
{
    let shown = leads_to(asked, births, issuer, position);
    proof { if shown { assert(crate::ancestry::goes_on(asked, births@, position, at as int)); } }
    assert(!shown);
}

/// ISSUER-4: the births of another database prove nothing about the one that was asked.
fn births_of_another_database_are_refused(asked: [u8; 16], births: &[Birth], issuer: [u8; 16], position: u64)
    requires births@.len() > 0, births@[0].child != asked,
{
    let shown = leads_to(asked, births, issuer, position);
    proof { if shown { assert(crate::ancestry::goes_on(asked, births@, position, 0)); } }
    assert(!shown);
}

}

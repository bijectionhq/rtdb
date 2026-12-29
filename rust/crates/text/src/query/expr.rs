//! What a text query says of a document, by the operands that the document holds.
//!
//! A read finds a document by a posting of an operand, or, when the query takes a document without any, by its document
//! entry. The Verus area is `text_reach`.

#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Clone, Debug, PartialEq, Eq, PartialOrd, Ord, Hash))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify(external_derive(Clone)))]
pub(super) enum Expr {
    Term(usize),
    Phrase(usize),
    And(Box<Self>, Box<Self>),
    Or(Box<Self>, Box<Self>),
    Not(Box<Self>),
}

#[cfg(verus_keep_ghost)]
verus! {

/// Every index of the expression is below its count.
#[verifier::opaque]
pub(super) open spec fn within(expr: Expr, terms: nat, phrases: nat) -> bool
    decreases expr,
{
    match expr {
        Expr::Term(index) => index < terms,
        Expr::Phrase(index) => index < phrases,
        Expr::And(left, right) | Expr::Or(left, right) => within(*left, terms, phrases) && within(*right, terms, phrases),
        Expr::Not(operand) => within(*operand, terms, phrases),
    }
}

#[verifier::opaque]
pub(super) open spec fn meant(expr: Expr, frequencies: Seq<u32>, phrases: Seq<bool>) -> bool
    decreases expr,
{
    match expr {
        Expr::Term(index) => frequencies[index as int] != 0,
        Expr::Phrase(index) => phrases[index as int],
        Expr::And(left, right) => meant(*left, frequencies, phrases) && meant(*right, frequencies, phrases),
        Expr::Or(left, right) => meant(*left, frequencies, phrases) || meant(*right, frequencies, phrases),
        Expr::Not(operand) => !meant(*operand, frequencies, phrases),
    }
}

}

#[cfg_attr(verus_keep_ghost, verus_verify)]
impl Expr {
    /// Whether the query takes a document with these frequencies of its terms and these phrases.
    #[cfg_attr(verus_keep_ghost, verus_spec(out =>
        requires within(*self, frequencies@.len(), phrases@.len()),
        ensures out == meant(*self, frequencies@, phrases@),
        decreases *self,
    ))]
    #[allow(clippy::indexing_slicing, reason = "The parser gave this query's expression only indexes of its own terms and phrases, and the slices hold one item for each.")]
    pub(super) fn matches(&self, frequencies: &[u32], phrases: &[bool]) -> bool {
        #[cfg(verus_keep_ghost)]
        proof! {
            reveal(within);
            reveal(meant);
        }
        match self {
            Self::Term(index) => frequencies[*index] != 0,
            Self::Phrase(index) => phrases[*index],
            Self::And(left, right) => {
                left.matches(frequencies, phrases) && right.matches(frequencies, phrases)
            },
            Self::Or(left, right) => {
                left.matches(frequencies, phrases) || right.matches(frequencies, phrases)
            },
            Self::Not(operand) => !operand.matches(frequencies, phrases),
        }
    }
}

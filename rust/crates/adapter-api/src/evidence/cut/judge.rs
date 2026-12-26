//! What a caller may conclude from the signed statements beside an answer.
//!
//! The statements passed here already verified: a tip under its segment's certified writer, a claim under a pool signer the
//! caller holds. Verus area `answer_evidence` proves each decision. Lean `RTDB.Log.SignedCommits.shown_in_journal`
//! places a cut that [`reaches`] calls committed in the journal, given that a certified writer runs Logkeeper's code.

#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// The end of the last batch a writer signed, and how far it signed that its log was committed. Both are versions of the
/// database, or log positions, which are never above the versions they hold.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub struct SignedTip {
    pub last: u64,
    pub commit: u64,
}

/// How a writer's signature reaches a cut.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub enum CutStanding {
    /// The writer signed that its log was committed at or past the cut.
    Committed,
    /// The writer has signed no batch of its segment yet. Its genesis continues a history that ends at or past the cut, and
    /// that the cut was committed there is the serving node's word.
    Opened,
}

/// What a pool signer states about one answer.
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Clone, Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub struct AnswerClaim {
    /// The signer's activation version.
    pub activation: u64,
    /// Digest of the kind of answer, the cell and the pool.
    pub scope: [u8; 32],
    /// Digest of what was asked.
    pub subject: [u8; 32],
    /// Digest of the whole answer without the seal.
    pub content: [u8; 32],
}

/// How the writer's signature reaches `cut`, or `None`. `opened_after` is the last position before the segment.
#[cfg_attr(verus_keep_ghost, verus_verify)]
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    // What a caller relies on: the writer signed a commit at or above the cut, in a log that extends that far.
    out == Some(CutStanding::Committed) ==> (tip matches Some(tip) && cut <= tip.commit && cut <= tip.last),
    out == Some(CutStanding::Opened) ==> tip is None && cut <= opened_after,
    (out is None) == match tip {
        Some(tip) => tip.last < cut || tip.commit < cut,
        None => opened_after < cut,
    },
))]
pub fn reaches(tip: Option<SignedTip>, opened_after: u64, cut: u64) -> Option<CutStanding> {
    match tip {
        Some(tip) => if cut <= tip.last && cut <= tip.commit { Some(CutStanding::Committed) } else { None },
        None => if cut <= opened_after { Some(CutStanding::Opened) } else { None },
    }
}

/// A segment opening alone never promotes a signed answer to a committed answer.
#[cfg_attr(verus_keep_ghost, verus_verify)]
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == if standing == CutStanding::Committed { Some(answer) } else { None },
))]
pub(super) fn committed_only<T>(standing: CutStanding, answer: T) -> Option<T> {
    match standing {
        CutStanding::Committed => Some(answer),
        CutStanding::Opened => None,
    }
}

#[cfg_attr(verus_keep_ghost, verus_verify)]
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == (*left == *right)))]
fn same(left: &[u8; 32], right: &[u8; 32]) -> bool {
    let same = *left == *right;
    #[cfg(verus_keep_ghost)]
    proof! { if same { assert(*left =~= *right); } }
    same
}

/// Whether the signed statement is about exactly the answer the caller holds, to what it asked, from the scope and the
/// signer it expects.
#[cfg_attr(verus_keep_ghost, verus_verify)]
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == (*signed == *held)))]
pub fn answers(signed: &AnswerClaim, held: &AnswerClaim) -> bool {
    signed.activation == held.activation && same(&signed.scope, &held.scope) && same(&signed.subject, &held.subject)
        && same(&signed.content, &held.content)
}

/// Whether a feed page is the next one of the reader's own feed: it starts exactly where the reader stands, and it is about
/// the intervals the reader registered. All four are digests. `held` is absent for a reader that has no position yet.
#[cfg_attr(verus_keep_ghost, verus_verify)]
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    // What a reader relies on: no position lies between the pages it accepted, and none covers less than it asked for.
    out == ((held is None || held == Some(from)) && registered == covered),
))]
pub fn continues(held: Option<[u8; 32]>, from: [u8; 32], registered: [u8; 32], covered: [u8; 32]) -> bool {
    let joined = match held {
        Some(held) => same(&held, &from),
        None => true,
    };
    joined && same(&registered, &covered)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_tip_reaches_a_cut_only_when_both_its_end_and_its_commit_do() {
        let tip = |last, commit| Some(SignedTip { last, commit });
        assert_eq!(reaches(tip(8, 8), 0, 8), Some(CutStanding::Committed));
        assert_eq!(reaches(tip(8, 8), 0, 3), Some(CutStanding::Committed));
        assert_eq!(reaches(tip(8, 7), 0, 8), None, "a signed batch is not yet a committed one");
        assert_eq!(reaches(tip(7, 8), 0, 8), None);
        assert_eq!(reaches(tip(4, 4), 9, 8), None, "a signed tip is never excused by its genesis");
        assert_eq!(reaches(None, 8, 8), Some(CutStanding::Opened));
        assert_eq!(reaches(None, 7, 8), None);
    }
}

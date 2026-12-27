//! What becomes of the records of an erase whose issuer ended, before its ledger may go.
//!
//! Verus area `erase_last_word`.
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// What an open line waits for, now that its issuer has no root left.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(super) enum Needs {
    /// The issuer itself. Its records go before its disposal settles, so this never comes.
    Issuer,
    /// A pass over the family.
    Pass,
    /// The review of what the issuer left, which is gone when this is asked.
    OwnReview,
    /// A review, a statement or another erase, about more than the issuer's own remains.
    Elsewhere,
}

/// Only a keeper lower bound strictly beyond the deadline can end a time-based wait.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (lower matches Some(at) && at > deadline),
))]
pub(super) fn past_deadline(lower: Option<i64>, deadline: i64) -> bool {
    match lower { Some(at) => at > deadline, None => false }
}

/// Only the ended issuer can no longer publish.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out is Issuer <==> issuer,
    out is Pass <==> !issuer,
))]
pub(super) fn publication_need(issuer: bool) -> Needs {
    if issuer { Needs::Issuer } else { Needs::Pass }
}

/// A relative's log or image still needs independent evidence.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out is OwnReview <==> issuer,
    out is Elsewhere <==> !issuer,
))]
pub(super) fn review_need(issuer: bool) -> Needs {
    if issuer { Needs::OwnReview } else { Needs::Elsewhere }
}

/// The pass cannot use open lines to decide an erase under hold or with readable remains.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures !out <==> held || !gone))]
pub(super) fn may_judge(held: bool, gone: bool) -> bool {
    !held && gone
}

/// Evidence about the issuer and any lost regions precedes the checks of its relatives.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures !out <==> !gone || lost_region))]
pub(super) fn issuer_destroyed(gone: bool, lost_region: bool) -> bool {
    gone && !lost_region
}

/// A later settlement can never discharge a doubt about a different database.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures !out <==> !prior || !settled))]
pub(super) fn include_relative(prior: bool, settled: bool) -> bool {
    prior && settled
}

/// What a disposal pass read of one erase of the ended issuer.
#[derive(Clone, Copy)]
pub(super) struct Asked {
    /// Every line of the receipt is settled, and the receipt is published.
    pub(super) proved: bool,
    /// The cut of the issuer's loss is not recorded yet, or no ending of the issuer is stored.
    pub(super) held: bool,
    /// Nothing that the issuer stored is left but the records of its erases, its log can not be read, every other database
    /// that an open line names has gone too, and the storage of every lost region that the family came from is stated destroyed.
    pub(super) destroyed: bool,
    /// A relative can still read the ledger, so the family goes on.
    pub(super) read: bool,
    /// A line is open that waits for the issuer itself. Its records go before its disposal settles, so it never comes.
    pub(super) needs_issuer: bool,
    /// A line is open that only a pass over the family could settle. Such a pass goes on while the issuer has living relatives.
    pub(super) needs_pass: bool,
    /// A line is open that says something of more than the issuer's own remains, and a review, a statement of an operator or
    /// another erase can still settle it.
    pub(super) open_elsewhere: bool,
    /// The legal deadline of the erase is past by the keepers' time.
    pub(super) late: bool,
    /// An earlier pass gave the receipt up for good and stopped before it stored the record. It found every relative without a
    /// doubt then, and no receipt can come any more. A relative can owe a root since. Then `destroyed` is false, and the erase
    /// waits until that relative is gone too.
    pub(super) given_up: bool,
}

#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(super) enum Word {
    /// The receipt says it.
    Proved,
    /// The records stay, and the next pass asks again.
    Wait,
    /// Destroyed, and not provable: the record names the lines that are missing.
    Unproven,
}

#[cfg(verus_keep_ghost)]
verus! {

/// Everything is gone. Where relatives live on, no open line leaves a doubt about what they store.
pub(crate) open spec fn all_gone(asked: Asked) -> bool {
    !asked.held && asked.destroyed && (asked.read && !asked.given_up ==> !asked.needs_pass && !asked.open_elsewhere)
}

/// A line never comes, or the law gives no more time for it.
pub(crate) open spec fn no_proof_comes(asked: Asked) -> bool {
    asked.needs_issuer || asked.needs_pass || asked.late || asked.given_up
}

}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out is Proved <==> asked.proved,
    out is Unproven <==> !asked.proved && all_gone(asked) && no_proof_comes(asked),
))]
pub(super) fn word(asked: Asked) -> Word {
    if asked.proved { return Word::Proved; }
    if asked.held || !asked.destroyed { return Word::Wait; }
    if asked.given_up { return Word::Unproven; }
    if asked.read && (asked.needs_pass || asked.open_elsewhere) { return Word::Wait; }
    if asked.needs_issuer || asked.needs_pass || asked.late { Word::Unproven } else { Word::Wait }
}

/// Whether the ledger has to stay for one of the erases.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> exists|at: int| 0 <= at < words@.len() && #[trigger] words@[at] is Wait,
))]
#[allow(clippy::indexing_slicing, reason = "Verus proves every index in bounds.")]
pub(super) fn waits(words: &[Word]) -> bool {
    let mut at = 0;
    #[cfg_attr(verus_keep_ghost, verus_spec(
        invariant at <= words@.len(), forall|before: int| 0 <= before < at ==> !(#[trigger] words@[before] is Wait),
        decreases words@.len() - at,
    ))]
    while at < words.len() {
        if matches!(words[at], Word::Wait) { return true; }
        at += 1;
    }
    false
}

/// What could make an unreadable erase record usable again.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(super) enum Repair { RestoreCopy, DecodeFormat }

/// A damaged object or a lost key needs a copy even if decoding also failed.
/// None propagates the read error to the caller for retry.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    (out == Some(Repair::RestoreCopy)) <==> (damaged || lost),
    (out == Some(Repair::DecodeFormat)) <==> (!damaged && !lost && undecodable),
    out is None <==> (!damaged && !lost && !undecodable),
))]
pub(super) fn repair(damaged: bool, lost: bool, undecodable: bool) -> Option<Repair> {
    if damaged || lost { Some(Repair::RestoreCopy) }
    else if undecodable { Some(Repair::DecodeFormat) }
    else { None }
}

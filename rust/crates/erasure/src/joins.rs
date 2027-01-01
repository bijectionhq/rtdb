//! Whether a database that joined an erase's scope during a pass was born holding nothing the erase covers.
//!
//! The pass did not walk it, so its birth root has to answer. What the pass proved of the database that owned that root
//! answers for two kinds of root: those it saw retained and resolved, and every root published after the newest one it
//! walked, since the history had resolved the erase by then. Any other root may have been released before the walk with
//! its rows still in it.
//!
//! "Every root published after" holds of the roots whose files were written under the erase's mask. A cut or a job can
//! write files under older masks and publish them after the erase was acknowledged, also after a pass was done with it.
//! Such a root is owed: while it is pending the register says so, and the writer records it before it publishes the root
//! with its jobs only armed ([`crate::progress::EraseProgress::RootOwed`]). The pass, the receipt and the birth all ask
//! the same fact here: was that root judged ([`all_judged`], Lean `RTDB.Erase.PendingRoot`).
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use rtdb_storage_encoding::algebra::members::pushed;
#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// Whether an audit judged each of the roots that hold a decision: a pass found nothing the erase covers in the files that
/// they name.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (forall|i: int| 0 <= i < judged@.len() ==> #[trigger] judged@[i]),
))]
pub(crate) fn all_judged(judged: &[bool]) -> bool {
    let mut read = 0;
    #[cfg_attr(verus_keep_ghost, verus_spec(
        invariant
            read <= judged@.len(),
            forall|i: int| 0 <= i < read ==> #[trigger] judged@[i],
        decreases judged@.len() - read,
    ))]
    while read < judged.len() {
        if !judged[read] { return false; }
        read += 1;
    }
    true
}

/// The roots that the claims of a receipt passed by were all judged before that reading. Only [`ask_first`] makes one, so a
/// receipt cannot ask its later reading alone: a takeover can drop a pending root between the two, and the next writer can
/// register it again (Lean `RTDB.Erase.DroppedRoot`).
#[cfg_attr(verus_keep_ghost, verus_verify)]
pub(crate) struct AskedRoots(());

/// What the later reading of a receipt says of the roots that are still pending or owed.
#[cfg_attr(verus_keep_ghost, verus_verify)]
pub(crate) enum LaterReading {
    Judged,
    Unjudged,
    /// An audit of the erase failed, and none that passed has answered it.
    Unaudited,
}

/// Asks each pending root of the first reading. A root is pending from before its `RootPublish` until its `RootCovered`, so a
/// published root whose erase job still runs is among them.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures (out is Some) == (forall|i: int| 0 <= i < judged@.len() ==> #[trigger] judged@[i]),
))]
pub(crate) fn ask_first(judged: &[bool]) -> Option<AskedRoots> {
    if all_judged(judged) { Some(AskedRoots(())) } else { None }
}

#[cfg_attr(verus_keep_ghost, verus_verify)]
impl AskedRoots {
    /// Asks each pending and each owed root of the later reading. The caller relies on `Judged` to let a receipt go out: no
    /// root of the database then names a row of the erase, published or not
    /// (Lean `RTDB.System.Assumptions.ReceiptRoots.emitted_receipt_leaves_no_row`).
    #[cfg_attr(verus_keep_ghost, verus_spec(out =>
        ensures
            out is Unaudited <==> reached,
            out is Judged <==> !reached && (forall|i: int| 0 <= i < judged@.len() ==> #[trigger] judged@[i]),
    ))]
    pub(crate) fn finish(self, reached: bool, judged: &[bool]) -> LaterReading {
        if reached { LaterReading::Unaudited }
        else if all_judged(judged) { LaterReading::Judged }
        else { LaterReading::Unjudged }
    }
}

/// Whether a pass has to look at a database again. `covered` is the newest root through which a pass covered it, `through`
/// the position of its newest covered root now, and `judged` tells of each root that is pending or owed whether an audit
/// judged it. The caller relies on `false` meaning that no root of the database can hold what the erase covers: the
/// position of the newest covered root says nothing of a pending root above it.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == ((match covered { None => true, Some(covered) => covered < through })
        || exists|i: int| 0 <= i < judged@.len() && !#[trigger] judged@[i]),
))]
pub(crate) fn pass_due(covered: Option<u64>, through: u64, judged: &[bool]) -> bool {
    let later = match covered { None => true, Some(covered) => covered < through };
    later || !all_judged(judged)
}

/// Whether a passed audit judged the root at `at`. `opened` says that each reading of the register that the audit made named
/// the root, so the audit read its files. `newest` is the newest published root that each reading named. A root at or
/// below it that is not published was dropped by a takeover, and no later root need name its files. They are safe because no
/// writer registers that root again and a receipt then finds their claims beside no root that reaches them.
///
/// The caller relies on `false` for a root that the audit did not read and that a writer can still register: a takeover
/// drops a pending root from the register, and the next writer can register the same root again.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (opened || (newest matches Some(newest) && at <= newest)),
))]
// lean-link: erase_review = RTDB.Erase.ForkScope.auditJudged
pub(crate) fn audit_judged(opened: bool, at: u64, newest: Option<u64>) -> bool {
    opened || match newest { None => false, Some(newest) => at <= newest }
}

/// An owed root, and whether it was recorded before the walk that is asked began, so that the walk read its files.
#[cfg_attr(verus_keep_ghost, verus_verify)]
#[derive(Clone, Copy)]
pub(crate) struct OwedRoot {
    pub(crate) at: u64,
    pub(crate) known: bool,
}

/// Whether a walk tells of the roots its database published later, up to one at `at`: it knew each owed root up to there.
/// A later root names the files of the roots before it, so one owed root that the walk did not know can put its rows in
/// each root above it.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (forall|i: int| 0 <= i < owed@.len() && (#[trigger] owed@[i]).at <= at ==> owed@[i].known),
))]
pub(crate) fn tells_later(owed: &[OwedRoot], at: u64) -> bool {
    let mut read = 0;
    #[cfg_attr(verus_keep_ghost, verus_spec(
        invariant
            read <= owed@.len(),
            forall|i: int| 0 <= i < read && (#[trigger] owed@[i]).at <= at ==> owed@[i].known,
        decreases owed@.len() - read,
    ))]
    while read < owed.len() {
        let root = owed[read];
        if root.at <= at && !root.known { return false; }
        read += 1;
    }
    true
}

/// Whether a birth root at position `at` holds nothing the erase covers. `walked` tells that a pass proved something of
/// the root's owner that reaches this root (by name, or [`tells_later`]), `newest` is the position of the owner's newest
/// root at that walk, absent where it had published none, and `held` tells that this very root was among those the walk
/// proved.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (walked && (held || match newest { None => true, Some(newest) => newest < at })),
))]
// lean-link: erase_review = RTDB.Erase.ForkScope.startsClean
pub(crate) fn starts_clean(walked: bool, newest: Option<u64>, held: bool, at: u64) -> bool {
    if !walked { return false; }
    if held { return true; }
    match newest {
        None => true,
        Some(newest) => newest < at,
    }
}

#[cfg(verus_keep_ghost)]
verus! {

// lean-link: erase_review = RTDB.Erase.ForkScope.provesBirth
pub(crate) open spec fn proves_birth_spec(newest: Option<u64>, held: bool, at: u64, knew: bool) -> bool {
    held || (knew && match newest { None => true, Some(top) => top < at })
}

}

/// A walk proves the exact root by name, or a later root by position up to the first debt it missed.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == proves_birth_spec(newest, held, at,
        forall|i: int| 0 <= i < owed@.len() && (#[trigger] owed@[i]).at <= at ==> owed@[i].known),
))]
pub(crate) fn proves_birth(owed: &[OwedRoot], newest: Option<u64>, held: bool, at: u64) -> bool {
    starts_clean(held || tells_later(owed, at), newest, held, at)
}

/// An image with closed units needs the staging custody index as well as a resolved head.
#[cfg_attr(verus_keep_ghost, verus_verify)]
pub(crate) enum Inspection {
    Finished(bool),
    Staging(StagingCheck),
}

#[cfg_attr(verus_keep_ghost, verus_verify)]
pub(crate) struct StagingCheck(());

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out is Staging <==> (resolution is Some && closed > 0),
        out matches Inspection::Finished(clean) ==> clean == (resolution is Some && closed == 0),
))]
pub(crate) fn inspect_image(resolution: Option<u64>, closed: usize) -> Inspection {
    match resolution {
        None => Inspection::Finished(false),
        Some(_) if closed == 0 => Inspection::Finished(true),
        Some(_) => Inspection::Staging(StagingCheck(())),
    }
}

#[cfg_attr(verus_keep_ghost, verus_verify)]
impl StagingCheck {
    /// Only a successful search that found no closed unit completes the evidence.
    #[cfg_attr(verus_keep_ghost, verus_spec(out =>
        ensures out == match carries { Ok(found) => Ok::<bool, E>(!found), Err(error) => Err::<bool, E>(error) },
    ))]
    pub(crate) fn finish<E>(self, carries: Result<bool, E>) -> Result<bool, E> {
        match carries {
            Ok(found) => Ok(!found),
            Err(error) => Err(error),
        }
    }
}

/// The root a walk opened: the newest one its database could still read, and whether the database published it or was
/// born on it. `resolved` tells that its image has resolved the erase.
#[cfg_attr(verus_keep_ghost, verus_verify)]
#[derive(Clone, Copy)]
pub(crate) struct OpenedRoot {
    pub(crate) at: u64,
    pub(crate) digest: [u8; 32],
    pub(crate) published: bool,
    pub(crate) resolved: bool,
}

/// An unresolved head proves nothing. A resolved birth with no publications has no older roots of its own.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (resolved && published),
))]
// lean-link: erase_review = RTDB.Erase.ForkScope.NeedsListing
pub(crate) fn needs_listing(resolved: bool, published: bool) -> bool {
    resolved && published
}

/// One root the listing of a walk returned.
#[cfg_attr(verus_keep_ghost, verus_verify)]
#[derive(Clone, Copy)]
pub(crate) struct ListedRoot {
    pub(crate) at: u64,
    pub(crate) digest: [u8; 32],
    /// The walked database published it.
    pub(crate) own: bool,
    /// It owes no erase its family resolved before it.
    pub(crate) settled: bool,
    /// Its image was read and has resolved the erase.
    pub(crate) resolved: bool,
}

/// What one walk proves of its database, as [`crate::progress::Walk`] records it. Only [`collect`] makes one.
#[cfg_attr(verus_keep_ghost, verus_verify)]
pub(crate) struct Collected {
    newest: Option<u64>,
    held: Vec<(u64, [u8; 32])>,
}

#[cfg(verus_keep_ghost)]
verus! {
    impl Collected {
        pub(crate) closed spec fn newest_root(self) -> Option<u64> { self.newest }

        pub(crate) closed spec fn proven(self) -> Seq<(u64, [u8; 32])> { self.held@ }
    }

    pub(crate) open spec fn readable(root: ListedRoot, through: u64) -> bool {
        root.own && root.settled && root.at <= through
    }

    pub(crate) open spec fn proves(root: ListedRoot, through: u64) -> bool { readable(root, through) && root.resolved }

    pub(crate) open spec fn named(root: ListedRoot) -> (u64, [u8; 32]) { (root.at, root.digest) }

    /// `held` names the opened root, each of the first `read` listed roots that proves itself, and no other.
    pub(crate) open spec fn collected(
        held: Seq<(u64, [u8; 32])>, opened: OpenedRoot, listed: Seq<ListedRoot>, read: int,
    ) -> bool {
        &&& held.contains((opened.at, opened.digest))
        &&& forall|i: int| 0 <= i < read && proves(#[trigger] listed[i], opened.at) ==> held.contains(named(listed[i]))
        &&& forall|root: (u64, [u8; 32])| #[trigger] held.contains(root) ==> root == (opened.at, opened.digest)
            || exists|i: int| 0 <= i < read && proves(#[trigger] listed[i], opened.at) && root == named(listed[i])
    }
}

#[cfg_attr(verus_keep_ghost, verus_verify)]
impl ListedRoot {
    /// Whether the walk has to read this root's image: another root is none the walk may name.
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == readable(*self, through)))]
    pub(crate) fn is_readable(&self, through: u64) -> bool { self.own && self.settled && self.at <= through }
}

/// What a walk that opened `opened` and listed `listed` proves, or `None` while the opened image has not resolved the
/// erase. It names every listed root whose image has resolved it and no other root, and as newest only the root it opened:
/// a root published after that one was written with the erase resolved, or over an owed root, which [`tells_later`] asks for.
/// A database that has published none is proven whole, since every root of its own is still to come.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out.is_some() == opened.resolved,
        out matches Some(walk) ==> {
            &&& walk.newest_root() == (if opened.published { Some(opened.at) } else { None::<u64> })
            &&& !opened.published ==> walk.proven().len() == 0
            &&& opened.published ==> collected(walk.proven(), *opened, listed@, listed@.len() as int)
        },
))]
pub(crate) fn collect(opened: &OpenedRoot, listed: &[ListedRoot]) -> Option<Collected> {
    if !opened.resolved { return None; }
    let mut held: Vec<(u64, [u8; 32])> = Vec::new();
    if !opened.published { return Some(Collected { newest: None, held }); }
    #[cfg(verus_keep_ghost)]
    proof! {
        pushed(held@, (opened.at, opened.digest));
        assert forall|root: (u64, [u8; 32])| !(#[trigger] held@.contains(root)) by {}
    }
    held.push((opened.at, opened.digest));
    let mut read = 0;
    #[cfg_attr(verus_keep_ghost, verus_spec(
        invariant
            read <= listed@.len(),
            collected(held@, *opened, listed@, read as int),
        decreases listed@.len() - read,
    ))]
    while read < listed.len() {
        let root = listed[read];
        if root.is_readable(opened.at) && root.resolved {
            #[cfg(verus_keep_ghost)]
            proof! { pushed(held@, named(root)); }
            held.push((root.at, root.digest));
        }
        read += 1;
    }
    Some(Collected { newest: Some(opened.at), held })
}

#[cfg_attr(verus_keep_ghost, verus_verify)]
impl Collected {
    /// Hand off the publication boundary together with every position and digest the walk proved.
    #[cfg_attr(verus_keep_ghost, verus_spec(out =>
        ensures out.0 == self.newest_root(), out.1@ == self.proven(),
    ))]
    pub(crate) fn into_roots(self) -> (Option<u64>, Vec<(u64, [u8; 32])>) {
        (self.newest, self.held)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::progress::Walk;

    #[test]
    fn a_walk_needs_the_staging_result_only_for_a_resolved_image_with_closed_units() {
        assert!(matches!(inspect_image(None, 0), Inspection::Finished(false)));
        assert!(matches!(inspect_image(None, 1), Inspection::Finished(false)));
        assert!(matches!(inspect_image(Some(0), 0), Inspection::Finished(true)));
        for (carries, expected) in [(Err(7u8), Err(7u8)), (Ok(false), Ok(true)), (Ok(true), Ok(false))] {
            let Inspection::Staging(check) = inspect_image(Some(0), 1) else { panic!("missing staging check") };
            assert_eq!(check.finish(carries), expected);
        }
    }

    #[test]
    fn an_audit_judges_what_it_opened_and_what_a_published_root_replaced() {
        for (opened, at, newest, judged) in [
            (true, 9, Some(4), true), (true, 9, None, true), (false, 9, Some(9), true), (false, 9, Some(12), true),
            (false, 9, Some(8), false), (false, 9, None, false),
        ] {
            assert_eq!(audit_judged(opened, at, newest), judged, "{at} below {newest:?}");
        }
    }

    #[test]
    fn a_walk_names_the_resolved_roots_of_its_own_database_and_no_other() {
        let opened = OpenedRoot { at: 9, digest: [9; 32], published: true, resolved: true };
        let good = ListedRoot { at: 4, digest: [4; 32], own: true, settled: true, resolved: true };
        let listed = [
            good,
            good,
            ListedRoot { at: 9, digest: [8; 32], ..good },
            ListedRoot { at: 5, digest: [5; 32], own: false, ..good },
            ListedRoot { at: 6, digest: [6; 32], settled: false, ..good },
            ListedRoot { at: 7, digest: [7; 32], resolved: false, ..good },
            ListedRoot { at: 10, digest: [10; 32], ..good },
        ];
        let walk = Walk::from(collect(&opened, &listed).unwrap());
        assert_eq!(walk, Walk { newest: Some(9), held: [(9, [9; 32]), (9, [8; 32]), (4, [4; 32])].into(), ..Walk::default() });
        assert!(collect(&OpenedRoot { resolved: false, ..opened }, &listed).is_none(), "its history can still publish a covered root");
        let unpublished = Walk::from(collect(&OpenedRoot { published: false, ..opened }, &listed).unwrap());
        assert_eq!(unpublished, Walk::default(), "every root of its own is still to come");
    }

    #[test]
    fn only_a_resolved_published_head_needs_the_retained_roots() {
        assert!(!needs_listing(false, false));
        assert!(!needs_listing(false, true));
        assert!(!needs_listing(true, false));
        assert!(needs_listing(true, true));
    }

    #[test]
    fn a_receipt_asks_the_roots_of_both_readings_and_every_failed_audit() {
        assert!(ask_first(&[true, false]).is_none(), "a published root whose job still runs is pending and unjudged");
        let later = |reached, judged: &[bool]| ask_first(&[true]).map(|first| first.finish(reached, judged));
        assert!(matches!(later(false, &[]), Some(LaterReading::Judged)));
        assert!(matches!(later(false, &[true, true]), Some(LaterReading::Judged)));
        assert!(matches!(later(false, &[true, false]), Some(LaterReading::Unjudged)));
        assert!(matches!(later(true, &[true]), Some(LaterReading::Unaudited)));
        assert!(matches!(later(true, &[false]), Some(LaterReading::Unaudited)));
    }

    #[test]
    fn a_pass_is_due_for_a_later_root_and_for_each_root_that_no_audit_judged() {
        assert!(pass_due(None, 9, &[]));
        assert!(pass_due(Some(8), 9, &[]));
        assert!(!pass_due(Some(9), 9, &[]));
        assert!(pass_due(Some(9), 9, &[true, false]), "a pending root above the newest covered one was never judged");
        assert!(!pass_due(Some(9), 9, &[true, true]));
    }

    #[test]
    fn a_walk_tells_of_later_roots_up_to_the_first_owed_one_it_did_not_know() {
        let owed = [OwedRoot { at: 9, known: true }, OwedRoot { at: 12, known: false }];
        assert!(tells_later(&[], 20));
        assert!(tells_later(&owed, 11));
        assert!(!tells_later(&owed, 12));
        assert!(!tells_later(&owed, 20), "a later root names the files of the owed one");
    }

    #[test]
    fn a_missed_debt_blocks_inference_but_does_not_cancel_direct_evidence() {
        let owed = [OwedRoot { at: 9, known: false }, OwedRoot { at: 5, known: true }];
        assert!(proves_birth(&owed, Some(7), false, 8));
        assert!(!proves_birth(&owed, Some(7), false, 9));
        assert!(!proves_birth(&owed, None, false, 10));
        assert!(proves_birth(&owed, Some(9), true, 9));
        assert!(!proves_birth(&[], Some(9), false, 9));
    }

    #[test]
    fn only_a_proven_or_later_root_starts_clean() {
        assert!(!starts_clean(false, None, true, 9), "nothing is proved of a database no pass walked");
        assert!(starts_clean(true, Some(7), false, 8));
        assert!(starts_clean(true, Some(7), true, 3));
        assert!(!starts_clean(true, Some(7), false, 7), "another root at the same position can be the one it replaced");
        assert!(!starts_clean(true, Some(7), false, 3), "a root released before the walk was never read");
        assert!(starts_clean(true, None, false, 1), "it had published nothing, so every root of its own is later");
    }
}

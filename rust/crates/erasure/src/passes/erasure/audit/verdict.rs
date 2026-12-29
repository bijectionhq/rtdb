//! What the audit of an erase found, and how much it may still read.
//!
//! An erase counts as complete only once an audit passed. An audit that found nothing passes only if it read everything.
//!
//! Verus area `audit_verdict`.
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// What the audit after an erase pass (IDEAL §6.2 "Audit") found still read by the issuer or a descendant. Each
/// retained root is walked as its database reads it, through its successors, and every file of an erased table it
/// reaches is read: the data pages its page index routes a subject to, and every document of each search run it
/// carries. Each original file only the subtree reads is read as stored too, page by page, so a page holding an erased
/// version that still opens fails the audit, and so does the metadata or a derived file of one the issuer's erases
/// patched. No file summary or locator is trusted to find what a file holds; a derived file the erase's footprint
/// reaches whose build was planned before the erase fails the audit while a database reads it, whatever it holds. The
/// erase counts as complete only once the audit passes.
///
/// A punctured page opens for nobody, so the audit takes it for clean and cannot tell a page that a reader outside the
/// subtree still needed. It proves nothing about databases that a version before 228de0ecb8 erased in.
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Clone, Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub struct EraseAudit {
    /// Data files read whose pages hold a version at or below `t_e` of an erased iid.
    pub data_files: usize,
    /// Derived files planned before this erase that remain in a reader's view or still open after the view hides them.
    pub held_artefacts: usize,
    /// Objects of an original whose metadata an erase of the issuer's replaced, which still open where no root outside
    /// the subtree reaches them: the file's metadata and derived files, built over the rows its patches erased.
    pub replaced_objects: usize,
    /// Sketch pages that still open and may hold an erased value, which no root outside the subtree names.
    pub sketch_pages: usize,
    /// Index sections a database of the subtree reads beside a file that still hold an entry or retraction naming an
    /// erased version, a version whose row holds no image in the same view, or one that no retained root shows.
    pub index_sections: usize,
    /// Files of an erased table whose catalog record, which no puncture reaches, carries bytes a value derives outside
    /// the file's sealed units: valid-time bounds finer than the catalog's grain, or a search record naming more than its
    /// root's position or finer lifespan sections.
    pub value_bearing_records: usize,
    /// Files the issuer reads that hold a row of a closed unit which no entry of its ledgers names. The unit index missed the
    /// row, so no pass takes it, and a further pass finds it again.
    pub unnamed_files: usize,
    /// Whether the audit left something unread: the pass's page budget ran out before every object that it had to read, or the
    /// units of a row cannot be read.
    pub unfinished: bool,
}

#[cfg(verus_keep_ghost)]
verus! {

// lean-link: erase_review = RTDB.Erase.Review.AuditPassed
pub open spec fn passed_spec(
    files: usize, held: usize, replaced: usize, sketches: usize, sections: usize, records: usize, unnamed: usize, unfinished: bool,
) -> bool {
    files == 0 && held == 0 && replaced == 0 && sketches == 0
        && sections == 0 && records == 0 && unnamed == 0 && !unfinished
}

impl EraseAudit {
    /// Some object that a reader still reaches holds what the erase removed.
    pub open spec fn found_something(self) -> bool {
        self.data_files > 0 || self.held_artefacts > 0 || self.replaced_objects > 0 || self.sketch_pages > 0
            || self.index_sections > 0 || self.value_bearing_records > 0 || self.unnamed_files > 0
    }
}

}

#[cfg_attr(verus_keep_ghost, verus_verify)]
impl Default for EraseAudit {
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures !out.found_something(), !out.unfinished))]
    fn default() -> Self {
        Self {
            data_files: 0, held_artefacts: 0, replaced_objects: 0, sketch_pages: 0,
            index_sections: 0, value_bearing_records: 0, unnamed_files: 0, unfinished: false,
        }
    }
}

#[cfg_attr(verus_keep_ghost, verus_verify)]
impl EraseAudit {
    /// Whether the audit read every object it had to and found nothing.
    #[cfg_attr(verus_keep_ghost, verus_spec(out =>
        ensures
            out == (!self.found_something() && !self.unfinished),
            out == passed_spec(self.data_files, self.held_artefacts, self.replaced_objects, self.sketch_pages,
                self.index_sections, self.value_bearing_records, self.unnamed_files, self.unfinished),
    ))]
    pub fn passed(&self) -> bool { !self.failed() && !self.unfinished }

    /// Whether the audit found an erased version still reachable, rather than only running out of budget.
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == self.found_something()))]
    pub fn failed(&self) -> bool {
        self.data_files > 0 || self.held_artefacts > 0 || self.replaced_objects > 0 || self.sketch_pages > 0
            || self.index_sections > 0 || self.value_bearing_records > 0 || self.unnamed_files > 0
    }
}

/// The pages that one pass may still read.
pub(super) struct Budget {
    pub(super) remaining: usize,
    /// An object was left unread because the budget was spent, or a row because its units cannot be read.
    pub(super) unfinished: bool,
}

#[cfg_attr(verus_keep_ghost, verus_verify)]
impl Budget {
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out.remaining == pages && !out.unfinished))]
    pub(super) fn of(pages: usize) -> Self { Self { remaining: pages, unfinished: false } }

    /// Whether budget is left to read another object; where none is, the pass is unfinished.
    #[cfg_attr(verus_keep_ghost, verus_spec(out =>
        ensures
            out == (old(self).remaining > 0),
            final(self).remaining == old(self).remaining,
            final(self).unfinished == (old(self).unfinished || !out),
    ))]
    pub(super) fn admit(&mut self) -> bool {
        if self.remaining == 0 { self.unfinished = true; }
        self.remaining > 0
    }

    /// Takes the pages of an object that was read. Each object costs one at least, so a pass ends.
    #[cfg_attr(verus_keep_ghost, verus_spec(
        ensures
            final(self).unfinished == old(self).unfinished,
            final(self).remaining <= old(self).remaining,
            old(self).remaining > 0 ==> final(self).remaining < old(self).remaining,
            pages < old(self).remaining ==> final(self).remaining == old(self).remaining - (if pages > 0 { pages as int } else { 1 }),
            pages >= old(self).remaining ==> final(self).remaining == 0,
    ))]
    pub(super) fn spend(&mut self, pages: usize) {
        let pages = if pages > 0 { pages } else { 1 };
        self.remaining = if pages < self.remaining { self.remaining - pages } else { 0 };
    }

    /// An admitted object can still contain unreadable units. Further reads cannot discharge that debt.
    #[cfg_attr(verus_keep_ghost, verus_spec(
        ensures
            final(self).unfinished,
            final(self).remaining == (if pages >= old(self).remaining { 0 }
                else { old(self).remaining - (if pages > 0 { pages as int } else { 1 }) }),
    ))]
    pub(super) fn leave_unread(&mut self, pages: usize) {
        self.spend(pages);
        self.unfinished = true;
    }

    /// Completing the walk preserves every finding and cannot discharge an earlier unread object.
    #[cfg_attr(verus_keep_ghost, verus_spec(out =>
        ensures
            out.unfinished == (self.unfinished || audit.unfinished),
            out.data_files == audit.data_files,
            out.held_artefacts == audit.held_artefacts,
            out.replaced_objects == audit.replaced_objects,
            out.sketch_pages == audit.sketch_pages,
            out.index_sections == audit.index_sections,
            out.value_bearing_records == audit.value_bearing_records,
            out.unnamed_files == audit.unnamed_files,
    ))]
    pub(super) fn conclude(&self, mut audit: EraseAudit) -> EraseAudit {
        audit.unfinished = audit.unfinished || self.unfinished;
        audit
    }
}

#[cfg(all(test, not(verus_keep_ghost)))]
mod tests {
    use super::*;

    #[test]
    fn unreadable_units_survive_further_reads_even_with_pages_to_spare() {
        for (pages, left) in [(0, 3), (2, 2), (4, 0), (usize::MAX, 0)] {
            let mut budget = Budget::of(4);
            assert!(budget.admit());
            budget.leave_unread(pages);
            assert_eq!(budget.remaining, left);
            assert_eq!(budget.admit(), left > 0);
            budget.spend(1);
            let audit = budget.conclude(EraseAudit::default());
            assert!(!audit.passed());
            assert!(!audit.failed());
        }
    }

    #[test]
    fn finishing_a_walk_keeps_every_finding_and_prior_incompleteness() {
        let findings = EraseAudit {
            data_files: 1, held_artefacts: 2, replaced_objects: 3, sketch_pages: 4, index_sections: 5,
            value_bearing_records: 6, unnamed_files: 7, unfinished: false,
        };
        let mut budget = Budget::of(1);
        assert_eq!(budget.conclude(findings.clone()), findings);
        assert!(budget.admit());
        budget.spend(1);
        assert!(budget.conclude(EraseAudit::default()).passed());
        assert!(!budget.admit());
        let partial = budget.conclude(findings.clone());
        assert_eq!(partial, EraseAudit { unfinished: true, ..findings });
        assert!(partial.failed());
        assert_eq!(Budget::of(1).conclude(partial.clone()), partial);
    }
}

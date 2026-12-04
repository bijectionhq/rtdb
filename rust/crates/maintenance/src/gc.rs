use rtdb_types::{Anomaly, TableRef};
use std::time::Duration;

pub trait CollectionObserver: Send + Sync {
    fn table_failed(&self, table: Option<&TableRef>, error: &Anomaly);
    /// The time taken to delete one collected object, as XTDB's `xtdb.gc.tries.delete.timer`.
    fn trie_deleted(&self, _elapsed: Duration) {}
}

/// Process-wide counts of the erasure incidents storage raises, which `CollectionMetrics` exports.
/// Writer incidents the node pages on, exported by [`crate::CollectionMetrics`].
pub mod writer_incidents {
    use std::sync::atomic::{AtomicU64, Ordering};

    /// Appends a keeper answered as equivocation (Logkeeper's `Refusal::Equivocated` or `UnknownCause::Equivocated`).
    pub const WRITER_EQUIVOCATED_TOTAL: &str = "rtdb_writer_equivocated_total";

    static WRITER_EQUIVOCATED: AtomicU64 = AtomicU64::new(0);

    pub fn writer_equivocated() -> u64 { WRITER_EQUIVOCATED.load(Ordering::Relaxed) }
    pub fn record_writer_equivocated() { WRITER_EQUIVOCATED.fetch_add(1, Ordering::Relaxed); }

    /// Records past a suspension's fence that commit more than erasure, which no write path admits.
    pub const SUSPENSION_NON_ERASE_RECORD_TOTAL: &str = "rtdb_suspension_non_erase_record_total";

    static SUSPENSION_NON_ERASE_RECORD: AtomicU64 = AtomicU64::new(0);

    pub fn suspension_non_erase_record() -> u64 { SUSPENSION_NON_ERASE_RECORD.load(Ordering::Relaxed) }
    pub fn record_suspension_non_erase_record() { SUSPENSION_NON_ERASE_RECORD.fetch_add(1, Ordering::Relaxed); }
}

pub mod erasure_incidents {
    use std::sync::atomic::{AtomicU64, Ordering};

    /// Erase jobs whose punctures landed after `erase_by − L_KEY`.
    pub const PUNCTURE_LATE_TOTAL: &str = "rtdb_erasure_puncture_late_total";
    /// Files an erase condemned that a live database still reached past the erase's `erase_by`.
    pub const REACHED_PAST_DEADLINE_TOTAL: &str = "rtdb_erasure_reached_past_deadline_total";
    /// Files an erase job refused to rewrite because a page of theirs was punctured with no successor.
    pub const LOST_PAGE_TOTAL: &str = "rtdb_erasure_lost_page_total";
    /// Objects an erase job or its audit reached stored unsealed, which no puncture can make unreadable.
    pub const UNSEALED_TOTAL: &str = "rtdb_erasure_unsealed_total";
    /// Erase job passes refused because the erase's issuer, disposed, has no root to scope its replacements by while a
    /// descendant or an unborn fork still reads its files.
    pub const ISSUER_UNRESOLVED_TOTAL: &str = "rtdb_erasure_issuer_unresolved_total";
    /// Disposals still deferred, within the margin of a predicate erase's deadline, for want of the disposed database's
    /// resolution of the predicate.
    pub const DISPOSAL_UNRESOLVED_TOTAL: &str = "rtdb_erasure_disposal_unresolved_total";
    /// Erase passes that, within the margin of the erase's deadline, lost every swap to another pass's successor.
    /// Disposals still deferred, within the margin of an owed custody key destroy's deadline, while their fork family
    /// owes the destroy.
    pub const DISPOSAL_AWAITS_DESTROY_TOTAL: &str = "rtdb_erasure_disposal_awaits_destroy_total";
    pub const PASS_CONTENDED_TOTAL: &str = "rtdb_erasure_pass_contended_total";
    /// Erase passes that failed, for any reason but a lost swap or another incident, within the margin of the deadline
    /// of an erase they still owed.
    pub const PASS_FAILED_NEAR_DEADLINE_TOTAL: &str = "rtdb_erasure_pass_failed_near_deadline_total";
    /// Dropped databases whose disposal was still unfinished within the margin of their drop's legal deadline.
    pub const DROP_UNREADABLE_LATE_TOTAL: &str = "rtdb_erasure_drop_unreadable_late_total";
    /// Segments of a suspended database still unread, so still undropped, within the margin of an open erase's deadline.
    pub const SUSPENDED_SEGMENT_UNREAD_TOTAL: &str = "rtdb_erasure_suspended_segment_unread_total";
    /// Reads refused because they had to resolve a predicate whose key was destroyed before their chain resolved it.
    pub const PREDICATE_SPENT_TOTAL: &str = "rtdb_erasure_predicate_spent_total";

    /// Landings of an erase job's punctures that no keeper witness could judge against `erase_by − L_KEY` when they
    /// landed; a later pass that gets a witness judges them.
    pub const PUNCTURE_UNJUDGED_TOTAL: &str = "rtdb_erasure_puncture_unjudged_total";

    static PUNCTURE_LATE: AtomicU64 = AtomicU64::new(0);
    static PUNCTURE_UNJUDGED: AtomicU64 = AtomicU64::new(0);
    static REACHED_PAST_DEADLINE: AtomicU64 = AtomicU64::new(0);
    static LOST_PAGE: AtomicU64 = AtomicU64::new(0);
    static UNSEALED: AtomicU64 = AtomicU64::new(0);
    static ISSUER_UNRESOLVED: AtomicU64 = AtomicU64::new(0);
    static DISPOSAL_UNRESOLVED: AtomicU64 = AtomicU64::new(0);
    static DISPOSAL_AWAITS_DESTROY: AtomicU64 = AtomicU64::new(0);
    static PASS_CONTENDED: AtomicU64 = AtomicU64::new(0);
    static PASS_FAILED_NEAR_DEADLINE: AtomicU64 = AtomicU64::new(0);
    static PREDICATE_SPENT: AtomicU64 = AtomicU64::new(0);
    static DROP_UNREADABLE_LATE: AtomicU64 = AtomicU64::new(0);
    static SUSPENDED_SEGMENT_UNREAD: AtomicU64 = AtomicU64::new(0);

    /// Every incident counter by the name `CollectionMetrics` exports it under.
    pub const COUNTERS: [(&str, fn() -> u64); 13] = [
        (PUNCTURE_LATE_TOTAL, puncture_late),
        (PUNCTURE_UNJUDGED_TOTAL, puncture_unjudged),
        (REACHED_PAST_DEADLINE_TOTAL, reached_past_deadline),
        (LOST_PAGE_TOTAL, lost_page),
        (UNSEALED_TOTAL, unsealed),
        (ISSUER_UNRESOLVED_TOTAL, issuer_unresolved),
        (DISPOSAL_UNRESOLVED_TOTAL, disposal_unresolved),
        (DISPOSAL_AWAITS_DESTROY_TOTAL, disposal_awaits_destroy),
        (PASS_CONTENDED_TOTAL, pass_contended),
        (PASS_FAILED_NEAR_DEADLINE_TOTAL, pass_failed_near_deadline),
        (PREDICATE_SPENT_TOTAL, predicate_spent),
        (DROP_UNREADABLE_LATE_TOTAL, drop_unreadable_late),
        (SUSPENDED_SEGMENT_UNREAD_TOTAL, suspended_segment_unread),
    ];

    pub fn suspended_segment_unread() -> u64 { SUSPENDED_SEGMENT_UNREAD.load(Ordering::Relaxed) }
    pub fn record_suspended_segment_unread() { SUSPENDED_SEGMENT_UNREAD.fetch_add(1, Ordering::Relaxed); }

    pub fn puncture_late() -> u64 { PUNCTURE_LATE.load(Ordering::Relaxed) }
    pub fn reached_past_deadline() -> u64 { REACHED_PAST_DEADLINE.load(Ordering::Relaxed) }
    pub fn record_puncture_late() { PUNCTURE_LATE.fetch_add(1, Ordering::Relaxed); }
    pub fn puncture_unjudged() -> u64 { PUNCTURE_UNJUDGED.load(Ordering::Relaxed) }
    pub fn record_puncture_unjudged() { PUNCTURE_UNJUDGED.fetch_add(1, Ordering::Relaxed); }
    pub fn record_reached_past_deadline() { REACHED_PAST_DEADLINE.fetch_add(1, Ordering::Relaxed); }
    pub fn lost_page() -> u64 { LOST_PAGE.load(Ordering::Relaxed) }
    pub fn record_lost_page() { LOST_PAGE.fetch_add(1, Ordering::Relaxed); }
    pub fn unsealed() -> u64 { UNSEALED.load(Ordering::Relaxed) }
    pub fn record_unsealed() { UNSEALED.fetch_add(1, Ordering::Relaxed); }
    pub fn issuer_unresolved() -> u64 { ISSUER_UNRESOLVED.load(Ordering::Relaxed) }
    pub fn record_issuer_unresolved() { ISSUER_UNRESOLVED.fetch_add(1, Ordering::Relaxed); }
    pub fn disposal_unresolved() -> u64 { DISPOSAL_UNRESOLVED.load(Ordering::Relaxed) }
    pub fn record_disposal_unresolved() { DISPOSAL_UNRESOLVED.fetch_add(1, Ordering::Relaxed); }
    pub fn disposal_awaits_destroy() -> u64 { DISPOSAL_AWAITS_DESTROY.load(Ordering::Relaxed) }
    pub fn record_disposal_awaits_destroy() { DISPOSAL_AWAITS_DESTROY.fetch_add(1, Ordering::Relaxed); }
    pub fn pass_contended() -> u64 { PASS_CONTENDED.load(Ordering::Relaxed) }
    pub fn record_pass_contended() { PASS_CONTENDED.fetch_add(1, Ordering::Relaxed); }
    pub fn pass_failed_near_deadline() -> u64 { PASS_FAILED_NEAR_DEADLINE.load(Ordering::Relaxed) }
    pub fn record_pass_failed_near_deadline() { PASS_FAILED_NEAR_DEADLINE.fetch_add(1, Ordering::Relaxed); }
    pub fn predicate_spent() -> u64 { PREDICATE_SPENT.load(Ordering::Relaxed) }
    pub fn record_predicate_spent() { PREDICATE_SPENT.fetch_add(1, Ordering::Relaxed); }
    pub fn drop_unreadable_late() -> u64 { DROP_UNREADABLE_LATE.load(Ordering::Relaxed) }
    pub fn record_drop_unreadable_late() { DROP_UNREADABLE_LATE.fetch_add(1, Ordering::Relaxed); }
}

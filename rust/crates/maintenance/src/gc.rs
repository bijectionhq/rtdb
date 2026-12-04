use rtdb_types::{Anomaly, TableRef};
use std::time::Duration;

pub trait CollectionObserver: Send + Sync {
    fn table_failed(&self, table: Option<&TableRef>, error: &Anomaly);
    /// The time taken to delete one collected object, as XTDB's `xtdb.gc.tries.delete.timer`.
    fn trie_deleted(&self, _elapsed: Duration) {}
}

/// Process-wide counts of the erasure incidents storage raises, which `rtdb-metrics` exports.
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
    /// Flushes whose drop of covered log segments an active hold delayed, each retried at the next flush.
    pub const SEGMENT_DROP_HELD_TOTAL: &str = "rtdb_erasure_segment_drop_held_total";
    /// Drops of covered log segments that went ahead under a hold past `W_max` or an erase's `erase_by − L_KEY`.
    pub const SEGMENT_DROP_FORCED_TOTAL: &str = "rtdb_erasure_segment_drop_forced_total";

    /// Landings of an erase job's punctures that no keeper witness could judge against `erase_by − L_KEY` when they
    /// landed; a later pass that gets a witness judges them.
    pub const PUNCTURE_UNJUDGED_TOTAL: &str = "rtdb_erasure_puncture_unjudged_total";

    static PUNCTURE_LATE: AtomicU64 = AtomicU64::new(0);
    static PUNCTURE_UNJUDGED: AtomicU64 = AtomicU64::new(0);
    static REACHED_PAST_DEADLINE: AtomicU64 = AtomicU64::new(0);
    static LOST_PAGE: AtomicU64 = AtomicU64::new(0);
    static UNSEALED: AtomicU64 = AtomicU64::new(0);
    static ISSUER_UNRESOLVED: AtomicU64 = AtomicU64::new(0);
    static SEGMENT_DROP_HELD: AtomicU64 = AtomicU64::new(0);
    static SEGMENT_DROP_FORCED: AtomicU64 = AtomicU64::new(0);

    /// Every incident counter by the name it is exported under, which `rtdb-metrics` exports each of.
    pub const COUNTERS: [(&str, fn() -> u64); 8] = [
        (PUNCTURE_LATE_TOTAL, puncture_late),
        (PUNCTURE_UNJUDGED_TOTAL, puncture_unjudged),
        (REACHED_PAST_DEADLINE_TOTAL, reached_past_deadline),
        (LOST_PAGE_TOTAL, lost_page),
        (UNSEALED_TOTAL, unsealed),
        (ISSUER_UNRESOLVED_TOTAL, issuer_unresolved),
        (SEGMENT_DROP_HELD_TOTAL, segment_drop_held),
        (SEGMENT_DROP_FORCED_TOTAL, segment_drop_forced),
    ];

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
    pub fn segment_drop_held() -> u64 { SEGMENT_DROP_HELD.load(Ordering::Relaxed) }
    pub fn record_segment_drop_held() { SEGMENT_DROP_HELD.fetch_add(1, Ordering::Relaxed); }
    pub fn segment_drop_forced() -> u64 { SEGMENT_DROP_FORCED.load(Ordering::Relaxed) }
    pub fn record_segment_drop_forced() { SEGMENT_DROP_FORCED.fetch_add(1, Ordering::Relaxed); }
}

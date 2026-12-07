//! Collection, erasure-incident, and writer-incident observation port (`ReclaimObserver`, `ReclaimIncidents`).
//!
//! Process roots and domain storage instances own [`ReclaimIncidents`] or inject a concrete
//! [`ReclaimObserver`]; library crates emit events through this Foundation port without owning
//! process-wide statics of their own.

use std::sync::atomic::{AtomicU64, Ordering};
use std::time::Duration;

use rtdb_value::{error::Anomaly, id::TableRef};

pub trait CollectionObserver: Send + Sync {
    fn table_failed(&self, table: Option<&TableRef>, error: &Anomaly);
    /// The time taken to delete one collected object.
    fn trie_deleted(&self, _elapsed: Duration) {}
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum ErasureIncidentKind {
    PunctureLate,
    PunctureUnjudged,
    ReachedPastDeadline,
    LostPage,
    Unsealed,
    IssuerUnresolved,
    DisposalUnresolved,
    PassContended,
    PassFailedNearDeadline,
    PredicateSpent,
    DropUnreadableLate,
    SuspendedSegmentUnread,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum WriterIncidentKind {
    WriterEquivocated,
    SuspensionNonEraseRecord,
}

/// Root-injected observer for collection, erasure incidents, and writer incidents.
pub trait ReclaimObserver: Send + Sync {
    fn table_failed(&self, _table: Option<&TableRef>, _error: &Anomaly) {}
    fn trie_deleted(&self, _elapsed: Duration) {}
    fn erasure_incident(&self, _kind: ErasureIncidentKind) {}
    fn writer_incident(&self, _kind: WriterIncidentKind) {}
}

pub struct NullReclaimObserver;

impl ReclaimObserver for NullReclaimObserver {}

pub mod writer_incidents {
    /// Appends a keeper answered as equivocation (Logkeeper's `Refusal::Equivocated` or `UnknownCause::Equivocated`).
    pub const WRITER_EQUIVOCATED_TOTAL: &str = "rtdb_writer_equivocated_total";
    /// Records past a suspension's fence that commit more than erasure, which no write path admits.
    pub const SUSPENSION_NON_ERASE_RECORD_TOTAL: &str = "rtdb_suspension_non_erase_record_total";
}

pub mod erasure_incidents {
    /// Erase jobs whose punctures landed after `erase_by - L_KEY`.
    pub const PUNCTURE_LATE_TOTAL: &str = "rtdb_erasure_puncture_late_total";
    /// Landings of an erase job's punctures that no keeper witness could judge against `erase_by - L_KEY` when they landed.
    pub const PUNCTURE_UNJUDGED_TOTAL: &str = "rtdb_erasure_puncture_unjudged_total";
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
    pub const PASS_CONTENDED_TOTAL: &str = "rtdb_erasure_pass_contended_total";
    /// Erase passes that failed, for any reason but a lost swap or another incident, within the margin of the deadline
    /// of an erase they still owed.
    pub const PASS_FAILED_NEAR_DEADLINE_TOTAL: &str = "rtdb_erasure_pass_failed_near_deadline_total";
    /// Reads refused because they had to resolve a predicate whose key was destroyed before their chain resolved it.
    pub const PREDICATE_SPENT_TOTAL: &str = "rtdb_erasure_predicate_spent_total";
    /// Dropped databases whose disposal was still unfinished within the margin of their drop's legal deadline.
    pub const DROP_UNREADABLE_LATE_TOTAL: &str = "rtdb_erasure_drop_unreadable_late_total";
    /// Segments of a suspended database still unread, so still undropped, within the margin of an open erase's deadline.
    pub const SUSPENDED_SEGMENT_UNREAD_TOTAL: &str = "rtdb_erasure_suspended_segment_unread_total";
}

/// Owner-held counters for writer and erasure incidents (no process-wide statics).
#[derive(Debug, Default)]
pub struct ReclaimIncidents {
    writer_equivocated: AtomicU64,
    suspension_non_erase_record: AtomicU64,
    puncture_late: AtomicU64,
    puncture_unjudged: AtomicU64,
    reached_past_deadline: AtomicU64,
    lost_page: AtomicU64,
    unsealed: AtomicU64,
    issuer_unresolved: AtomicU64,
    disposal_unresolved: AtomicU64,
    pass_contended: AtomicU64,
    pass_failed_near_deadline: AtomicU64,
    predicate_spent: AtomicU64,
    drop_unreadable_late: AtomicU64,
    suspended_segment_unread: AtomicU64,
}

impl ReclaimIncidents {
    pub fn new() -> Self {
        Self::default()
    }

    pub fn writer_equivocated(&self) -> u64 { self.writer_equivocated.load(Ordering::Relaxed) }
    pub fn record_writer_equivocated(&self) { self.writer_equivocated.fetch_add(1, Ordering::Relaxed); }

    pub fn suspension_non_erase_record(&self) -> u64 { self.suspension_non_erase_record.load(Ordering::Relaxed) }
    pub fn record_suspension_non_erase_record(&self) { self.suspension_non_erase_record.fetch_add(1, Ordering::Relaxed); }

    pub fn puncture_late(&self) -> u64 { self.puncture_late.load(Ordering::Relaxed) }
    pub fn record_puncture_late(&self) { self.puncture_late.fetch_add(1, Ordering::Relaxed); }

    pub fn puncture_unjudged(&self) -> u64 { self.puncture_unjudged.load(Ordering::Relaxed) }
    pub fn record_puncture_unjudged(&self) { self.puncture_unjudged.fetch_add(1, Ordering::Relaxed); }

    pub fn reached_past_deadline(&self) -> u64 { self.reached_past_deadline.load(Ordering::Relaxed) }
    pub fn record_reached_past_deadline(&self) { self.reached_past_deadline.fetch_add(1, Ordering::Relaxed); }

    pub fn lost_page(&self) -> u64 { self.lost_page.load(Ordering::Relaxed) }
    pub fn record_lost_page(&self) { self.lost_page.fetch_add(1, Ordering::Relaxed); }

    pub fn unsealed(&self) -> u64 { self.unsealed.load(Ordering::Relaxed) }
    pub fn record_unsealed(&self) { self.unsealed.fetch_add(1, Ordering::Relaxed); }

    pub fn issuer_unresolved(&self) -> u64 { self.issuer_unresolved.load(Ordering::Relaxed) }
    pub fn record_issuer_unresolved(&self) { self.issuer_unresolved.fetch_add(1, Ordering::Relaxed); }

    pub fn disposal_unresolved(&self) -> u64 { self.disposal_unresolved.load(Ordering::Relaxed) }
    pub fn record_disposal_unresolved(&self) { self.disposal_unresolved.fetch_add(1, Ordering::Relaxed); }

    pub fn pass_contended(&self) -> u64 { self.pass_contended.load(Ordering::Relaxed) }
    pub fn record_pass_contended(&self) { self.pass_contended.fetch_add(1, Ordering::Relaxed); }

    pub fn pass_failed_near_deadline(&self) -> u64 { self.pass_failed_near_deadline.load(Ordering::Relaxed) }
    pub fn record_pass_failed_near_deadline(&self) { self.pass_failed_near_deadline.fetch_add(1, Ordering::Relaxed); }

    pub fn predicate_spent(&self) -> u64 { self.predicate_spent.load(Ordering::Relaxed) }
    pub fn record_predicate_spent(&self) { self.predicate_spent.fetch_add(1, Ordering::Relaxed); }

    pub fn drop_unreadable_late(&self) -> u64 { self.drop_unreadable_late.load(Ordering::Relaxed) }
    pub fn record_drop_unreadable_late(&self) { self.drop_unreadable_late.fetch_add(1, Ordering::Relaxed); }

    pub fn suspended_segment_unread(&self) -> u64 { self.suspended_segment_unread.load(Ordering::Relaxed) }
    pub fn record_suspended_segment_unread(&self) { self.suspended_segment_unread.fetch_add(1, Ordering::Relaxed); }

    pub fn erasure_counts(&self) -> [(&'static str, u64); 12] {
        [
            (erasure_incidents::PUNCTURE_LATE_TOTAL, self.puncture_late()),
            (erasure_incidents::PUNCTURE_UNJUDGED_TOTAL, self.puncture_unjudged()),
            (erasure_incidents::REACHED_PAST_DEADLINE_TOTAL, self.reached_past_deadline()),
            (erasure_incidents::LOST_PAGE_TOTAL, self.lost_page()),
            (erasure_incidents::UNSEALED_TOTAL, self.unsealed()),
            (erasure_incidents::ISSUER_UNRESOLVED_TOTAL, self.issuer_unresolved()),
            (erasure_incidents::DISPOSAL_UNRESOLVED_TOTAL, self.disposal_unresolved()),
            (erasure_incidents::PASS_CONTENDED_TOTAL, self.pass_contended()),
            (erasure_incidents::PASS_FAILED_NEAR_DEADLINE_TOTAL, self.pass_failed_near_deadline()),
            (erasure_incidents::PREDICATE_SPENT_TOTAL, self.predicate_spent()),
            (erasure_incidents::DROP_UNREADABLE_LATE_TOTAL, self.drop_unreadable_late()),
            (erasure_incidents::SUSPENDED_SEGMENT_UNREAD_TOTAL, self.suspended_segment_unread()),
        ]
    }
}

impl ReclaimObserver for ReclaimIncidents {
    fn erasure_incident(&self, kind: ErasureIncidentKind) {
        match kind {
            ErasureIncidentKind::PunctureLate => self.record_puncture_late(),
            ErasureIncidentKind::PunctureUnjudged => self.record_puncture_unjudged(),
            ErasureIncidentKind::ReachedPastDeadline => self.record_reached_past_deadline(),
            ErasureIncidentKind::LostPage => self.record_lost_page(),
            ErasureIncidentKind::Unsealed => self.record_unsealed(),
            ErasureIncidentKind::IssuerUnresolved => self.record_issuer_unresolved(),
            ErasureIncidentKind::DisposalUnresolved => self.record_disposal_unresolved(),
            ErasureIncidentKind::PassContended => self.record_pass_contended(),
            ErasureIncidentKind::PassFailedNearDeadline => self.record_pass_failed_near_deadline(),
            ErasureIncidentKind::PredicateSpent => self.record_predicate_spent(),
            ErasureIncidentKind::DropUnreadableLate => self.record_drop_unreadable_late(),
            ErasureIncidentKind::SuspendedSegmentUnread => self.record_suspended_segment_unread(),
        }
    }

    fn writer_incident(&self, kind: WriterIncidentKind) {
        match kind {
            WriterIncidentKind::WriterEquivocated => self.record_writer_equivocated(),
            WriterIncidentKind::SuspensionNonEraseRecord => self.record_suspension_non_erase_record(),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn reclaim_incidents_are_isolated_per_instance() {
        let first = ReclaimIncidents::new();
        let second = ReclaimIncidents::new();

        first.record_unsealed();
        first.record_writer_equivocated();
        first.erasure_incident(ErasureIncidentKind::PredicateSpent);
        first.writer_incident(WriterIncidentKind::SuspensionNonEraseRecord);

        assert_eq!(first.unsealed(), 1);
        assert_eq!(first.writer_equivocated(), 1);
        assert_eq!(first.predicate_spent(), 1);
        assert_eq!(first.suspension_non_erase_record(), 1);

        assert_eq!(second.unsealed(), 0);
        assert_eq!(second.writer_equivocated(), 0);
        assert_eq!(second.predicate_spent(), 0);
        assert_eq!(second.suspension_non_erase_record(), 0);
    }
}

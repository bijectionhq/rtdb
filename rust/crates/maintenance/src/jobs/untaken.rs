//! How often no worker of a pool took a job.

#[path = "untaken_step.rs"]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod untaken_step;

use std::sync::atomic::{AtomicU64, Ordering};

use super::JobKind;
use untaken_step::Bucket;

/// The jobs that no worker took, by kind, one count for each job at each pass. Every worker of the pool was away or
/// unavailable, so nothing was built, and the next pass plans the job again.
#[derive(Default)]
pub struct UntakenJobs {
    compaction: AtomicU64,
    artefact: AtomicU64,
    sections: AtomicU64,
    cold_offload: AtomicU64,
    cold_sections: AtomicU64,
    cold_erasure: AtomicU64,
}

impl UntakenJobs {
    pub(super) fn count(&self, job: &JobKind) {
        let kind = match job {
            JobKind::Compaction { .. } => Bucket::Compaction,
            JobKind::Artefact { .. } => Bucket::Artefact,
            JobKind::Sections { .. } => Bucket::Sections,
            JobKind::ColdOffload { .. } => Bucket::ColdOffload,
            JobKind::ColdSections { .. } => Bucket::ColdSections,
            JobKind::ColdErasure { .. } => Bucket::ColdErasure,
        };
        self.counter(kind).fetch_add(1, Ordering::Relaxed);
    }

    fn counter(&self, kind: Bucket) -> &AtomicU64 {
        untaken_step::counter(
            kind, (&self.compaction, &self.artefact, &self.sections),
            (&self.cold_offload, &self.cold_sections, &self.cold_erasure),
        )
    }

    /// Each kind of job with its count, always in this order.
    pub fn totals(&self) -> [(&'static str, u64); 6] {
        untaken_step::report_order().map(|kind| {
            untaken_step::reading(kind, self.counter(kind).load(Ordering::Relaxed))
        })
    }
}

#[cfg(test)]
mod tests {
    use super::{Ordering, UntakenJobs};

    #[test]
    fn every_reading_keeps_its_label_and_position() {
        let jobs = UntakenJobs::default();
        jobs.compaction.store(1, Ordering::Relaxed);
        jobs.artefact.store(2, Ordering::Relaxed);
        jobs.sections.store(3, Ordering::Relaxed);
        jobs.cold_offload.store(4, Ordering::Relaxed);
        jobs.cold_sections.store(5, Ordering::Relaxed);
        jobs.cold_erasure.store(6, Ordering::Relaxed);
        assert_eq!(jobs.totals(), [
            ("compaction", 1), ("artefact", 2), ("sections", 3),
            ("cold_offload", 4), ("cold_sections", 5), ("cold_erasure", 6),
        ]);
    }
}

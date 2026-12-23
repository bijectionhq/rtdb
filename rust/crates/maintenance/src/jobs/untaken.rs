//! How often no worker of a pool took a job.

use std::sync::atomic::{AtomicU64, Ordering};

use super::JobKind;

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
        let count = match job {
            JobKind::Compaction { .. } => &self.compaction,
            JobKind::Artefact { .. } => &self.artefact,
            JobKind::Sections { .. } => &self.sections,
            JobKind::ColdOffload { .. } => &self.cold_offload,
            JobKind::ColdSections { .. } => &self.cold_sections,
            JobKind::ColdErasure { .. } => &self.cold_erasure,
        };
        count.fetch_add(1, Ordering::Relaxed);
    }

    /// Each kind of job with its count, always in this order.
    pub fn totals(&self) -> [(&'static str, u64); 6] {
        [
            ("compaction", &self.compaction), ("artefact", &self.artefact), ("sections", &self.sections),
            ("cold_offload", &self.cold_offload), ("cold_sections", &self.cold_sections), ("cold_erasure", &self.cold_erasure),
        ].map(|(kind, count)| (kind, count.load(Ordering::Relaxed)))
    }
}

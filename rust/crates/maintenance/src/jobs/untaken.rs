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
        for kind in hot_bucket(job).into_iter().chain(cold_bucket(job)) {
            self.counter(kind).fetch_add(1, Ordering::Relaxed);
        }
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

/// The bucket of a job of the hot catalog. Any other has one in [`cold_bucket`].
fn hot_bucket(job: &JobKind) -> Option<Bucket> {
    match job {
        JobKind::Compaction { .. } => Some(Bucket::Compaction),
        JobKind::Artefact { .. } => Some(Bucket::Artefact),
        JobKind::Sections { .. } => Some(Bucket::Sections),
        JobKind::ColdOffload { .. } | JobKind::ColdSections { .. } | JobKind::ColdErasure { .. } => None,
    }
}

/// The bucket of a job of the cold tier. Any other has one in [`hot_bucket`].
fn cold_bucket(job: &JobKind) -> Option<Bucket> {
    match job {
        JobKind::ColdOffload { .. } => Some(Bucket::ColdOffload),
        JobKind::ColdSections { .. } => Some(Bucket::ColdSections),
        JobKind::ColdErasure { .. } => Some(Bucket::ColdErasure),
        JobKind::Compaction { .. } | JobKind::Artefact { .. } | JobKind::Sections { .. } => None,
    }
}

#[cfg(test)]
mod tests {
    use rtdb_index::section::SectionKey;
    use rtdb_storage_encoding::id::TableRef;

    use super::{JobKind, Ordering, UntakenJobs};

    #[test]
    fn each_job_is_counted_once_under_its_own_kind() {
        let (table, manifest) = (TableRef::new("public", "docs"), String::new());
        let key = SectionKey { table: table.clone(), identity: [0; 32], generation: 0 };
        let jobs = [
            JobKind::Compaction { table: table.clone(), output: String::new() },
            JobKind::Artefact { table: table.clone(), kind: String::new(), generation: None, tries: Vec::new(), repair: false },
            JobKind::Sections { key: key.clone(), trie: String::new() },
            JobKind::ColdOffload { table: table.clone() },
            JobKind::ColdSections { key, manifest: manifest.clone() },
            JobKind::ColdErasure { table, manifest },
        ];
        for (place, job) in jobs.iter().enumerate() {
            let untaken = UntakenJobs::default();
            untaken.count(job);
            let counts = untaken.totals().map(|(_, count)| count);
            assert_eq!(counts, std::array::from_fn(|at| u64::from(at == place)), "{job:?}");
        }
    }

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

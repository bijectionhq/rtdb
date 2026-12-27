//! Operational incident metrics emitted by writer.

use rtdb_value::error::Code;

/// Appends a keeper answered as equivocation (Logkeeper's `Refusal::Equivocated` or `UnknownCause::Equivocated`).
pub const WRITER_EQUIVOCATED_TOTAL: &str = "rtdb_writer_equivocated_total";
/// Beacons refused because two signed votes name two histories of one segment, once for each attempt to seal or to open one. The
/// writer stays. Both votes are stored at `lineage/<database>/split-history/<segment>-<position>`.
pub const LOG_HISTORY_SPLIT_TOTAL: &str = "rtdb_log_history_split_total";
/// Records past a suspension's fence that commit more than erasure, which no write path admits.
pub const SUSPENSION_NON_ERASE_RECORD_TOTAL: &str = "rtdb_suspension_non_erase_record_total";
/// Roots or flushes of a suspended database that keep a turn that lapsed, whose footprint can name an erased key. The purge of
/// a later erase waits until an operator resumes the database.
pub const SUSPENSION_LAPSE_LEFT_TOTAL: &str = "rtdb_suspension_lapse_left_total";

/// A boundary root that did not publish, pinning the sealed segments below it and their keys (retire-root Q5).
pub const BOUNDARY_ROOT_PENDING_TOTAL: &str = "rtdb_boundary_root_pending_total";

/// Replies to an erase, first or retried, that came too late to certify its in-flight bound. The erase stands.
pub const ERASE_ACKNOWLEDGED_LATE_TOTAL: &str = "rtdb_erase_acknowledged_late_total";

/// Findings of a lost masking mark by the writer that owns the database: one for each mark it puts back, and one for each
/// writer that could not say how far the lost mark had come. The stored incident (`lineage/<database>/lost-mark`) says which.
pub const MASKING_MARK_LOST_TOTAL: &str = "rtdb_masking_mark_lost_total";

/// Writers that opened a database whose head names an erase while its erase ledger reads as one that never erased. A
/// descendant can show the erased rows, and nothing refuses. Collection goes on telling it
/// (`rtdb_erasure_ledger_silent_total`), because one writer can stay for long and a parked database has none.
pub const ERASE_LEDGER_SILENT_TOTAL: &str = "rtdb_erase_ledger_silent_total";

/// Attempts to publish a committed erase that its own ledger refused: its stored entry or a page of it is lost, damaged or
/// says something else than the record. No writer opens the database until an operator ends it.
pub const OWED_ERASE_REFUSED_TOTAL: &str = "rtdb_owed_erase_refused_total";

/// Reads that found the ledgers of a database above half of what new erases may fill, or above the memory the node has left:
/// one for each time the ledgers grew there, and one for each new writer. Reads and erases still pass.
pub const ERASE_LEDGER_FILLING_TOTAL: &str = "rtdb_erase_ledger_filling_total";

/// Erases refused before they were recorded, because the ledgers would take more than `domainStorage.eraseLedgerBytes`.
/// Nothing was erased, and the legal duty to erase stands.
pub const ERASE_LEDGER_FULL_TOTAL: &str = "rtdb_erase_ledger_full_total";

/// Erases refused before they were recorded, because the history of what they name is longer than one erase may read at once.
/// Nothing was erased, and the legal duty to erase stands.
pub const ERASE_HISTORY_TOO_LONG_TOTAL: &str = "rtdb_erase_history_too_long_total";

/// Erases refused before they were recorded, because a page of a file that they go through is larger than one erase may hold.
/// Nothing was erased, and the legal duty to erase stands.
pub const ERASE_PAGE_TOO_LARGE_TOTAL: &str = "rtdb_erase_page_too_large_total";

/// Attempts to name the rows of an erase that failed: those that it left to later records, and those of a fork, which the
/// erase of an ancestor hides there. The rows are hidden and stay stored, the database takes no write, and the erase is not
/// reported purged. The legal deadline runs from the first record.
/// Also attempts to remove copies under a hold whose erase never closed, and attempts to publish an erase that its writer could
/// not publish at its commit. Both stop the writes in the same way.
pub const ERASE_PARTS_STALLED_TOTAL: &str = "rtdb_erase_parts_stalled_total";

/// Opens of a database whose newest root object, or birth object, does not open: one that recovered from an older root and
/// the log above it, and each one that was refused because nothing else answers. The detail says which.
pub const ROOT_OBJECT_DAMAGED_TOTAL: &str = "rtdb_root_object_damaged_total";

/// Reports of a writer that keeps its seat and can not finish its recovery, so that its database takes no write: one at once
/// where no later attempt succeeds by itself, or after a minute, and then one a minute while it lasts.
pub const RECOVERY_REFUSED_TOTAL: &str = "rtdb_recovery_refused_total";

/// Reports of a writer that serves and can not free space in its log, so that its database takes no write once the log is full:
/// one at once where no later attempt succeeds by itself, or after a minute, and then about one a minute while it lasts.
pub const LOG_SPACE_REFUSED_TOTAL: &str = "rtdb_log_space_refused_total";

/// Failed shipments of a sealed log segment to recovery history, once the pause between them no longer grows.
pub const RECOVERY_SHIP_STALLED_TOTAL: &str = "rtdb_recovery_ship_stalled_total";

/// Recovery images that no import accepts, because an erase of whole rows has no receipt yet: one for each such image. If the
/// region is lost meanwhile, the database does not come back.
pub const RECOVERY_IMAGE_NOT_COVERED_TOTAL: &str = "rtdb_recovery_image_not_covered_total";

/// Records of a fork that left rows which an ancestor erased out of the totals that keep erased rows, because the evidence of
/// their counts was gone or too large. Those totals stay too low.
pub const KEPT_COUNT_LOST_TOTAL: &str = "rtdb_kept_count_lost_total";

/// Tables whose text indexes count more than the first write of a fork or of a restored database could record, so that every write
/// to the table would be refused there: one for each table and each writer that writes to it. The database itself goes on.
pub const TEXT_COUNTS_OUTGROWN_TOTAL: &str = "rtdb_text_counts_outgrown_total";

/// Roots with a page above an eighth of what a database opens with: one for each such root, and one for each root that was
/// refused because a page of it is too large. Of a refused one nothing is stored, and the database keeps its last root.
pub const ROOT_PAGE_LARGE_TOTAL: &str = "rtdb_root_page_large_total";

/// Tries to remove an expired row that alone fits no log record or no memory: at most one a second,
/// and at most one a minute for each such row. No read shows the row, and it stays stored.
pub const ROW_EXPIRY_STUCK_TOTAL: &str = "rtdb_row_expiry_stuck_total";

/// Tries to count a stored row for a new bound that alone fits no log record or no memory: about one a minute for each such bound.
/// The bound does not become ready.
pub const BOUND_SEED_STUCK_TOTAL: &str = "rtdb_bound_seed_stuck_total";

/// Roots of a database whose last commit has a time more than ten minutes past the keepers' time: one for each such root. A
/// commit time never falls, so the count goes on with the writes until the keepers' time has caught up.
pub const COMMIT_TIME_AHEAD_TOTAL: &str = "rtdb_commit_time_ahead_total";

/// Erase jobs that a new root owes and that no control plane carries: one for each such root and issuer. Either the root is
/// withheld and the log is not trimmed, or the due was refused for good and commits wait while the writer runs the job.
pub const ERASE_JOB_UNARMED_TOTAL: &str = "rtdb_erase_job_unarmed_total";

/// Metric name and anomaly code for each series a host registers at startup.
pub const METRICS: [(&str, Code); 28] = [
    (WRITER_EQUIVOCATED_TOTAL, crate::errors::WRITER_EQUIVOCATED),
    (LOG_HISTORY_SPLIT_TOTAL, rtdb_log::errors::LOG_HISTORY_SPLIT),
    (SUSPENSION_NON_ERASE_RECORD_TOTAL, crate::errors::SUSPENSION_NON_ERASE_RECORD),
    (SUSPENSION_LAPSE_LEFT_TOTAL, crate::errors::SUSPENDED),
    (BOUNDARY_ROOT_PENDING_TOTAL, crate::errors::BOUNDARY_ROOT_PENDING),
    (ERASE_ACKNOWLEDGED_LATE_TOTAL, rtdb_fold_core::errors::ERASE_ACKNOWLEDGED_LATE),
    (MASKING_MARK_LOST_TOTAL, rtdb_erase_ledger::errors::MASKING_MARK_MISSING),
    (ERASE_LEDGER_SILENT_TOTAL, rtdb_erase_ledger::errors::MASKING_MARK_MISSING),
    (OWED_ERASE_REFUSED_TOTAL, rtdb_erase_ledger::errors::ERASE_LEDGER),
    (ERASE_LEDGER_FILLING_TOTAL, rtdb_erase_ledger::errors::ERASE_LEDGER_BUDGET),
    (ERASE_LEDGER_FULL_TOTAL, rtdb_erase_ledger::errors::ERASE_LEDGER_BUDGET),
    (ERASE_HISTORY_TOO_LONG_TOTAL, crate::errors::ERASE_HISTORY_TOO_LONG),
    (ERASE_PAGE_TOO_LARGE_TOTAL, crate::errors::ERASE_PAGE_TOO_LARGE),
    (ERASE_PARTS_STALLED_TOTAL, crate::errors::FAMILY_ERASE_UNRESOLVED),
    (ROOT_OBJECT_DAMAGED_TOTAL, crate::errors::ROOT_DAMAGED),
    (RECOVERY_REFUSED_TOTAL, crate::errors::RECOVERY_REFUSED),
    (LOG_SPACE_REFUSED_TOTAL, crate::errors::LOG_SPACE_REFUSED),
    (RECOVERY_SHIP_STALLED_TOTAL, crate::errors::RECOVERY_SHIP_STALLED),
    (RECOVERY_IMAGE_NOT_COVERED_TOTAL, crate::errors::RECOVERY_ERASE_UNSEALED),
    (KEPT_COUNT_LOST_TOTAL, crate::errors::KEPT_COUNT_LOST),
    (TEXT_COUNTS_OUTGROWN_TOTAL, crate::errors::TEXT_COUNTS_OUTGROWN),
    (COMMIT_TIME_AHEAD_TOTAL, crate::errors::COMMIT_TIME_AHEAD),
    (ERASE_JOB_UNARMED_TOTAL, crate::errors::ERASE_JOB_UNARMED),
    (ROOT_PAGE_LARGE_TOTAL, rtdb_fold_persisted::errors::ROOT_PAGE_UNREADABLE),
    (ROW_EXPIRY_STUCK_TOTAL, rtdb_log::errors::RECORD_TOO_LARGE),
    (ROW_EXPIRY_STUCK_TOTAL, rtdb_budget::errors::READ_OVER_MEMORY),
    (BOUND_SEED_STUCK_TOTAL, rtdb_log::errors::RECORD_TOO_LARGE),
    (BOUND_SEED_STUCK_TOTAL, rtdb_budget::errors::READ_OVER_MEMORY),
];

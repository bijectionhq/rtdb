//! Pure reachability, removal, disposal, due-item, history-floor, and physical-erasure decisions (Pass D §2).

#![forbid(unsafe_code)]

pub mod collection;
pub mod disposal;
pub mod due;
pub mod erase;
pub mod evidence;
pub mod history;
pub mod physical;
pub mod reach;
pub mod removal;

pub use disposal::{AwaitReason, DisposalEvidence, DisposalVerdict, FinalRetirementPlan, disposal_verdict};
pub use due::{DueEvidence, DueItem, due_items};
pub use evidence::{
    BirthReference, CatalogRoot, CheckedEnding, ClaimEvidence, ClaimantKind, Claims, CondemnedSeries,
    EndingKind, LineageEvidence, RetirementEvidence, Retirements, RootObjectInfo, RootSet,
    TombstoneEvidence, Witness,
};
pub use history::{Refusal, check_history_floor};
pub use physical::{
    AuditVerdict, DeadlineVerdict, IncidentKind, PuncturePlan, PunctureScope,
    classify_deadline_incident, judge_deadline, needs_masking, open_deadline, retirement_deadline,
};
pub use reach::{BirthReleaseCheck, ReachEvidence, ReachReaders, kept_covered_by_birth, reach};
pub use removal::{
    KeepReason, RemovalDecision, RootRankingInput, claim_collectable, decide_object_removal,
    rank_root_objects,
};

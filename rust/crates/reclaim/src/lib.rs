//! Pure reachability, removal, disposal, due-item, history-floor, and physical-erasure decisions (Pass D §2).

#![forbid(unsafe_code)]

pub mod cold_erasure;
pub mod disposal;
pub mod due;
pub mod evidence;
pub mod history;
pub mod kernel_step;
pub mod physical;
pub mod reach;
pub mod removal;

pub use cold_erasure::{
    ColdManifestInventory, ColdManifestRef, ColdManifestSettlementPlan, ColdRetirementVerification,
    CompartmentRetirementDecision, MissingColdEvidence, decide_cold_object_removal,
    plan_cold_erasure_settlement, plan_compartment_retirement, reach_with_cold,
    verify_cold_erasure_settlement,
};
pub use disposal::{
    AwaitReason, CondemnedSeries, DisposalAdmission, DisposalEvidence, DisposalInventory, DisposalObservation,
    DisposalRead, DisposalVerdict, FinalRetirementPlan, RecordedEnding, disposal_verdict, retention_hold_active,
};
pub use due::{DueEvidence, DueItem, due_items};
pub use evidence::{
    BirthReference, CatalogRoot, CertifiedGenerations, CheckedEnding, ClaimEvidence, ClaimantKind,
    Claims, Coverage, EndingKind, LineageEvidence, RootObjectInfo, RootSet, Witness,
};
pub use history::{Refusal, check_history_floor};
pub use physical::{
    AuditVerdict, DeadlineVerdict, IncidentKind, PuncturePlan, PunctureScope,
    classify_deadline_incident, judge_deadline, needs_masking, open_deadline, retirement_deadline,
};
pub use reach::{BirthReleaseCheck, MissingEvidence, ReachEvidence, ReachReaders, kept_covered_by_birth, reach};
pub use removal::{
    KeepReason, RemovalDecision, RetainedRootReplacement, RootRankingInput, claim_collectable, decide_object_removal,
    decide_object_removal_from_reach, rank_root_objects,
};

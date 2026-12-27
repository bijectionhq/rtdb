//! Pure reachability, removal, disposal, due-item, history-floor, and physical-erasure decisions (Pass D §2).

#![allow(unexpected_cfgs)]
#![cfg_attr(verus_keep_ghost, feature(proc_macro_hygiene))]
#![forbid(unsafe_code)]
#![cfg_attr(not(test), deny(clippy::disallowed_methods, clippy::disallowed_types))]
#![cfg_attr(not(test), deny(clippy::unwrap_used, clippy::expect_used, clippy::indexing_slicing, clippy::panic, clippy::unreachable, clippy::todo, clippy::unimplemented))]

mod admission;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod birth_release;
pub mod plaintext_hold;
pub mod cold_erasure;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod condemned;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
pub mod counted_roots;
pub mod disposal;
pub mod due;
pub mod evidence;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod family_end;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
pub mod history;
#[allow(clippy::indexing_slicing, reason = "Verus proves every index in bounds.")]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
pub mod kernel_step;
pub mod outside;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod outside_step;
pub mod physical;
pub mod reach;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod reach_walk;
#[allow(clippy::indexing_slicing, reason = "Verus proves every index in bounds.")]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
pub mod reading_order;
mod readings;
pub mod removal;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
pub mod row_fate;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
pub mod unit_evidence;
#[allow(clippy::indexing_slicing, reason = "Verus proves every index in bounds.")]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod ring_end;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod unneeded;

#[cfg(test)]
mod fixtures;

pub use admission::{MarkCloseAdmission, OwedVerdict, UnreadAdmission, owed_verdict};
pub use cold_erasure::{
    ColdManifestInventory, MissingColdEvidence, decide_cold_object_removal, reach_with_cold,
};
pub use condemned::CondemnedSeries;
pub use disposal::{
    AwaitReason, DisposalAdmission, DisposalEvidence, DisposalObservation,
    DisposalRead, DisposalVerdict, FinalRetirementPlan, OrderedHolds, RecordedEnding,
    UnreadEvidence, disposal_verdict, retention_hold_active,
};
pub use due::{DueEvidence, DueItem, due_items};
pub use evidence::{
    BirthReference, CatalogRoot, CheckedEnding, ClaimEvidence, ClaimantKind, WriterFence,
    Claims, Coverage, EndingKind, LineageEvidence, RootObjectInfo, RootSet, Witness, admitted_drop_coverage,
};
pub use family_end::{CondemnedFamily, FamilyEvidence, FamilyKept, ImportWindow, MemberSeen, NobodyElse, OtherMember};
pub use history::{Refusal, check_history_floor};
pub use kernel_step::{DroppedOriginal, EndedBranch, FamilyReaders, HoldOrigin, StatementDigest, LaterHolds, OwedFacts, RootDecision, later_holds_step};
pub use outside::{BirthUnderWay, OutsideMember, OutsideStep, OutsideWalk, PunctureScope, Visited};
pub use physical::{
    DeadlineVerdict, IncidentKind, PuncturePlan,
    classify_deadline_incident, judge_deadline, needs_masking, retirement_deadline,
};
pub use birth_release::BirthReleaseCheck;
pub use reach::{MissingEvidence, ReachEvidence, ReachReaders, kept_answered_by_owner, reach};
pub use reading_order::{Again, Reading, Word};
pub use readings::{MAX_ROUNDS, Readings, Relatives, StillChanging};
pub use removal::{
    KeepReason, RemovalDecision, RetainedRootReplacement, RootRankingInput, Superseded, claim_collectable,
    decide_abandoned, decide_late_birth, decide_object_removal, decide_object_removal_from_reach, decide_retired_erase, decide_swap_discard, rank_root_objects,
    superseded_damaged, superseded_roots,
};
pub use ring_end::{Look, NameEvidence, RingClaims, RingEnded, RingKept};
pub use unneeded::{Abandoned, Unneeded};

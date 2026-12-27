//! Pure verified decision steps for `durable_roots.rs`.
//!
//! Covers birth-class and mark validation, bare root tag classification, owing/filtered body checks,
//! cut-basis and parked-publication validation, checkpoint/key selection, and loss-successor custody.
//!
//! `verification/verus/fold_tx_engine_steps` mounts this file.

#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// Wire tag constants matching `durable_roots.rs`.
pub const TAG_EMPTY: u8 = 0;
pub const TAG_FORK: u8 = 2;
pub const TAG_RETIRED_COVERED: u8 = 3;
pub const TAG_IMPORTED: u8 = 5;
pub const TAG_OWING: u8 = 6;
pub const TAG_ROOT: u8 = 8;

/// Stored lineage policy of an empty birth root; an immutable lineage admits no loss successor.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub enum EmptyBirthKind {
    Mutable,
    Successor,
    Immutable,
    InvalidImmutableSuccessor,
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out is Mutable <==> !has_lost && !is_immutable,
        out is Successor <==> has_lost && !is_immutable,
        out is Immutable <==> !has_lost && is_immutable,
        out is InvalidImmutableSuccessor <==> has_lost && is_immutable,
))]
pub fn empty_birth_lineage(has_lost: bool, is_immutable: bool) -> EmptyBirthKind {
    if is_immutable && has_lost {
        EmptyBirthKind::InvalidImmutableSuccessor
    } else if is_immutable {
        EmptyBirthKind::Immutable
    } else if has_lost {
        EmptyBirthKind::Successor
    } else {
        EmptyBirthKind::Mutable
    }
}

/// Validation outcome for leading marks (`custody_edep`, `witnessed_floor`) against bare root header.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub enum MarkValidation {
    Valid,
    InvalidCustody,
    InvalidWitnessedFloor,
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out is InvalidCustody <==> has_custody_edep && !(format_ok && (tag == TAG_EMPTY || tag == TAG_FORK || tag == TAG_IMPORTED || tag == TAG_OWING)),
        out is InvalidWitnessedFloor <==>
            !(has_custody_edep && !(format_ok && (tag == TAG_EMPTY || tag == TAG_FORK || tag == TAG_IMPORTED || tag == TAG_OWING)))
            && has_witnessed_floor && !(format_ok && (tag == TAG_FORK || tag == TAG_IMPORTED || tag == TAG_OWING)),
        out is Valid <==>
            (!has_custody_edep || (format_ok && (tag == TAG_EMPTY || tag == TAG_FORK || tag == TAG_IMPORTED || tag == TAG_OWING)))
            && (!has_witnessed_floor || (format_ok && (tag == TAG_FORK || tag == TAG_IMPORTED || tag == TAG_OWING))),
))]
pub fn mark_kind_valid(
    has_custody_edep: bool,
    has_witnessed_floor: bool,
    format_ok: bool,
    tag: u8,
) -> MarkValidation {
    let custody_allowed = format_ok
        && (tag == TAG_EMPTY || tag == TAG_FORK || tag == TAG_IMPORTED || tag == TAG_OWING);
    let floor_allowed = format_ok && (tag == TAG_FORK || tag == TAG_IMPORTED || tag == TAG_OWING);
    if has_custody_edep && !custody_allowed {
        MarkValidation::InvalidCustody
    } else if has_witnessed_floor && !floor_allowed {
        MarkValidation::InvalidWitnessedFloor
    } else {
        MarkValidation::Valid
    }
}

/// Classification of the bare root tag byte.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub enum BareRootTag {
    Empty,
    Root,
    Fork,
    Imported,
    Owing,
    RetiredCovered,
    Unknown,
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out is Empty <==> tag == TAG_EMPTY,
        out is Root <==> tag == TAG_ROOT,
        out is Fork <==> tag == TAG_FORK,
        out is Imported <==> tag == TAG_IMPORTED,
        out is Owing <==> tag == TAG_OWING,
        out is RetiredCovered <==> tag == TAG_RETIRED_COVERED,
        out is Unknown <==> tag != TAG_EMPTY && tag != TAG_ROOT && tag != TAG_FORK && tag != TAG_IMPORTED && tag != TAG_OWING && tag != TAG_RETIRED_COVERED,
))]
pub fn bare_tag_kind(tag: u8) -> BareRootTag {
    if tag == TAG_EMPTY {
        BareRootTag::Empty
    } else if tag == TAG_ROOT {
        BareRootTag::Root
    } else if tag == TAG_FORK {
        BareRootTag::Fork
    } else if tag == TAG_IMPORTED {
        BareRootTag::Imported
    } else if tag == TAG_OWING {
        BareRootTag::Owing
    } else if tag == TAG_RETIRED_COVERED {
        BareRootTag::RetiredCovered
    } else {
        BareRootTag::Unknown
    }
}

/// Whether a bare root tag carries an explicit fold-encoder header before its body.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out <==> tag == TAG_EMPTY || tag == TAG_FORK,
))]
pub fn needs_fold_encoder(tag: u8) -> bool {
    tag == TAG_EMPTY || tag == TAG_FORK
}

/// Validates that an `OWING` wrapper carries non-empty closures followed by a bare `ROOT` or `FORK`.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out <==> !owed_empty && next_format_ok && (next_tag == TAG_ROOT || next_tag == TAG_FORK),
))]
pub fn owing_body_admitted(owed_empty: bool, next_format_ok: bool, next_tag: u8) -> bool {
    !owed_empty && next_format_ok && (next_tag == TAG_ROOT || next_tag == TAG_FORK)
}

/// Validates the sealed-filter prefix length of a filtered fork body.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out <==> (filter_len > 0 || is_declared_loss) && filter_len < bytes_len,
))]
pub fn filtered_slice_bounds(filter_len: usize, bytes_len: usize, is_declared_loss: bool) -> bool {
    (filter_len > 0 || is_declared_loss) && filter_len < bytes_len
}

/// Validates that a decoded `RootRef`'s `last_masking` does not pass `through`.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out <==> last_masking <= through,
))]
pub fn root_position_valid(last_masking: u64, through: u64) -> bool {
    last_masking <= through
}

/// Strips the `Timestamp::MIN` sentinel from a decoded cold root timestamp.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        match time_micros {
            Some(t) => if t == min_sentinel { out is None } else { out == Some(t) },
            None => out is None,
        },
))]
pub fn cold_root_time_valid(time_micros: Option<i64>, min_sentinel: i64) -> Option<i64> {
    match time_micros {
        Some(t) => {
            if t == min_sentinel {
                None
            } else {
                Some(t)
            }
        }
        None => None,
    }
}

/// Root kind discriminator for `ColdImage::cut` basis checking.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub enum RootKindTag {
    Own,
    Empty,
    Imported,
    Fork,
}

/// Basis kind discriminator for `ColdImage::cut` basis checking.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub enum BasisKindTag {
    Checkpoint,
    Empty,
    Fork,
    Other,
}

/// Decision for pairing a `ColdRoot` with its `RootBasis`.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub enum CutBasisDecision {
    OwnedCheckpoint,
    EmptyBirth,
    ForkBirth,
    OwnedNeedsCheckpoint,
    BirthBasisMismatch,
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out is OwnedCheckpoint <==> root_kind is Own && basis_kind is Checkpoint,
        out is OwnedNeedsCheckpoint <==> root_kind is Own && !(basis_kind is Checkpoint),
        out is EmptyBirth <==> (root_kind is Empty || root_kind is Imported) && basis_kind is Empty,
        out is ForkBirth <==> root_kind is Fork && basis_kind is Fork,
        out is BirthBasisMismatch <==>
            !(root_kind is Own)
            && !((root_kind is Empty || root_kind is Imported) && basis_kind is Empty)
            && !(root_kind is Fork && basis_kind is Fork),
))]
pub fn cut_basis_kind(root_kind: RootKindTag, basis_kind: BasisKindTag) -> CutBasisDecision {
    match (root_kind, basis_kind) {
        (RootKindTag::Own, BasisKindTag::Checkpoint) => CutBasisDecision::OwnedCheckpoint,
        (RootKindTag::Own, _) => CutBasisDecision::OwnedNeedsCheckpoint,
        (RootKindTag::Empty | RootKindTag::Imported, BasisKindTag::Empty) => CutBasisDecision::EmptyBirth,
        (RootKindTag::Fork, BasisKindTag::Fork) => CutBasisDecision::ForkBirth,
        _ => CutBasisDecision::BirthBasisMismatch,
    }
}

/// Validation outcome for `ColdImage::parked_publication`.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub enum ParkedCheck {
    Valid,
    NeedsCheckpoint,
    NotPublication,
    PositionMismatch,
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out is NeedsCheckpoint <==> !is_checkpoint_basis,
        out is NotPublication <==> is_checkpoint_basis && !is_own_root,
        out is PositionMismatch <==> is_checkpoint_basis && is_own_root && publish_through != image_through,
        out is Valid <==> is_checkpoint_basis && is_own_root && publish_through == image_through,
))]
pub fn parked_publication_valid(
    is_checkpoint_basis: bool,
    is_own_root: bool,
    publish_through: u64,
    image_through: u64,
) -> ParkedCheck {
    if !is_checkpoint_basis {
        ParkedCheck::NeedsCheckpoint
    } else if !is_own_root {
        ParkedCheck::NotPublication
    } else if publish_through != image_through {
        ParkedCheck::PositionMismatch
    } else {
        ParkedCheck::Valid
    }
}

/// Object-name LSN position for a root: birth roots sit at 0, own roots at `own_through`.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        is_own ==> out == own_through,
        !is_own ==> out == 0,
))]
pub fn object_position_for(is_own: bool, own_through: u64) -> u64 {
    if is_own {
        own_through
    } else {
        0
    }
}

/// Effective fork depth: empty, imported, and filtered forks have depth 0.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        carries_depth ==> out == depth,
        !carries_depth ==> out == 0,
))]
pub fn root_depth_for(carries_depth: bool, depth: u32) -> u32 {
    if carries_depth {
        depth
    } else {
        0
    }
}

/// Whether a listed key's position falls within an optional `through` upper bound.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        match limit {
            None => out,
            Some(lim) => out <==> match key_pos { Some(p) => p <= lim, None => false },
        },
))]
pub fn key_within_through(key_pos: Option<u64>, limit: Option<u64>) -> bool {
    match limit {
        None => true,
        Some(lim) => match key_pos {
            Some(p) => p <= lim,
            None => false,
        },
    }
}

/// Action for an unsettled admission key when collecting keys at `through`.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub enum AdmittedKeyAction {
    Skip,
    ProbeHead,
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out is ProbeHead <==> matches_through && !already_listed,
        out is Skip <==> !matches_through || already_listed,
))]
pub fn admitted_key_action(matches_through: bool, already_listed: bool) -> AdmittedKeyAction {
    if matches_through && !already_listed {
        AdmittedKeyAction::ProbeHead
    } else {
        AdmittedKeyAction::Skip
    }
}

/// Whether a listed key is a secondary birth-root copy distinct from the primary birth path.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out <==> is_birth_name && !same_as_primary,
))]
pub fn birth_copy_candidate(is_birth_name: bool, same_as_primary: bool) -> bool {
    is_birth_name && !same_as_primary
}

/// Whether a losing birth admission error must release a borrowed catalog reference.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out <==> has_borrowed && (is_parent_conflict || is_lineage_unlinked),
))]
pub fn birth_admit_rollback(
    has_borrowed: bool,
    is_parent_conflict: bool,
    is_lineage_unlinked: bool,
) -> bool {
    has_borrowed && (is_parent_conflict || is_lineage_unlinked)
}

/// Whether `put_birth_root` must pre-verify the birth source before stepping the admission loop.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out <==> !settled && is_imported_or_empty_loss,
))]
pub fn birth_source_required(settled: bool, is_imported_or_empty_loss: bool) -> bool {
    !settled && is_imported_or_empty_loss
}

/// Whether `registered_fork_version` agrees on obligations and frontier.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub enum ForkObligationCheck {
    Valid,
    OwedChanged,
    FrontierMismatch,
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out is OwedChanged <==> !owed_match,
        out is FrontierMismatch <==> owed_match && !frontier_eq,
        out is Valid <==> owed_match && frontier_eq,
))]
pub fn inherited_fork_obligations_match(owed_match: bool, frontier_eq: bool) -> ForkObligationCheck {
    if !owed_match {
        ForkObligationCheck::OwedChanged
    } else if !frontier_eq {
        ForkObligationCheck::FrontierMismatch
    } else {
        ForkObligationCheck::Valid
    }
}

/// Monotone maximum over optional custody dependencies when constructing an unflushed loss successor.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        match (inherited, requested) {
            (Some(a), Some(b)) => out == Some(if a >= b { a } else { b }),
            (Some(a), None) => out == Some(a),
            (None, Some(b)) => out == Some(b),
            (None, None) => out is None,
        },
))]
pub fn unflushed_loss_custody(inherited: Option<u64>, requested: Option<u64>) -> Option<u64> {
    match (inherited, requested) {
        (Some(a), Some(b)) => {
            if a >= b {
                Some(a)
            } else {
                Some(b)
            }
        }
        (Some(a), None) => Some(a),
        (None, Some(b)) => Some(b),
        (None, None) => None,
    }
}

/// Whether an owned root may set a birth custody dependency (only birth roots may).
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out <==> !(root_kind is Own),
))]
pub fn birth_custody_allowed(root_kind: RootKindTag) -> bool {
    match root_kind {
        RootKindTag::Own => false,
        RootKindTag::Empty | RootKindTag::Imported | RootKindTag::Fork => true,
    }
}

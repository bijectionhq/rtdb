//! What a continuing frame's signed header commits beside its payload, and the one rule for a decision.
//!
//! The writer builds the commitment with [`of_decision`] and every opening checks it with [`names_decision`]. So a header
//! that opens names exactly the decision its body records: that decision's commitment where there is one, and nothing
//! where there is none (`Faithful` in the reply theorem, `RTDB.System.Compose.SignedLog`).

#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// Additional evidence carried by a continuing frame's public commitment.
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Clone, Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub enum Commitment<Idle> {
    /// `HEADER_RESTORE`: a `Restored` marker's control fields, opened through [`super::RestoredRecordOpening`]. Untimed only.
    Restore([u8; 32]),
    /// The widening floor and membership headers for earlier segments whose rounds the idle Beacon folds.
    IdleTail(Idle),
    /// `HEADER_DECISION`: the salted commitment to the outcome a typed decision recorded at this frame's cut. Committed only.
    Decision([u8; 32]),
}

#[cfg(verus_keep_ghost)]
verus! {

/// The decision a commitment names.
pub open spec fn named<Idle>(commitment: Option<Commitment<Idle>>) -> Option<Seq<u8>> {
    match commitment {
        Some(Commitment::Decision(digest)) => Some(digest@),
        _ => None,
    }
}

pub open spec fn recorded(decision: Option<[u8; 32]>) -> Option<Seq<u8>> {
    match decision {
        Some(digest) => Some(digest@),
        None => None,
    }
}

/// The commitment is exactly what the recorded decision requires. A frame without a decision commits nothing.
pub open spec fn commits<Idle>(commitment: Option<Commitment<Idle>>, decision: Option<[u8; 32]>) -> bool {
    &&& named(commitment) == recorded(decision)
    &&& decision is None ==> commitment is None
}

} // verus!

/// The commitment the header of a frame that records `decision` carries.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures commits(out, decision),
))]
pub fn of_decision<Idle>(decision: Option<[u8; 32]>) -> Option<Commitment<Idle>> {
    match decision {
        Some(digest) => Some(Commitment::Decision(digest)),
        None => None,
    }
}

/// Whether a header's commitment is exactly the recorded decision's, and absent without one.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == commits(*commitment, decision),
))]
pub fn names_decision<Idle>(commitment: &Option<Commitment<Idle>>, decision: Option<[u8; 32]>) -> bool {
    match (commitment, decision) {
        (Some(Commitment::Decision(left)), Some(right)) => {
            let equal = *left == right;
            #[cfg(verus_keep_ghost)]
            proof! {
                if equal { assert(left@ =~= right@); }
            }
            equal
        }
        (None, None) => true,
        _ => false,
    }
}

/// The commitment of the recorded typed decision a header names, which is all a reply's reader may rely on.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures recorded(out) == named(*commitment),
))]
pub fn decision<Idle>(commitment: &Option<Commitment<Idle>>) -> Option<[u8; 32]> {
    match commitment {
        Some(Commitment::Decision(digest)) => Some(*digest),
        _ => None,
    }
}

/// Whether a record opening matches both the frame's record leaf and its hiding digest.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == (leaf_eq && digest_eq)))]
pub fn record_opening_matches(leaf_eq: bool, digest_eq: bool) -> bool {
    leaf_eq && digest_eq
}

/// Whether an earlier owner frame witness lies strictly below `through` and does not cross backward past `incarnation`.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out == (opened_v < through && !(judge_at >= incarnation && opened_at < incarnation)),
))]
pub fn owner_frame_witness_valid(opened_v: u64, through: u64, judge_at: u64, opened_at: u64, incarnation: u64) -> bool {
    opened_v < through && !(judge_at >= incarnation && opened_at < incarnation)
}

/// Whether a segment genesis begins a newly created database: empty predecessor at position 1.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == (empty_predecessor && first_position == 1)))]
pub fn is_create_segment(empty_predecessor: bool, first_position: u64) -> bool {
    empty_predecessor && first_position == 1
}

/// Whether a verified batch holds a non-zero physical position.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == (position != 0 && batch_holds)))]
pub fn holds_exact_position(position: u64, batch_holds: bool) -> bool {
    position != 0 && batch_holds
}

/// Whether a batch both holds `position` and attests its commit through at least `position`.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == (holds && position <= commit)))]
pub fn commits_through_position(holds: bool, position: u64, commit: u64) -> bool {
    holds && position <= commit
}

/// Whether a batch is the first batch of `seg_id`, linking directly onto the segment's genesis chain.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out == (batch_seg == seg_id && prev_end == before_first && prev_chain@ == genesis_chain@),
))]
pub fn segment_starts_with(
    batch_seg: u128, seg_id: u128, prev_end: u64, before_first: u64, prev_chain: &[u8; 32], genesis_chain: &[u8; 32],
) -> bool {
    let same_chain = *prev_chain == *genesis_chain;
    #[cfg(verus_keep_ghost)]
    proof! {
        if prev_chain@ == genesis_chain@ { assert(*prev_chain =~= *genesis_chain); }
        if vstd::std_specs::cmp::PartialEqSpec::eq_spec(prev_chain, genesis_chain) { assert(prev_chain@ =~= genesis_chain@); }
    }
    batch_seg == seg_id && prev_end == before_first && same_chain
}

/// Whether a commit proof's wire sizes fit within their configured ceilings.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out == (links_len <= max_links && succ_len <= max_genesis && held_len <= max_held),
))]
pub fn commit_proof_sizes_ok(
    links_len: usize, max_links: usize, succ_len: usize, max_genesis: usize, held_len: usize, max_held: usize,
) -> bool {
    links_len <= max_links && succ_len <= max_genesis && held_len <= max_held
}

/// Whether a fork genesis entry holds exactly the catalog section and (when present) its filter opening section.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out == (sections == 1 + if has_opening { 1usize } else { 0usize }),
))]
pub fn genesis_section_count_valid(sections: usize, has_opening: bool) -> bool {
    let expected: usize = if has_opening { 2 } else { 1 };
    sections == expected
}

/// Whether an optional restore predecessor marker is absent or strictly nonzero.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out == match marker { Some(v) => v != 0, None => true },
))]
pub fn nonzero_predecessor_marker(marker: Option<u64>) -> bool {
    match marker {
        Some(v) => v != 0,
        None => true,
    }
}

/// Whether a decoded segment genesis matches the requested segment and database identifiers.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out == (actual_seg@ == expected_seg@ && actual_db@ == expected_db@),
))]
pub fn segment_identity_matches(
    actual_seg: &[u8; 16], expected_seg: &[u8; 16], actual_db: &[u8; 16], expected_db: &[u8; 16],
) -> bool {
    let seg_ok = *actual_seg == *expected_seg;
    let db_ok = *actual_db == *expected_db;
    #[cfg(verus_keep_ghost)]
    proof! {
        if actual_seg@ == expected_seg@ { assert(*actual_seg =~= *expected_seg); }
        if vstd::std_specs::cmp::PartialEqSpec::eq_spec(actual_seg, expected_seg) { assert(actual_seg@ =~= expected_seg@); }
        if actual_db@ == expected_db@ { assert(*actual_db =~= *expected_db); }
        if vstd::std_specs::cmp::PartialEqSpec::eq_spec(actual_db, expected_db) { assert(actual_db@ =~= expected_db@); }
    }
    seg_ok && db_ok
}

/// Whether encoded genesis bytes fit within the maximum accepted genesis size.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == (genesis_len <= max_bytes)))]
pub fn certified_segment_fits(genesis_len: usize, max_bytes: usize) -> bool {
    genesis_len <= max_bytes
}

/// Whether a birth record's database id matches its segment genesis's database id.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == (birth_db@ == genesis_db@)))]
pub fn birth_matches_database(birth_db: &[u8; 16], genesis_db: &[u8; 16]) -> bool {
    let same = *birth_db == *genesis_db;
    #[cfg(verus_keep_ghost)]
    proof! {
        if birth_db@ == genesis_db@ { assert(*birth_db =~= *genesis_db); }
        if vstd::std_specs::cmp::PartialEqSpec::eq_spec(birth_db, genesis_db) { assert(birth_db@ =~= genesis_db@); }
    }
    same
}

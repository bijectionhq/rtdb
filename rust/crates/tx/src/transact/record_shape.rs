//! What the receipt of a record says of an erase, and what the record of a refusal may hold.
//!
//! A record that does not pass is refused before its append, and one that the log holds is refused when it is opened. So the
//! decision and the check have to agree. `verification/verus/record_shape` mounts this file.

#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg(verus_keep_ghost)]
verus! {

// lean-link: record_shape = RTDB.Writer.RecordShape.freshMint
pub open spec fn fresh_mint_spec(replayed: bool, refused: bool, prior: usize) -> bool {
    prior == 0 && !replayed && !refused
}

// lean-link: record_shape = RTDB.Writer.RecordShape.mintHeader
pub open spec fn mint_header_spec(refused: bool, position: u64, database: u128, founder: u128, stamped: bool, ordered: bool) -> bool {
    stamped && ordered && !refused && position > 0 && database > 0 && founder > 0
}

// lean-link: record_shape = RTDB.Writer.RecordShape.mintMember
pub open spec fn mint_member_spec(
    same_founder: bool, same_basis: bool, minted: i64, committed: i64, expiry: i64, common: i64, written: bool,
) -> bool {
    written && same_basis && same_founder && minted == committed && expiry == common && committed < common
}

// lean-link: record_shape = RTDB.Writer.RecordShape.textSection
pub open spec fn text_section_allowed_spec(same_cut: bool, admitted: bool) -> bool {
    admitted && same_cut
}

// lean-link: record_shape = RTDB.Writer.RecordShape.correction
pub open spec fn text_erase_allowed_spec(erases: bool, same_cut: bool, admitted: bool, covered: bool) -> bool {
    erases && covered && text_section_allowed_spec(same_cut, admitted)
}

// lean-link: record_shape = RTDB.Writer.RecordShape.addresses
pub open spec fn addresses_match_spec(position: u64, version: u64, database: u128, owner: u128) -> bool {
    database == owner && position == version
}

/// The time that the deadline of an erase runs from: its commit, or the earlier time that it was `asked` for at.
pub(super) open spec fn runs_from(committed: i64, asked: Option<i64>) -> i64 {
    match asked {
        Some(at) => if at < committed { at } else { committed },
        None => committed,
    }
}

} // verus!

/// A decided or already minted attempt cannot acquire a fresh expiry.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == fresh_mint_spec(replayed, refused, prior),
))]
pub(super) fn fresh_mint(replayed: bool, refused: bool, prior: usize) -> bool {
    !replayed && !refused && prior == 0
}

/// A nonempty mint batch requires a stamped, non-genesis receipt and distinct units in digest order.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == mint_header_spec(refused, position, database, founder, stamped, ordered),
))]
pub(super) fn mint_header(refused: bool, position: u64, database: u128, founder: u128, stamped: bool, ordered: bool) -> bool {
    !refused && position != 0 && database != 0 && founder != 0 && stamped && ordered
}

/// Each admission belongs to the receipt's write and has the batch's fixed expiry strictly after minting.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == mint_member_spec(same_founder, same_basis, minted, committed, expiry, common, written),
))]
pub(super) fn mint_member(
    same_founder: bool, same_basis: bool, minted: i64, committed: i64, expiry: i64, common: i64, written: bool,
) -> bool {
    same_founder && same_basis && minted == committed && expiry == common && minted < expiry && written
}

/// Whether the receipt states the legal deadline of an erase exactly where the record `erases`, and none before the time that
/// it runs from.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out ==> (stated is Some <==> erases),
        out ==> (stated matches Some(deadline) ==> runs_from(committed, asked) <= deadline),
        !out ==> (stated is Some) != erases || (stated matches Some(deadline) && deadline < runs_from(committed, asked)),
))]
pub(super) fn is_erasure_stated(stated: Option<i64>, erases: bool, committed: i64, asked: Option<i64>) -> bool {
    let from = match asked {
        Some(at) if at < committed => at,
        _ => committed,
    };
    match stated {
        Some(deadline) => erases && deadline >= from,
        None => !erases,
    }
}

/// Whether a record holds no more than its outcome allows. A refusal changes no `metadata`, and only a `framed` one, whose frame
/// is checked against them, can have `effects`.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        !refused ==> out,
        refused && out ==> !metadata && (effects ==> framed),
        refused && !out ==> metadata || effects && !framed,
))]
pub(super) fn is_outcome_kept(refused: bool, metadata: bool, framed: bool, effects: bool) -> bool {
    !refused || !metadata && (framed || !effects)
}

/// Writes and corrections each need their own schema at the receipt's timed cut.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == text_section_allowed_spec(same_cut, admitted),
))]
pub(super) fn text_section_allowed(same_cut: bool, admitted: bool) -> bool {
    same_cut && admitted
}

/// Text corrections must name only tables erased by this record, even when the table list is empty.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == text_erase_allowed_spec(erases, same_cut, admitted, covered),
        out <==> (erases && same_cut && admitted && covered),
))]
pub(super) fn text_erase_allowed(erases: bool, same_cut: bool, admitted: bool, covered: bool) -> bool {
    text_section_allowed(same_cut, admitted) && erases && covered
}

/// A shared address belongs to the database and version being installed.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == addresses_match_spec(position, version, database, owner),
        out <==> (position == version && database == owner),
))]
pub(super) fn addresses_match(position: u64, version: u64, database: u128, owner: u128) -> bool {
    version == position && owner == database
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_mint_batch_has_one_founder_origin_and_strict_expiry() {
        assert!(fresh_mint(false, false, 0));
        assert!(!fresh_mint(true, false, 0));
        assert!(!fresh_mint(false, true, 0));
        assert!(!fresh_mint(false, false, 1));
        assert!(mint_header(false, 1, 1 << 127, 2, true, true));
        assert!(!mint_header(false, 1, 1, 0, true, true));
        assert!(!mint_header(false, 1, 1, 2, true, false));
        assert!(!mint_header(false, 1, 1, 2, false, true));
        assert!(mint_member(true, true, -1, -1, 0, 0, true));
        assert!(!mint_member(true, true, 0, 0, 0, 0, true));
        assert!(!mint_member(true, true, -1, -1, 1, 0, true));
        assert!(!mint_member(false, true, -1, -1, 0, 0, true));
        assert!(!mint_member(true, false, -1, -1, 0, 0, true));
        assert!(!mint_member(true, true, -1, -1, 0, 0, false));
    }

    #[test]
    fn corrections_and_addresses_stay_with_their_record() {
        assert!(text_section_allowed(true, true));
        assert!(!text_section_allowed(true, false));
        assert!(!text_section_allowed(false, true));
        assert!(!text_section_allowed(false, false));
        assert!(text_erase_allowed(true, true, true, true));
        assert!(!text_erase_allowed(false, true, true, true));
        assert!(!text_erase_allowed(true, false, true, true));
        assert!(!text_erase_allowed(true, true, false, true));
        assert!(!text_erase_allowed(true, true, true, false));
        assert!(addresses_match(9, 9, 3, 3));
        assert!(!addresses_match(9, 8, 3, 3));
        assert!(!addresses_match(9, 9, 3, 3 + (1 << 127)));
    }

    #[test]
    fn a_deadline_runs_from_the_earlier_of_the_commit_and_the_request() {
        assert!(is_erasure_stated(Some(5), true, 9, Some(5)) && !is_erasure_stated(Some(4), true, 9, Some(5)));
        assert!(is_erasure_stated(Some(9), true, 9, Some(12)) && !is_erasure_stated(Some(8), true, 9, None));
        assert!(is_erasure_stated(None, false, 9, None));
        assert!(!is_erasure_stated(None, true, 9, None) && !is_erasure_stated(Some(9), false, 9, None));
    }

    #[test]
    fn a_refusal_writes_only_what_its_frame_states() {
        assert!(is_outcome_kept(false, true, false, true));
        assert!(is_outcome_kept(true, false, true, true) && is_outcome_kept(true, false, false, false));
        assert!(!is_outcome_kept(true, true, true, false) && !is_outcome_kept(true, false, false, true));
    }
}

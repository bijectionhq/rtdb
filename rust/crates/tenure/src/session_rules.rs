#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[derive(Clone, Copy)]
#[cfg_attr(not(verus_keep_ghost), derive(Debug, PartialEq, Eq))]
pub enum Retry {
    Committed,
    Resend { at: u64 },
    Unknown,
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == if seen < u64::MAX { Some((seen + 1) as u64) } else { None },
))]
pub fn next_epoch(seen: u64) -> Option<u64> {
    seen.checked_add(1)
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (expect.is_none() || expect == Some(cover)),
))]
pub fn handoff_ok(expect: Option<u64>, cover: u64) -> bool {
    match expect {
        None => true,
        Some(expected) => expected == cover,
    }
}

#[derive(Clone, Copy)]
pub(crate) enum ClaimAdmission {
    Displaced,
    HandoffFenced,
    Regressed,
    Install,
}

#[cfg(verus_keep_ghost)]
verus! {
    pub open spec fn claim_outcome(epoch: u64, seen: u64, expect: Option<u64>,
        cover: u64, requested_floor: u64, applied: u64) -> u8 {
        if epoch < seen { 0 }
        else if expect.is_some() && expect != Some(cover) { 1 }
        else if cover < requested_floor { 2 }
        else if cover < applied { 0 }
        else { 3 }
    }

    pub(crate) open spec fn encode_claim(out: ClaimAdmission) -> u8 {
        match out {
            ClaimAdmission::Displaced => 0,
            ClaimAdmission::HandoffFenced => 1,
            ClaimAdmission::Regressed => 2,
            ClaimAdmission::Install => 3,
        }
    }

    pub open spec fn retry_target(basis: u64, last: u64, head: u64,
        matched_through: Option<u64>, mine: bool) -> Option<(bool, u64)> {
        if head >= last && matched_through == Some(last) {
            Some((true, last))
        } else if mine && matched_through == Some(head) && basis <= head && head < last {
            Some((false, (head + 1) as u64))
        } else {
            None
        }
    }

    pub(crate) open spec fn encode_retry(out: Retry, last: u64) -> Option<(bool, u64)> {
        match out {
            Retry::Committed => Some((true, last)),
            Retry::Resend { at } => Some((false, at)),
            Retry::Unknown => None,
        }
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures encode_claim(out) == claim_outcome(epoch, seen, expect, cover, requested_floor, applied),
))]
pub(crate) fn admit_claim(
    epoch: u64,
    seen: u64,
    expect: Option<u64>,
    cover: u64,
    requested_floor: u64,
    applied: u64,
) -> ClaimAdmission {
    if epoch < seen {
        ClaimAdmission::Displaced
    } else if !handoff_ok(expect, cover) {
        ClaimAdmission::HandoffFenced
    } else if cover < requested_floor {
        ClaimAdmission::Regressed
    } else if cover < applied {
        ClaimAdmission::Displaced
    } else {
        ClaimAdmission::Install
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures encode_retry(out, last) == retry_target(basis, last, head, matched_through, mine),
))]
pub(crate) fn retry(
    basis: u64,
    last: u64,
    head: u64,
    matched_through: Option<u64>,
    mine: bool,
) -> Retry {
    match matched_through {
        Some(matched) if head >= last && matched == last => Retry::Committed,
        Some(matched) if mine && matched == head && basis <= head && head < last => {
            Retry::Resend { at: head + 1 }
        }
        _ => Retry::Unknown,
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (installed == Some(epoch) && cover == applied),
))]
pub(crate) fn may_serve(installed: Option<u64>, epoch: u64, cover: u64, applied: u64) -> bool {
    installed == Some(epoch) && cover == applied
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (basis == applied && installed == Some(epoch)),
))]
pub(crate) fn may_append(installed: Option<u64>, epoch: u64, basis: u64, applied: u64) -> bool {
    basis == applied && installed == Some(epoch)
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (claim_epoch == installed_epoch),
))]
pub(crate) fn install_matches(claim_epoch: u64, installed_epoch: u64) -> bool {
    claim_epoch == installed_epoch
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (same_group && whole_group && observed_custody && applied == basis),
))]
pub(crate) fn can_retake(
    same_group: bool,
    whole_group: bool,
    observed_custody: bool,
    applied: u64,
    basis: u64,
) -> bool {
    same_group && whole_group && observed_custody && applied == basis
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (!retired && (if released { epoch > highest } else { epoch >= highest })),
))]
pub(crate) fn accepts_committed(retired: bool, released: bool, highest: u64, epoch: u64) -> bool {
    !retired
        && (if released {
            epoch > highest
        } else {
            epoch >= highest
        })
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (last > 0 && last <= applied && committed),
))]
pub(crate) fn ack_if_applied(last: u64, applied: u64, committed: bool) -> bool {
    rtdb_fold::ack::may_acknowledge(last, last, applied, committed)
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (!uncertain && whole_group),
))]
pub(crate) fn can_refuse(uncertain: bool, whole_group: bool) -> bool {
    !uncertain && whole_group
}

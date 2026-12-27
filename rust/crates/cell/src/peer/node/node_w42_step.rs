//! A follower checks the sender of a root rotation.
//! A stateless reader refuses even that request.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

use super::Asks;

pub(super) enum FollowerAction {
    CheckRoots(u64),
    Control,
    ReadsOnly,
}

pub(super) enum AnalyticalRefusal {
    Control,
    ReadsOnly,
}

#[cfg(verus_keep_ghost)]
verus! {

pub(super) open spec fn follower(asks: Asks) -> FollowerAction {
    if asks is Records || asks is Routes {
        FollowerAction::Control
    } else if let Asks::Roots { version } = asks {
        FollowerAction::CheckRoots(version)
    } else {
        FollowerAction::ReadsOnly
    }
}

pub(super) open spec fn analytical(action: FollowerAction) -> AnalyticalRefusal {
    if action is Control { AnalyticalRefusal::Control } else { AnalyticalRefusal::ReadsOnly }
}

}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == follower(asks)))]
pub(super) fn follower_action(asks: Asks) -> FollowerAction {
    match asks {
        Asks::Roots { version } => FollowerAction::CheckRoots(version),
        Asks::Records | Asks::Routes => FollowerAction::Control,
        Asks::KeepClaims | Asks::Handoff { .. } | Asks::PoolWork | Asks::Dues | Asks::Act { .. }
        | Asks::Read | Asks::Recovery | Asks::PoolKey | Asks::Image => FollowerAction::ReadsOnly,
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == analytical(action)))]
pub(super) fn analytical_refusal(action: FollowerAction) -> AnalyticalRefusal {
    match action {
        FollowerAction::Control => AnalyticalRefusal::Control,
        FollowerAction::CheckRoots(_) | FollowerAction::ReadsOnly => AnalyticalRefusal::ReadsOnly,
    }
}

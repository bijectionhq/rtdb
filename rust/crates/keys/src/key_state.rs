#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg_attr(verus_keep_ghost, verus_verify)]
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum KeyState {
    Absent,
    Live,
    Destroyed,
}

#[cfg_attr(verus_keep_ghost, verus_verify)]
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum CreateKey {
    Provision,
    AlreadyLive,
    RefuseDestroyed,
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out == match state {
        KeyState::Absent => CreateKey::Provision,
        KeyState::Live => CreateKey::AlreadyLive,
        KeyState::Destroyed => CreateKey::RefuseDestroyed,
    },
))]
pub fn create(state: KeyState) -> CreateKey {
    match state {
        KeyState::Absent => CreateKey::Provision,
        KeyState::Live => CreateKey::AlreadyLive,
        KeyState::Destroyed => CreateKey::RefuseDestroyed,
    }
}

#[cfg_attr(verus_keep_ghost, verus_verify)]
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum DestroyKey {
    WriteTombstone,
    AlreadyDestroyed,
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out == match state {
        KeyState::Absent | KeyState::Live => DestroyKey::WriteTombstone,
        KeyState::Destroyed => DestroyKey::AlreadyDestroyed,
    },
))]
pub fn destroy(state: KeyState) -> DestroyKey {
    match state {
        KeyState::Absent | KeyState::Live => DestroyKey::WriteTombstone,
        KeyState::Destroyed => DestroyKey::AlreadyDestroyed,
    }
}

/// Where a generation stands, over the serving region's slot and the recovery region's (Pass L X13-g'').
///
/// `Destroyed` and `Absent` differ so that [`crate::database_keys::DatabaseKeys`] can mint without a gap and end the
/// destruction of a series without a listing.
#[cfg_attr(verus_keep_ghost, verus_verify)]
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum RegionalKey {
    Absent,
    Live,
    /// The serving region holds the tombstone and the recovery region is not known to, so a readable copy may be left there.
    /// It is not destroyed until a destroy reaches every region.
    Destroying,
    /// Destroyed in every region.
    Destroyed,
}

/// The serving slot decides a generation until it holds the tombstone. From then on only a tombstone read in the
/// recovery slot makes it destroyed, and an unread recovery slot never does.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    (out == RegionalKey::Destroyed) == (serving == KeyState::Destroyed && recovery == Some(KeyState::Destroyed)),
    (out == RegionalKey::Live) == (serving == KeyState::Live),
    (out == RegionalKey::Absent) == (serving == KeyState::Absent),
))]
pub fn regional(serving: KeyState, recovery: Option<KeyState>) -> RegionalKey {
    match serving {
        KeyState::Absent => RegionalKey::Absent,
        KeyState::Live => RegionalKey::Live,
        KeyState::Destroyed => match recovery {
            Some(KeyState::Destroyed) => RegionalKey::Destroyed,
            _ => RegionalKey::Destroying,
        },
    }
}

/// What the recovery slot's read says of a generation that the serving slot holds, after the recovery slot refused a
/// create-only write.
#[cfg_attr(verus_keep_ghost, verus_verify)]
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum MirrorKey {
    Held,
    RefuseDestroyed,
    /// The slot holds another object, or lost the one that refused the write.
    Diverged,
}

/// `recovery` is the slot as read after it refused the write, and `same` says that it holds the serving slot's bytes.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    (out == MirrorKey::Held) == (recovery == KeyState::Live && same),
    (out == MirrorKey::RefuseDestroyed) == (recovery == KeyState::Destroyed),
))]
pub fn mirror(recovery: KeyState, same: bool) -> MirrorKey {
    match recovery {
        KeyState::Live => if same { MirrorKey::Held } else { MirrorKey::Diverged },
        KeyState::Destroyed => MirrorKey::RefuseDestroyed,
        KeyState::Absent => MirrorKey::Diverged,
    }
}

#[cfg(verus_keep_ghost)]
verus! {
    pub open spec fn state_tag(state: KeyState) -> nat {
        match state {
            KeyState::Absent => 0,
            KeyState::Live => 1,
            KeyState::Destroyed => 2,
        }
    }

    // lean-link: key_state = RTDB.Erase.Keys.creation_tag
    pub open spec fn creation_tag(state_tag: nat) -> nat {
        if state_tag == 0 { 0 } else if state_tag == 1 { 1 } else { 2 }
    }

    // lean-link: key_state = RTDB.Erase.Keys.destruction_tag
    pub open spec fn destruction_tag(state_tag: nat) -> nat {
        if state_tag < 2 { 0 } else { 1 }
    }
}

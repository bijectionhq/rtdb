//! Which keys a pattern of a key home covers, and what the encryption context of a KMS key tells.
//!
//! `verification/verus/w40_c03_steps` mounts this file, and `rust/crates/iam` verifies it in place.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(crate) enum Home {
    Rtdb,
    Log,
}

/// Which keys of a home a pattern covers.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(crate) enum Keys {
    /// Every key of the home.
    All(Home),
    /// The keys of the fork families, and their custody keys below them.
    Lineages,
    Custody,
    Keyrings,
    LineageKeks,
    /// The token keys of the databases, `<database id>/<generation>`. The id is 64 hex digits, which no directory's name matches.
    Tokens,
    Recovery,
    Segments,
    LogKeks,
    /// The due signing keys of every pool of the cell.
    EveryDueSigning,
    /// The due signing keys of the pool that the statements are bound to.
    DueSigning,
    SessionState,
}

/// What a KMS key wraps, told by the encryption context.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(crate) enum Wrapping {
    /// The token keys and the keys of the recovery buckets, which `BucketKeyService` wraps.
    Generations,
    /// The keys that Logkeeper's `AwsKms` wraps: every KEK, and the session-state and due signing keys.
    PoolKeys,
    /// The due signing keys alone.
    DueSigning,
}

/// A directory of RTDB's home whose every key one pattern covers.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(crate) enum Directory {
    Lineages,
    Keyrings,
    LineageKeks,
    Recovery,
}

/// The keys of the log's home.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(crate) enum LogKeys {
    Segments,
    Keks,
}

/// The keys whose path names a cell and a pool.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(crate) enum PoolKeys {
    EveryDueSigning,
    DueSigning,
    SessionState,
}

/// Where the keys of a pattern lie below `keys/<domain>/`.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(crate) enum Area {
    Whole,
    Directory(Directory),
    Custody,
    Tokens,
    Log(LogKeys),
    Pool(PoolKeys),
}

#[cfg(verus_keep_ghost)]
verus! {

/// The keys lie in the home of the log.
pub(crate) open spec fn of_log(keys: Keys) -> bool {
    keys is Segments || keys is LogKeks || keys == Keys::All(Home::Log)
}

/// The pattern names the one pool that its statement is bound to.
pub(crate) open spec fn of_one_pool(keys: Keys) -> bool {
    keys is DueSigning || keys is SessionState
}

pub(crate) open spec fn area(keys: Keys) -> Area {
    match keys {
        Keys::All(_) => Area::Whole,
        Keys::Lineages => Area::Directory(Directory::Lineages),
        Keys::Custody => Area::Custody,
        Keys::Keyrings => Area::Directory(Directory::Keyrings),
        Keys::LineageKeks => Area::Directory(Directory::LineageKeks),
        Keys::Tokens => Area::Tokens,
        Keys::Recovery => Area::Directory(Directory::Recovery),
        Keys::Segments => Area::Log(LogKeys::Segments),
        Keys::LogKeks => Area::Log(LogKeys::Keks),
        Keys::EveryDueSigning => Area::Pool(PoolKeys::EveryDueSigning),
        Keys::DueSigning => Area::Pool(PoolKeys::DueSigning),
        Keys::SessionState => Area::Pool(PoolKeys::SessionState),
    }
}

}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out is Log <==> of_log(keys)))]
pub(crate) fn home_of(keys: Keys) -> Home {
    match keys {
        Keys::All(home) => home,
        Keys::Segments | Keys::LogKeks => Home::Log,
        Keys::Lineages | Keys::Custody | Keys::Keyrings | Keys::LineageKeks | Keys::Tokens | Keys::Recovery | Keys::EveryDueSigning
            | Keys::DueSigning | Keys::SessionState => Home::Rtdb,
    }
}

/// Whether the pattern can be rendered only for a pool.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> of_one_pool(keys)))]
pub(crate) fn needs_pool(keys: Keys) -> bool {
    match keys {
        Keys::DueSigning | Keys::SessionState => true,
        Keys::All(_) | Keys::Lineages | Keys::Custody | Keys::Keyrings | Keys::LineageKeks | Keys::Tokens | Keys::Recovery
            | Keys::Segments | Keys::LogKeks | Keys::EveryDueSigning => false,
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == area(keys)))]
pub(crate) fn area_of(keys: Keys) -> Area {
    match keys {
        Keys::All(_) => Area::Whole,
        Keys::Lineages => Area::Directory(Directory::Lineages),
        Keys::Custody => Area::Custody,
        Keys::Keyrings => Area::Directory(Directory::Keyrings),
        Keys::LineageKeks => Area::Directory(Directory::LineageKeks),
        Keys::Tokens => Area::Tokens,
        Keys::Recovery => Area::Directory(Directory::Recovery),
        Keys::Segments => Area::Log(LogKeys::Segments),
        Keys::LogKeks => Area::Log(LogKeys::Keks),
        Keys::EveryDueSigning => Area::Pool(PoolKeys::EveryDueSigning),
        Keys::DueSigning => Area::Pool(PoolKeys::DueSigning),
        Keys::SessionState => Area::Pool(PoolKeys::SessionState),
    }
}

/// Whether the entry that names the storage domain is the one of `BucketKeyService`. Logkeeper's `AwsKms` has its own.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> wrapping is Generations))]
pub(crate) fn names_domain(wrapping: Wrapping) -> bool {
    match wrapping {
        Wrapping::Generations => true,
        Wrapping::PoolKeys | Wrapping::DueSigning => false,
    }
}

/// Whether the context has to tell some of the keys that a service wraps from its others.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> wrapping is DueSigning))]
pub(crate) fn names_purpose(wrapping: Wrapping) -> bool {
    match wrapping {
        Wrapping::DueSigning => true,
        Wrapping::Generations | Wrapping::PoolKeys => false,
    }
}

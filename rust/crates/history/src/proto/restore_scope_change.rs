//! The numbered fields of controls.proto. A tag selects a field independently of its wire type.
//! The field reader checks that type, including on repeated fields.
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(crate) struct RestoredCutSeal {
    pub frame_digest: Option<Vec<u8>>,
    pub sealed: Option<Vec<u8>>,
    pub frame: Option<Vec<u8>>,
}

pub(crate) struct RestoreGenesis {}
pub(crate) struct RestoreLoss {}

pub(crate) enum Proof {
    Genesis(RestoreGenesis),
    Exact(RestoredCutSeal),
    ForkBirth(Vec<u8>),
    DeclaredLoss(RestoreLoss),
}

/// Only consecutive occurrences of the same message arm of a oneof merge.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures match prior {
    Some(Proof::Exact(seal)) => out == seal,
    _ => (out.frame_digest is None) && (out.sealed is None) && (out.frame is None),
}))]
pub(super) fn prior_seal(prior: Option<Proof>) -> RestoredCutSeal {
    match prior {
        Some(Proof::Exact(seal)) => seal,
        _ => RestoredCutSeal { frame_digest: None, sealed: None, frame: None },
    }
}

pub(super) enum Record {
    Cap,
    Position,
    At,
    Root,
    Scope,
    PreviousMarker,
    MarkerTime,
}

#[cfg(verus_keep_ghost)]
verus! {

pub(super) closed spec fn record_code(field: Record) -> int {
    match field {
        Record::Cap => 1int * 8 + 0,
        Record::Position => 2int * 8 + 0,
        Record::At => 3int * 8 + 0,
        Record::Root => 4int * 8 + 2,
        Record::Scope => 6int * 8 + 2,
        Record::PreviousMarker => 7int * 8 + 0,
        Record::MarkerTime => 8int * 8 + 0,
    }
}

}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == record_code(field)))]
pub(super) fn record_key(field: Record) -> u8 {
    match field {
        Record::Cap => 8,
        Record::Position => 16,
        Record::At => 24,
        Record::Root => 34,
        Record::Scope => 50,
        Record::PreviousMarker => 56,
        Record::MarkerTime => 64,
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out is None <==> tag == 0 || tag == 5 || tag > 8,
    out matches Some(field) ==> record_code(field) / 8 == tag,
))]
pub(super) fn record_field(tag: u32) -> Option<Record> {
    match tag {
        1 => Some(Record::Cap),
        2 => Some(Record::Position),
        3 => Some(Record::At),
        4 => Some(Record::Root),
        6 => Some(Record::Scope),
        7 => Some(Record::PreviousMarker),
        8 => Some(Record::MarkerTime),
        _ => None,
    }
}

pub(super) enum Scope {
    Database,
    RetryDigest,
    Predecessor,
    Successor,
    Pool,
    Cell,
    CutTime,
}

#[cfg(verus_keep_ghost)]
verus! {

pub(super) closed spec fn scope_code(field: Scope) -> int {
    match field {
        Scope::Database => 1int * 8 + 2,
        Scope::RetryDigest => 2int * 8 + 2,
        Scope::Predecessor => 3int * 8 + 0,
        Scope::Successor => 4int * 8 + 0,
        Scope::Pool => 5int * 8 + 2,
        Scope::Cell => 6int * 8 + 2,
        Scope::CutTime => 7int * 8 + 0,
    }
}

}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == scope_code(field)))]
pub(super) fn scope_key(field: Scope) -> u8 {
    match field {
        Scope::Database => 10,
        Scope::RetryDigest => 18,
        Scope::Predecessor => 24,
        Scope::Successor => 32,
        Scope::Pool => 42,
        Scope::Cell => 50,
        Scope::CutTime => 56,
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out is None <==> tag == 0 || tag > 7,
    out matches Some(field) ==> scope_code(field) / 8 == tag,
))]
pub(super) fn scope_field(tag: u32) -> Option<Scope> {
    match tag {
        1 => Some(Scope::Database),
        2 => Some(Scope::RetryDigest),
        3 => Some(Scope::Predecessor),
        4 => Some(Scope::Successor),
        5 => Some(Scope::Pool),
        6 => Some(Scope::Cell),
        7 => Some(Scope::CutTime),
        _ => None,
    }
}

pub(super) enum Evidence {
    Genesis,
    Exact,
    ForkBirth,
    DeclaredLoss,
}

#[cfg(verus_keep_ghost)]
verus! {

pub(super) closed spec fn evidence_code(field: Evidence) -> int {
    match field {
        Evidence::Genesis => 8int * 8 + 2,
        Evidence::Exact => 9int * 8 + 2,
        Evidence::ForkBirth => 10int * 8 + 2,
        Evidence::DeclaredLoss => 11int * 8 + 2,
    }
}

}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == evidence_code(field)))]
pub(super) fn evidence_key(field: Evidence) -> u8 {
    match field {
        Evidence::Genesis => 66,
        Evidence::Exact => 74,
        Evidence::ForkBirth => 82,
        Evidence::DeclaredLoss => 90,
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out is None <==> tag < 8 || tag > 11,
    out matches Some(field) ==> evidence_code(field) / 8 == tag,
))]
pub(super) fn evidence_field(tag: u32) -> Option<Evidence> {
    match tag {
        8 => Some(Evidence::Genesis),
        9 => Some(Evidence::Exact),
        10 => Some(Evidence::ForkBirth),
        11 => Some(Evidence::DeclaredLoss),
        _ => None,
    }
}

pub(super) enum Seal {
    FrameDigest,
    Sealed,
    Frame,
}

#[cfg(verus_keep_ghost)]
verus! {

pub(super) closed spec fn seal_code(field: Seal) -> int {
    match field {
        Seal::FrameDigest => 1int * 8 + 2,
        Seal::Sealed => 2int * 8 + 2,
        Seal::Frame => 3int * 8 + 2,
    }
}

}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == seal_code(field)))]
pub(super) fn seal_key(field: Seal) -> u8 {
    match field {
        Seal::FrameDigest => 10,
        Seal::Sealed => 18,
        Seal::Frame => 26,
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out is None <==> tag == 0 || tag > 3,
    out matches Some(field) ==> seal_code(field) / 8 == tag,
))]
pub(super) fn seal_field(tag: u32) -> Option<Seal> {
    match tag {
        1 => Some(Seal::FrameDigest),
        2 => Some(Seal::Sealed),
        3 => Some(Seal::Frame),
        _ => None,
    }
}

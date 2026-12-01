//! Pure Verus-checked Store blind writer fence admission for
//! `BranchIndex::require_store_writer`.
//!
//! EVERY VERUS ANNOTATION IS `cfg`-GATED ON `verus_keep_ghost`.
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[derive(Clone, Copy)]
#[cfg_attr(not(verus_keep_ghost), derive(Debug, PartialEq, Eq))]
pub struct CurrentWriter {
    pub epoch: u64,
    pub writer: Option<[u8; 16]>,
    pub generation: u64,
    pub claim: Option<[u8; 16]>,
}

#[derive(Clone, Copy)]
#[cfg_attr(not(verus_keep_ghost), derive(Debug, PartialEq, Eq))]
pub struct RequestedWriter {
    pub incarnation: [u8; 16],
    pub epoch: u64,
    pub writer: Option<[u8; 16]>,
    pub generation: u64,
    pub claim: [u8; 16],
}

#[cfg_attr(verus_keep_ghost, verus_spec(eq => ensures eq == (a@ == b@)))]
pub fn eq_bytes_16(a: &[u8; 16], b: &[u8; 16]) -> bool {
    let mut i: usize = 0;
    #[cfg_attr(verus_keep_ghost, verus_spec(invariant
        i <= 16,
        forall|j: int| 0 <= j < i ==> a@[j] == b@[j],
        decreases 16 - i,
    ))]
    while i < 16 {
        if a[i] != b[i] {
            return false;
        }
        i += 1;
    }
    #[cfg(verus_keep_ghost)]
    proof! {
        assert(a@ =~= b@);
    }
    true
}

#[cfg(verus_keep_ghost)]
verus! {

pub open spec fn admits_store_writer_spec(
    head_incarnation: Seq<u8>,
    current: Option<CurrentWriter>,
    requested: Option<RequestedWriter>,
) -> bool {
    match (current, requested) {
        (None, None) => true,
        (Some(cur), Some(req)) => {
            &&& req.incarnation@ == head_incarnation
            &&& cur.writer matches Some(cw)
            &&& req.writer matches Some(rw)
            &&& cw@ == rw@
            &&& cur.epoch == req.epoch
            &&& req.generation == cur.generation
            &&& cur.claim matches Some(cc)
            &&& cc@ == req.claim@
        },
        _ => false,
    }
}

} // verus!

/// Exact blind writer fence check enforced by `BranchIndex::require_store_writer`
/// before any `rtdb.store.v1.Append` is resolved or ordered.
#[cfg_attr(verus_keep_ghost, verus_spec(admitted => ensures
    admitted == admits_store_writer_spec(head_incarnation@, current, requested),
))]
pub fn admits_store_writer(
    head_incarnation: &[u8; 16],
    current: Option<CurrentWriter>,
    requested: Option<RequestedWriter>,
) -> bool {
    match (current, requested) {
        (None, None) => true,
        (Some(cur), Some(req)) => {
            if !eq_bytes_16(&req.incarnation, head_incarnation) {
                return false;
            }
            if cur.epoch != req.epoch || req.generation != cur.generation {
                return false;
            }
            let cur_writer = match cur.writer {
                Some(w) => w,
                None => return false,
            };
            let req_writer = match req.writer {
                Some(w) => w,
                None => return false,
            };
            if !eq_bytes_16(&cur_writer, &req_writer) {
                return false;
            }
            let cur_claim = match cur.claim {
                Some(c) => c,
                None => return false,
            };
            eq_bytes_16(&cur_claim, &req.claim)
        },
        _ => false,
    }
}

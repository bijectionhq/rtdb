#![feature(proc_macro_hygiene)]

extern crate self as rtdb_storage_encoding;
extern crate self as rtdb_value;
extern crate self as rtdb_domain;

// Mount the same typed refusal path as the public retry API.
extern crate self as serde_json;
#[path = "../error_codes/carried.rs"]
mod carried;
pub use carried::Value;

#[path = "../../../rust/crates/value/src/outcome.rs"]
pub mod outcome;
#[path = "../../../rust/crates/value/src/ending.rs"]
pub mod ending;
#[path = "../../../rust/crates/value/src/error/kind.rs"]
pub mod kind;
use kind::Overload;
#[path = "../../../rust/crates/value/src/error_w43_step.rs"]
mod error_w43_step;
#[path = "../../../rust/crates/value/src/error_w46_step.rs"]
mod error_w46_step;
#[path = "../../../rust/crates/value/src/error/names.rs"]
mod names;
use names::ROW_PAGE_UNBOUNDED;
#[path = "../../../rust/crates/value/src/error/same_kind.rs"]
pub mod same_kind;
#[path = "../../../rust/crates/value/src/error/public.rs"]
pub mod public;
#[path = "../../../rust/crates/value/src/error/code.rs"]
pub mod code;
#[path = "../../../rust/crates/value/src/error/key.rs"]
pub mod key;
#[path = "../../../rust/crates/value/src/error/diagnostics.rs"]
pub mod diagnostics;
#[path = "../../../rust/crates/value/src/error/reading.rs"]
pub mod reading;
#[path = "../../../rust/crates/value/src/error/anomaly.rs"]
pub mod anomaly;

pub use code::Code;
pub use diagnostics::Diagnostics;
pub use key::Key;
pub use kind::Kind;
pub use outcome::OutcomeEffect;
pub mod error {
    pub use crate::{Code, public, same_kind};
    pub use crate::kind::{
        BusyKind, ConflictKind, ForbiddenKind, IncorrectKind, InterruptedKind, Kind, LimitKind, Overload,
        RouteRefusal, UnavailableKind,
    };
    pub use crate::anomaly::{Anomaly, Result, Wording};
}

#[path = "../../../rust/crates/scalar/src/big_endian.rs"]
mod big_endian;

#[path = "../../../rust/crates/scalar/src/timestamp.rs"]
mod timestamp;
#[path = "../../../rust/crates/scalar/src/lawful_keys.rs"]
mod lawful_keys;
#[path = "../../../rust/crates/scalar/src/timestamp_order.rs"]
mod timestamp_order;

mod hash { pub type Digest = [u8; 32]; }
mod hashing;

#[path = "../../../rust/crates/value/src/framing.rs"]
mod framing;

#[path = "../../../rust/crates/storage-encoding/src/domain_hash.rs"]
mod domain_hash;

#[path = "../../../rust/crates/domain/src/retry_identity/ledger.rs"]
mod ledger;

#[path = "../../../rust/crates/domain/src/retry_identity/receipt.rs"]
mod receipt;
#[path = "../../../rust/crates/domain/src/retry_identity/checked.rs"]
mod checked;

#[path = "../../../rust/crates/frame-evidence/src/frame_header/plain_commitment.rs"]
mod plain_commitment;

#[path = "../../../rust/crates/domain/src/tenant/layout.rs"]
pub mod identity;
mod tenant { pub use crate::identity as layout; }

#[path = "../../../rust/crates/domain/src/birth_terms/audience/layout.rs"]
mod audience;

#[path = "../../../rust/crates/trust/src/actor/layout.rs"]
mod actor;

use vstd::prelude::*;

verus! {

/// Two principals or two keys of one receipt key are one, unless the hash collides on the two inputs that were hashed.
proof fn receipt_binds(domain: Seq<u8>, p: Seq<u8>, k: Seq<u8>, q: Seq<u8>, l: Seq<u8>)
    requires
        p.len() == 32, q.len() == 32,
        receipt::receipt_layout(domain, p, k) == receipt::receipt_layout(domain, q, l),
    ensures p == q, k == l,
{
    let left = receipt::receipt_layout(domain, p, k);
    let right = receipt::receipt_layout(domain, q, l);
    let n = domain.len() as int;
    assert(left.subrange(n, n + 32) =~= p);
    assert(right.subrange(n, n + 32) =~= q);
    assert(left.skip(n + 33) =~= k);
    assert(right.skip(n + 33) =~= l);
}

/// Under one salt or two of one length, two hidden digests are one, unless the hash collides on the two inputs.
proof fn salted_binds(domain: Seq<u8>, s: Seq<u8>, a: Seq<u8>, t: Seq<u8>, b: Seq<u8>)
    requires
        s.len() == 32, t.len() == 32,
        domain + audience::salted_layout(s, a) == domain + audience::salted_layout(t, b),
    ensures s == t, a == b,
{
    let left = domain + audience::salted_layout(s, a);
    let right = domain + audience::salted_layout(t, b);
    let n = domain.len() as int;
    assert(left.subrange(n, n + 32) =~= s);
    assert(right.subrange(n, n + 32) =~= t);
    assert(left.skip(n + 32) =~= a);
    assert(right.skip(n + 32) =~= b);
}

}

fn main() {}

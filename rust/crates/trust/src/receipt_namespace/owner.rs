//! The bytes a receipt namespace hashes for its owner.
//!
//! Every name follows its length and every key or incarnation has one width, so two owners never share a string. The
//! layouts are the codes of Lean `RTDB.Transaction.ReplyHashes`. The Verus area is `reply_inputs`.

#![allow(unexpected_cfgs)]

use rtdb_value::{framing::Framing, hash::Digest, hashing::Hashing};

#[cfg(all(verus_keep_ghost, not(feature = "verus")))]
use rtdb_value::{framing::{framed_layout, option_layout, tagged_layout}, hashing::sha256};
#[cfg(all(verus_keep_ghost, not(feature = "verus")))]
use vstd::prelude::*;

/// An owner by the bytes of its names.
pub(super) enum Parts<'a> {
    Account { name: &'a [u8], incarnation: Option<&'a [u8; 16]> },
    Oidc { issuer: &'a [u8], subject: &'a [u8] },
    Member { cell: &'a [u8], key: &'a [u8; 32] },
    Pool { pool: &'a [u8], key: &'a [u8; 32] },
    Operator { root: &'a [u8], key: &'a [u8; 32] },
}

#[cfg(all(verus_keep_ghost, not(feature = "verus")))]
verus! {

// Tag 0 was a local name without its incarnation. No owner writes it.
// lean-link: decision_encoding = RTDB.Transaction.ReplyHashes.account
pub open spec fn account_layout(name: Seq<u8>, incarnation: Option<Seq<u8>>) -> Seq<u8> {
    tagged_layout(3u8, framed_layout(name) + option_layout(incarnation))
}

// lean-link: decision_encoding = RTDB.Transaction.ReplyHashes.oidc
pub open spec fn oidc_layout(issuer: Seq<u8>, subject: Seq<u8>) -> Seq<u8> {
    tagged_layout(1u8, framed_layout(issuer) + framed_layout(subject))
}

// lean-link: decision_encoding = RTDB.Transaction.ReplyHashes.member
pub open spec fn member_layout(cell: Seq<u8>, key: Seq<u8>) -> Seq<u8> {
    tagged_layout(2u8, framed_layout(cell) + key)
}

// lean-link: decision_encoding = RTDB.Transaction.ReplyHashes.credential
pub open spec fn pool_layout(pool: Seq<u8>, key: Seq<u8>) -> Seq<u8> {
    tagged_layout(0u8, framed_layout(pool) + key)
}

// lean-link: decision_encoding = RTDB.Transaction.ReplyHashes.credential
pub open spec fn operator_layout(root: Seq<u8>, key: Seq<u8>) -> Seq<u8> {
    tagged_layout(1u8, framed_layout(root) + key)
}

/// The first three owners are actors. The other two are credentials that name no actor, under a domain of their own.
pub(super) open spec fn owner_layout(actor: Seq<u8>, credential: Seq<u8>, owner: Parts<'_>) -> Seq<u8> {
    match owner {
        Parts::Account { name, incarnation } => actor + account_layout(
            name@, match incarnation { None => None, Some(incarnation) => Some(incarnation@) },
        ),
        Parts::Oidc { issuer, subject } => actor + oidc_layout(issuer@, subject@),
        Parts::Member { cell, key } => actor + member_layout(cell@, key@),
        Parts::Pool { pool, key } => credential + pool_layout(pool@, key@),
        Parts::Operator { root, key } => credential + operator_layout(root@, key@),
    }
}

} // verus!

#[cfg_attr(all(verus_keep_ghost, not(feature = "verus")), verus_spec(out => ensures out@ == sha256(owner_layout(actor@, credential@, owner))))]
pub(super) fn digest(actor: &[u8], credential: &[u8], owner: Parts<'_>) -> Digest {
    let input = match &owner {
        Parts::Account { name, incarnation } => {
            let mut input = Framing::new(actor);
            input.tag(3);
            input.bytes(*name);
            match incarnation {
                None => input.tag(0),
                Some(incarnation) => {
                    input.tag(1);
                    input.fixed(*incarnation);
                }
            }
            #[cfg(all(verus_keep_ghost, not(feature = "verus")))]
            proof! { assert(input@ =~= owner_layout(actor@, credential@, owner)); }
            input
        }
        Parts::Oidc { issuer, subject } => {
            let mut input = Framing::new(actor);
            input.tag(1);
            input.bytes(*issuer);
            input.bytes(*subject);
            #[cfg(all(verus_keep_ghost, not(feature = "verus")))]
            proof! { assert(input@ =~= owner_layout(actor@, credential@, owner)); }
            input
        }
        Parts::Member { cell, key } => {
            let mut input = Framing::new(actor);
            input.tag(2);
            input.bytes(*cell);
            input.fixed(*key);
            #[cfg(all(verus_keep_ghost, not(feature = "verus")))]
            proof! { assert(input@ =~= owner_layout(actor@, credential@, owner)); }
            input
        }
        Parts::Pool { pool, key } => {
            let mut input = Framing::new(credential);
            input.tag(0);
            input.bytes(*pool);
            input.fixed(*key);
            #[cfg(all(verus_keep_ghost, not(feature = "verus")))]
            proof! { assert(input@ =~= owner_layout(actor@, credential@, owner)); }
            input
        }
        Parts::Operator { root, key } => {
            let mut input = Framing::new(credential);
            input.tag(1);
            input.bytes(*root);
            input.fixed(*key);
            #[cfg(all(verus_keep_ghost, not(feature = "verus")))]
            proof! { assert(input@ =~= owner_layout(actor@, credential@, owner)); }
            input
        }
    };
    let bytes = input.into_bytes();
    Hashing::new(bytes.as_slice()).finish()
}

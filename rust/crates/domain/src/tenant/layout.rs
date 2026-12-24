//! The bytes by which a hash takes a stable identity.
//!
//! The digest of an audience that a birth signs and every digest of an actor use this one layout. Every name follows its
//! length, and an incarnation and a key digest have one width, so two identities never share a string: Lean
//! `RTDB.Cell.AudienceBytes.audience_binds`. The Verus area is `reply_inputs`.

#![allow(unexpected_cfgs)]

use rtdb_value::framing::Framing;

#[cfg(verus_keep_ghost)]
use rtdb_value::framing::{framed_layout, tagged_layout};
#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// An identity by the bytes of its names.
pub enum Identity<'a> {
    Local { realm: &'a [u8], subject: &'a [u8], incarnation: &'a [u8; 16] },
    Oidc { issuer: &'a [u8], subject: &'a [u8] },
    Key { cell: &'a [u8], digest: &'a [u8; 32] },
}

#[cfg(verus_keep_ghost)]
verus! {

// lean-link: decision_encoding = RTDB.Cell.AudienceBytes.Identity.enc
pub open spec fn local_member_layout(realm: Seq<u8>, subject: Seq<u8>, incarnation: Seq<u8>) -> Seq<u8> {
    tagged_layout(0u8, framed_layout(realm) + (framed_layout(subject) + incarnation))
}

// lean-link: decision_encoding = RTDB.Cell.AudienceBytes.Identity.enc
pub open spec fn oidc_member_layout(issuer: Seq<u8>, subject: Seq<u8>) -> Seq<u8> {
    tagged_layout(1u8, framed_layout(issuer) + framed_layout(subject))
}

// lean-link: decision_encoding = RTDB.Cell.AudienceBytes.Identity.enc
pub open spec fn key_member_layout(cell: Seq<u8>, digest: Seq<u8>) -> Seq<u8> {
    tagged_layout(2u8, framed_layout(cell) + digest)
}

pub open spec fn identity_bytes<'a>() -> spec_fn(Identity<'a>) -> Seq<u8> {
    |identity: Identity<'a>| match identity {
        Identity::Local { realm, subject, incarnation } => local_member_layout(realm@, subject@, incarnation@),
        Identity::Oidc { issuer, subject } => oidc_member_layout(issuer@, subject@),
        Identity::Key { cell, digest } => key_member_layout(cell@, digest@),
    }
}

} // verus!

#[cfg_attr(verus_keep_ghost, verus_spec(ensures final(to)@ == old(to)@ + identity_bytes()(*identity)))]
pub fn put_identity(to: &mut Framing, identity: &Identity<'_>) {
    match identity {
        Identity::Local { realm, subject, incarnation } => {
            to.tag(0);
            to.bytes(*realm);
            to.bytes(*subject);
            to.fixed(*incarnation);
        }
        Identity::Oidc { issuer, subject } => {
            to.tag(1);
            to.bytes(*issuer);
            to.bytes(*subject);
        }
        Identity::Key { cell, digest } => {
            to.tag(2);
            to.bytes(*cell);
            to.fixed(*digest);
        }
    }
    #[cfg(verus_keep_ghost)]
    proof! { assert(to@ =~= old(to)@ + identity_bytes()(*identity)); }
}

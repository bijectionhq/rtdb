//! The bytes that the digest of an audience hashes.
//!
//! Every name follows its length and every list its count, and an incarnation and a key digest have one width, so two
//! audiences never share a string: Lean `RTDB.Cell.AudienceBytes.audience_binds`. The Verus area is `reply_inputs`.

#![allow(unexpected_cfgs)]

use rtdb_value::{framing::Framing, hash::Digest, hashing::Hashing};

#[cfg(verus_keep_ghost)]
use rtdb_value::{
    framing::{all, count_layout, each, each_push, framed_layout, joined_layout, many_layout, tagged_layout},
    hashing::sha256,
};
#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// An identity by the bytes of its names.
pub(super) enum Identity<'a> {
    Local { realm: &'a [u8], subject: &'a [u8], incarnation: &'a [u8; 16] },
    Oidc { issuer: &'a [u8], subject: &'a [u8] },
    Key { cell: &'a [u8], digest: &'a [u8; 32] },
}

pub(super) struct Ceiling<'a> {
    pub(super) identity: Identity<'a>,
    pub(super) erase: bool,
    pub(super) export: bool,
}

/// Whom a database admits.
pub(super) enum Admits<'a> {
    None,
    Every,
    Only { identities: Vec<Identity<'a>>, ceilings: Vec<Ceiling<'a>> },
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

/// Bit 0 grants Erase and bit 1 grants Export.
pub open spec fn rights_code(erase: bool, export: bool) -> u8 {
    match (erase, export) {
        (false, false) => 0u8,
        (true, false) => 1u8,
        (false, true) => 2u8,
        (true, true) => 3u8,
    }
}

// lean-link: decision_encoding = RTDB.Cell.AudienceBytes.ceiling
pub open spec fn ceiling_layout(identity: Seq<u8>, rights: u8) -> Seq<u8> {
    identity + seq![rights]
}

// lean-link: decision_encoding = RTDB.Cell.AudienceBytes.Audience.enc
pub open spec fn restricted_layout(identities: Seq<Seq<u8>>, ceilings: Seq<Seq<u8>>) -> Seq<u8> {
    tagged_layout(2u8, many_layout(identities) + many_layout(ceilings))
}

pub(super) open spec fn identity_bytes<'a>() -> spec_fn(Identity<'a>) -> Seq<u8> {
    |identity: Identity<'a>| match identity {
        Identity::Local { realm, subject, incarnation } => local_member_layout(realm@, subject@, incarnation@),
        Identity::Oidc { issuer, subject } => oidc_member_layout(issuer@, subject@),
        Identity::Key { cell, digest } => key_member_layout(cell@, digest@),
    }
}

pub(super) open spec fn ceiling_bytes<'a>() -> spec_fn(Ceiling<'a>) -> Seq<u8> {
    |ceiling: Ceiling<'a>| ceiling_layout(identity_bytes()(ceiling.identity), rights_code(ceiling.erase, ceiling.export))
}

pub(super) open spec fn admits_bytes(admits: Admits<'_>) -> Seq<u8> {
    match admits {
        Admits::None => seq![0u8],
        Admits::Every => seq![1u8],
        Admits::Only { identities, ceilings } =>
            restricted_layout(all(identities@, identity_bytes()), all(ceilings@, ceiling_bytes())),
    }
}

} // verus!

#[cfg_attr(verus_keep_ghost, verus_spec(ensures final(to)@ == old(to)@ + identity_bytes()(*identity)))]
fn put_identity(to: &mut Framing, identity: &Identity<'_>) {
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

#[cfg_attr(verus_keep_ghost, verus_spec(ensures final(to)@ == old(to)@ + ceiling_bytes()(*ceiling)))]
fn put_ceiling(to: &mut Framing, ceiling: &Ceiling<'_>) {
    put_identity(to, &ceiling.identity);
    to.tag(match (ceiling.erase, ceiling.export) {
        (false, false) => 0,
        (true, false) => 1,
        (false, true) => 2,
        (true, true) => 3,
    });
    #[cfg(verus_keep_ghost)]
    proof! { assert(to@ =~= old(to)@ + ceiling_bytes()(*ceiling)); }
}

#[cfg_attr(verus_keep_ghost, verus_spec(ensures final(to)@ == old(to)@ + many_layout(all(items@, identity_bytes()))))]
fn put_identities(to: &mut Framing, items: &[Identity<'_>]) {
    to.count(items.len());
    let mut i = 0usize;
    #[cfg(verus_keep_ghost)]
    proof! { assert(to@ =~= old(to)@ + count_layout(items@.len()) + joined_layout(each(items@, identity_bytes(), 0))); }
    #[cfg_attr(verus_keep_ghost, verus_spec(
        invariant
            i <= items@.len(),
            to@ == old(to)@ + count_layout(items@.len()) + joined_layout(each(items@, identity_bytes(), i as nat)),
        decreases items@.len() - i,
    ))]
    while i < items.len() {
        put_identity(to, &items[i]);
        #[cfg(verus_keep_ghost)]
        proof! {
            each_push(items@, identity_bytes(), i as nat);
            assert(to@ =~= old(to)@ + count_layout(items@.len()) + joined_layout(each(items@, identity_bytes(), i as nat + 1)));
        }
        i += 1;
    }
    #[cfg(verus_keep_ghost)]
    proof! { assert(to@ =~= old(to)@ + many_layout(all(items@, identity_bytes()))); }
}

#[cfg_attr(verus_keep_ghost, verus_spec(ensures final(to)@ == old(to)@ + many_layout(all(items@, ceiling_bytes()))))]
fn put_ceilings(to: &mut Framing, items: &[Ceiling<'_>]) {
    to.count(items.len());
    let mut i = 0usize;
    #[cfg(verus_keep_ghost)]
    proof! { assert(to@ =~= old(to)@ + count_layout(items@.len()) + joined_layout(each(items@, ceiling_bytes(), 0))); }
    #[cfg_attr(verus_keep_ghost, verus_spec(
        invariant
            i <= items@.len(),
            to@ == old(to)@ + count_layout(items@.len()) + joined_layout(each(items@, ceiling_bytes(), i as nat)),
        decreases items@.len() - i,
    ))]
    while i < items.len() {
        put_ceiling(to, &items[i]);
        #[cfg(verus_keep_ghost)]
        proof! {
            each_push(items@, ceiling_bytes(), i as nat);
            assert(to@ =~= old(to)@ + count_layout(items@.len()) + joined_layout(each(items@, ceiling_bytes(), i as nat + 1)));
        }
        i += 1;
    }
    #[cfg(verus_keep_ghost)]
    proof! { assert(to@ =~= old(to)@ + many_layout(all(items@, ceiling_bytes()))); }
}

/// The digest of whom a database admits.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out@ == sha256(domain@ + admits_bytes(*admits))))]
pub(super) fn digest(domain: &[u8], admits: &Admits<'_>) -> Digest {
    let mut input = Framing::new(domain);
    match admits {
        Admits::None => input.tag(0),
        Admits::Every => input.tag(1),
        Admits::Only { identities, ceilings } => {
            input.tag(2);
            put_identities(&mut input, identities.as_slice());
            put_ceilings(&mut input, ceilings.as_slice());
        }
    }
    #[cfg(verus_keep_ghost)]
    proof! { assert(input@ =~= domain@ + admits_bytes(*admits)); }
    let bytes = input.into_bytes();
    Hashing::new(bytes.as_slice()).finish()
}

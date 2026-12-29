//! The bytes that the digest of an audience hashes.
//!
//! Every list follows its count and every identity is told by `crate::tenant::layout`, so two audiences never share a
//! string: Lean `RTDB.Cell.AudienceBytes.audience_binds`. The Verus area `reply_inputs` supplies the hash model under `reply_inputs_model`.
//!
//! What a birth signs is that digest under a salt: [`under_salt`]. Lean `salted_binds` proves that whoever knows the salt
//! still learns the audience from it.

#![allow(unexpected_cfgs)]

use crate::tenant::layout::{Identity, put_identity};
use rtdb_storage_encoding::{hash::Digest, hashing::Hashing};
use rtdb_value::framing::Framing;

#[cfg(all(verus_keep_ghost, reply_inputs_model))]
use crate::tenant::layout::identity_bytes;
#[cfg(all(verus_keep_ghost, reply_inputs_model))]
use {rtdb_storage_encoding::hashing::sha256, rtdb_value::framing::{all, count_layout, each, each_push, joined_layout, many_layout, tagged_layout}};
#[cfg(all(verus_keep_ghost, reply_inputs_model))]
use vstd::prelude::*;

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

#[cfg(all(verus_keep_ghost, reply_inputs_model))]
verus! {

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

// lean-link: decision_encoding = RTDB.Cell.AudienceBytes.salted
pub open spec fn salted_layout(salt: Seq<u8>, hidden: Seq<u8>) -> Seq<u8> {
    salt + hidden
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

#[cfg_attr(all(verus_keep_ghost, reply_inputs_model), verus_spec(ensures final(to)@ == old(to)@ + ceiling_bytes()(*ceiling)))]
fn put_ceiling(to: &mut Framing, ceiling: &Ceiling<'_>) {
    put_identity(to, &ceiling.identity);
    to.tag(match (ceiling.erase, ceiling.export) {
        (false, false) => 0,
        (true, false) => 1,
        (false, true) => 2,
        (true, true) => 3,
    });
    #[cfg(all(verus_keep_ghost, reply_inputs_model))]
    proof! { assert(to@ =~= old(to)@ + ceiling_bytes()(*ceiling)); }
}

#[cfg_attr(all(verus_keep_ghost, reply_inputs_model), verus_spec(ensures final(to)@ == old(to)@ + many_layout(all(items@, identity_bytes()))))]
fn put_identities(to: &mut Framing, items: &[Identity<'_>]) {
    to.count(items.len());
    let mut i = 0usize;
    #[cfg(all(verus_keep_ghost, reply_inputs_model))]
    proof! {
        assert(to@ =~= old(to)@ + count_layout(items@.len()) + joined_layout(each(items@, identity_bytes(), 0))) by { reveal(joined_layout); }
    }
    #[cfg_attr(all(verus_keep_ghost, reply_inputs_model), verus_spec(
        invariant
            i <= items@.len(),
            to@ == old(to)@ + count_layout(items@.len()) + joined_layout(each(items@, identity_bytes(), i as nat)),
        decreases items@.len() - i,
    ))]
    while i < items.len() {
        put_identity(to, &items[i]);
        #[cfg(all(verus_keep_ghost, reply_inputs_model))]
        proof! {
            each_push(items@, identity_bytes(), i as nat);
            assert(to@ =~= old(to)@ + count_layout(items@.len()) + joined_layout(each(items@, identity_bytes(), i as nat + 1)));
        }
        i += 1;
    }
    #[cfg(all(verus_keep_ghost, reply_inputs_model))]
    proof! { assert(to@ =~= old(to)@ + many_layout(all(items@, identity_bytes()))); }
}

#[cfg_attr(all(verus_keep_ghost, reply_inputs_model), verus_spec(ensures final(to)@ == old(to)@ + many_layout(all(items@, ceiling_bytes()))))]
fn put_ceilings(to: &mut Framing, items: &[Ceiling<'_>]) {
    to.count(items.len());
    let mut i = 0usize;
    #[cfg(all(verus_keep_ghost, reply_inputs_model))]
    proof! {
        assert(to@ =~= old(to)@ + count_layout(items@.len()) + joined_layout(each(items@, ceiling_bytes(), 0))) by { reveal(joined_layout); }
    }
    #[cfg_attr(all(verus_keep_ghost, reply_inputs_model), verus_spec(
        invariant
            i <= items@.len(),
            to@ == old(to)@ + count_layout(items@.len()) + joined_layout(each(items@, ceiling_bytes(), i as nat)),
        decreases items@.len() - i,
    ))]
    while i < items.len() {
        put_ceiling(to, &items[i]);
        #[cfg(all(verus_keep_ghost, reply_inputs_model))]
        proof! {
            each_push(items@, ceiling_bytes(), i as nat);
            assert(to@ =~= old(to)@ + count_layout(items@.len()) + joined_layout(each(items@, ceiling_bytes(), i as nat + 1)));
        }
        i += 1;
    }
    #[cfg(all(verus_keep_ghost, reply_inputs_model))]
    proof! { assert(to@ =~= old(to)@ + many_layout(all(items@, ceiling_bytes()))); }
}

/// The digest of whom a database admits.
#[cfg_attr(all(verus_keep_ghost, reply_inputs_model), verus_spec(out => ensures out@ == sha256(domain@ + admits_bytes(*admits))))]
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
    #[cfg(all(verus_keep_ghost, reply_inputs_model))]
    proof! { assert(input@ =~= domain@ + admits_bytes(*admits)); }
    let bytes = input.into_bytes();
    Hashing::new(bytes.as_slice()).finish()
}

/// The digest of `hidden` that only a reader who knows `salt` can test.
#[cfg_attr(all(verus_keep_ghost, reply_inputs_model), verus_spec(out => ensures out@ == sha256(domain@ + salted_layout(salt@, hidden@))))]
pub(super) fn under_salt(domain: &[u8], salt: &[u8; 32], hidden: &[u8]) -> Digest {
    let mut input = Framing::new(domain);
    input.fixed(salt.as_slice());
    input.fixed(hidden);
    #[cfg(all(verus_keep_ghost, reply_inputs_model))]
    proof! { assert(input@ =~= domain@ + salted_layout(salt@, hidden@)); }
    let bytes = input.into_bytes();
    Hashing::new(bytes.as_slice()).finish()
}

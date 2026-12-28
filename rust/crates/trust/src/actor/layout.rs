//! The bytes that the digests over an actor hash.
//!
//! Each name follows its length, each list its count, and an identity is told by `rtdb_domain::tenant::layout`. A grant and an
//! authority are hashed under domains of their own. The Verus area is `reply_inputs`.

#![allow(unexpected_cfgs)]

use rtdb_domain::tenant::layout::{Identity, put_identity};
use rtdb_storage_encoding::{hash::Digest, hashing::Hashing};
use rtdb_value::framing::Framing;

#[cfg(all(verus_keep_ghost, reply_inputs_model))]
use rtdb_domain::tenant::layout::identity_bytes;
#[cfg(all(verus_keep_ghost, reply_inputs_model))]
use {rtdb_storage_encoding::hashing::sha256, rtdb_value::framing::{framed_layout, tagged_layout}};
#[cfg(all(verus_keep_ghost, reply_inputs_model))]
use vstd::prelude::*;

/// One configured grant entry of an account.
pub(super) struct Grant<'a> {
    pub(super) actor: Identity<'a>,
    /// The configured database key, a name or `*`.
    pub(super) database: &'a [u8],
    pub(super) rights: u16,
    pub(super) control: bool,
}

/// The credential or grant that an event was committed under.
pub(super) enum Authority<'a> {
    Configured(&'a [u8; 32]),
    Role(&'a [u8; 32]),
    Development(&'a [u8; 32]),
}

#[cfg(all(verus_keep_ghost, reply_inputs_model))]
verus! {

pub(super) open spec fn grant_layout(grant: Grant<'_>) -> Seq<u8> {
    identity_bytes()(grant.actor) + framed_layout(grant.database@)
        + seq![(grant.rights >> 8u16) as u8, grant.rights as u8]
        + seq![if grant.control { 1u8 } else { 0u8 }]
}

pub(super) open spec fn authority_layout(cell: Seq<u8>, authority: Authority<'_>) -> Seq<u8> {
    match authority {
        Authority::Configured(id) => tagged_layout(0u8, framed_layout(cell) + id@),
        Authority::Role(id) => tagged_layout(1u8, framed_layout(cell) + id@),
        Authority::Development(id) => tagged_layout(2u8, framed_layout(cell) + id@),
    }
}

} // verus!

#[cfg_attr(all(verus_keep_ghost, reply_inputs_model), verus_spec(out => ensures out@ == sha256(domain@ + identity_bytes()(*actor))))]
pub(super) fn of_actor(domain: &[u8], actor: &Identity<'_>) -> Digest {
    let mut input = Framing::new(domain);
    put_identity(&mut input, actor);
    let bytes = input.into_bytes();
    Hashing::new(bytes.as_slice()).finish()
}

/// The digest of a grant. Its account, its database key and all its contents count.
#[cfg_attr(all(verus_keep_ghost, reply_inputs_model), verus_spec(out => ensures out@ == sha256(domain@ + grant_layout(*grant))))]
pub(super) fn of_grant(domain: &[u8], grant: &Grant<'_>) -> Digest {
    let mut input = Framing::new(domain);
    put_identity(&mut input, &grant.actor);
    input.bytes(grant.database);
    input.tag((grant.rights >> 8u16) as u8);
    input.tag(grant.rights as u8);
    input.tag(if grant.control { 1 } else { 0 });
    #[cfg(all(verus_keep_ghost, reply_inputs_model))]
    proof! { assert(input@ =~= domain@ + grant_layout(*grant)); }
    let bytes = input.into_bytes();
    Hashing::new(bytes.as_slice()).finish()
}

/// The digest of the credential or grant of an event in `cell`.
#[cfg_attr(all(verus_keep_ghost, reply_inputs_model), verus_spec(out => ensures out@ == sha256(domain@ + authority_layout(cell@, authority))))]
pub(super) fn of_authority(domain: &[u8], cell: &[u8], authority: Authority<'_>) -> Digest {
    let mut input = Framing::new(domain);
    let id = match &authority {
        Authority::Configured(id) => { input.tag(0); *id }
        Authority::Role(id) => { input.tag(1); *id }
        Authority::Development(id) => { input.tag(2); *id }
    };
    input.bytes(cell);
    input.fixed(id);
    #[cfg(all(verus_keep_ghost, reply_inputs_model))]
    proof! { assert(input@ =~= domain@ + authority_layout(cell@, authority)); }
    let bytes = input.into_bytes();
    Hashing::new(bytes.as_slice()).finish()
}

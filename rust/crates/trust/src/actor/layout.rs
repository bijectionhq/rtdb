//! The bytes that the digests over an actor hash.
//!
//! Each name follows its length, each list its count, and an identity is told by `rtdb_domain::tenant::layout`. A grant and an
//! authority are hashed under domains of their own. The Verus area is `reply_inputs`.

#![allow(unexpected_cfgs)]

use rtdb_domain::tenant::layout::{Identity, put_identity};
use rtdb_value::{framing::Framing, hash::Digest, hashing::Hashing};

#[cfg(all(verus_keep_ghost, not(feature = "verus")))]
use rtdb_domain::tenant::layout::identity_bytes;
#[cfg(all(verus_keep_ghost, not(feature = "verus")))]
use rtdb_value::{
    framing::{all, count_layout, each, each_push, framed_layout, joined_layout, many_layout, tagged_layout},
    hashing::sha256,
};
#[cfg(all(verus_keep_ghost, not(feature = "verus")))]
use vstd::prelude::*;

/// The labels that a grant covers.
pub(super) enum Labels<'a> {
    All,
    Only { read: Vec<&'a [u8]>, write: Vec<&'a [u8]> },
}

/// One configured grant entry of an account.
pub(super) struct Grant<'a> {
    pub(super) actor: Identity<'a>,
    /// The configured database key, a name or `*`.
    pub(super) database: &'a [u8],
    pub(super) rights: u16,
    pub(super) labels: Labels<'a>,
    pub(super) control: bool,
}

/// The credential or grant that an event was committed under.
pub(super) enum Authority<'a> {
    Configured(&'a [u8; 32]),
    Capability(&'a [u8; 32]),
    Development(&'a [u8; 32]),
}

#[cfg(all(verus_keep_ghost, not(feature = "verus")))]
verus! {

pub(super) open spec fn label_bytes<'a>() -> spec_fn(&'a [u8]) -> Seq<u8> {
    |label: &'a [u8]| framed_layout(label@)
}

pub(super) open spec fn labels_layout(labels: Labels<'_>) -> Seq<u8> {
    match labels {
        Labels::All => seq![0u8],
        Labels::Only { read, write } =>
            tagged_layout(1u8, many_layout(all(read@, label_bytes())) + many_layout(all(write@, label_bytes()))),
    }
}

pub(super) open spec fn grant_layout(grant: Grant<'_>) -> Seq<u8> {
    identity_bytes()(grant.actor) + framed_layout(grant.database@)
        + seq![(grant.rights >> 8u16) as u8, grant.rights as u8]
        + labels_layout(grant.labels) + seq![if grant.control { 1u8 } else { 0u8 }]
}

pub(super) open spec fn authority_layout(cell: Seq<u8>, authority: Authority<'_>) -> Seq<u8> {
    match authority {
        Authority::Configured(id) => tagged_layout(0u8, framed_layout(cell) + id@),
        Authority::Capability(id) => tagged_layout(1u8, framed_layout(cell) + id@),
        Authority::Development(id) => tagged_layout(2u8, framed_layout(cell) + id@),
    }
}

} // verus!

#[cfg_attr(all(verus_keep_ghost, not(feature = "verus")), verus_spec(out => ensures out@ == sha256(domain@ + identity_bytes()(*actor))))]
pub(super) fn of_actor(domain: &[u8], actor: &Identity<'_>) -> Digest {
    let mut input = Framing::new(domain);
    put_identity(&mut input, actor);
    let bytes = input.into_bytes();
    Hashing::new(bytes.as_slice()).finish()
}

#[cfg_attr(all(verus_keep_ghost, not(feature = "verus")), verus_spec(ensures final(to)@ == old(to)@ + many_layout(all(items@, label_bytes()))))]
fn put_label_set(to: &mut Framing, items: &[&[u8]]) {
    to.count(items.len());
    let mut i = 0usize;
    #[cfg(all(verus_keep_ghost, not(feature = "verus")))]
    proof! { assert(to@ =~= old(to)@ + count_layout(items@.len()) + joined_layout(each(items@, label_bytes(), 0))); }
    #[cfg_attr(all(verus_keep_ghost, not(feature = "verus")), verus_spec(
        invariant
            i <= items@.len(),
            to@ == old(to)@ + count_layout(items@.len()) + joined_layout(each(items@, label_bytes(), i as nat)),
        decreases items@.len() - i,
    ))]
    while i < items.len() {
        to.bytes(items[i]);
        #[cfg(all(verus_keep_ghost, not(feature = "verus")))]
        proof! {
            each_push(items@, label_bytes(), i as nat);
            assert(to@ =~= old(to)@ + count_layout(items@.len()) + joined_layout(each(items@, label_bytes(), i as nat + 1)));
        }
        i += 1;
    }
    #[cfg(all(verus_keep_ghost, not(feature = "verus")))]
    proof! { assert(to@ =~= old(to)@ + many_layout(all(items@, label_bytes()))); }
}

#[cfg_attr(all(verus_keep_ghost, not(feature = "verus")), verus_spec(ensures final(to)@ == old(to)@ + labels_layout(*labels)))]
fn put_labels(to: &mut Framing, labels: &Labels<'_>) {
    match labels {
        Labels::All => to.tag(0),
        Labels::Only { read, write } => {
            to.tag(1);
            put_label_set(to, read.as_slice());
            put_label_set(to, write.as_slice());
        }
    }
    #[cfg(all(verus_keep_ghost, not(feature = "verus")))]
    proof! { assert(to@ =~= old(to)@ + labels_layout(*labels)); }
}

/// The digest of a grant. Its account, its database key and all its contents count.
#[cfg_attr(all(verus_keep_ghost, not(feature = "verus")), verus_spec(out => ensures out@ == sha256(domain@ + grant_layout(*grant))))]
pub(super) fn of_grant(domain: &[u8], grant: &Grant<'_>) -> Digest {
    let mut input = Framing::new(domain);
    put_identity(&mut input, &grant.actor);
    input.bytes(grant.database);
    input.tag((grant.rights >> 8u16) as u8);
    input.tag(grant.rights as u8);
    put_labels(&mut input, &grant.labels);
    input.tag(if grant.control { 1 } else { 0 });
    #[cfg(all(verus_keep_ghost, not(feature = "verus")))]
    proof! { assert(input@ =~= domain@ + grant_layout(*grant)); }
    let bytes = input.into_bytes();
    Hashing::new(bytes.as_slice()).finish()
}

/// The digest of the credential or grant of an event in `cell`.
#[cfg_attr(all(verus_keep_ghost, not(feature = "verus")), verus_spec(out => ensures out@ == sha256(domain@ + authority_layout(cell@, authority))))]
pub(super) fn of_authority(domain: &[u8], cell: &[u8], authority: Authority<'_>) -> Digest {
    let mut input = Framing::new(domain);
    let id = match &authority {
        Authority::Configured(id) => { input.tag(0); *id }
        Authority::Capability(id) => { input.tag(1); *id }
        Authority::Development(id) => { input.tag(2); *id }
    };
    input.bytes(cell);
    input.fixed(id);
    #[cfg(all(verus_keep_ghost, not(feature = "verus")))]
    proof! { assert(input@ =~= domain@ + authority_layout(cell@, authority)); }
    let bytes = input.into_bytes();
    Hashing::new(bytes.as_slice()).finish()
}

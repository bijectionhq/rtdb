//! Which header commits a token to signed verification, and which published key may judge it.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// The header fields that ask for more than one RSA signature by a published key.
#[derive(Clone, Copy)]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(crate) struct Extensions {
    pub(crate) critical: bool,
    pub(crate) key_url: bool,
    pub(crate) certificate_url: bool,
    pub(crate) own_key: bool,
    pub(crate) encrypted: bool,
    pub(crate) compressed: bool,
}

/// What a published key says of its use. `None` is a field that it leaves out, `Some(true)` one that allows RS256 signatures.
#[derive(Clone, Copy)]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(crate) struct KeyUse {
    pub(crate) algorithm: Option<bool>,
    pub(crate) purpose: Option<bool>,
    pub(crate) operations: Option<bool>,
}

#[cfg(verus_keep_ghost)]
verus! {
pub(crate) open spec fn plain(said: Extensions) -> bool {
    !said.critical && !said.key_url && !said.certificate_url && !said.own_key && !said.encrypted && !said.compressed
}

pub(crate) open spec fn allows(said: KeyUse) -> bool {
    said.algorithm != Some(false) && said.purpose != Some(false) && said.operations != Some(false)
}

pub(crate) open spec fn names_key(id: Option<usize>) -> bool {
    id matches Some(length) && length > 0
}
}

/// Whether a token without a readable header is refused. `object` says whether its first part is a JSON object, and is `None`
/// where that part is no JSON. Every other such token is opaque.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> object == Some(true)))]
pub(crate) fn unreadable_refused(object: Option<bool>) -> bool {
    match object { Some(object) => object, None => false }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> names_key(id)))]
pub(crate) fn key_named(id: Option<usize>) -> bool {
    match id { Some(length) => length > 0, None => false }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> !plain(said)))]
pub(crate) fn extended(said: Extensions) -> bool {
    said.critical || said.key_url || said.certificate_url || said.own_key || said.encrypted || said.compressed
}

/// Only RS256 access tokens in either spelling of the access-token media type qualify.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (rs256 && (short_type || full_type) && names_key(id) && plain(said)),
))]
pub(crate) fn header_admitted(
    rs256: bool, short_type: bool, full_type: bool, id: Option<usize>, said: Extensions,
) -> bool {
    rs256 && (short_type || full_type) && key_named(id) && !extended(said)
}

/// Only an omitted key restriction is silent. A present field of the wrong JSON type opposes use.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out is None <==> field is None,
        out == Some(true) <==> field == Some(Some(true)),
        out == Some(false) <==> field == Some(None) || field == Some(Some(false)),
))]
pub(crate) fn declared_use(field: Option<Option<bool>>) -> Option<bool> {
    match field {
        None => None,
        Some(None) => Some(false),
        Some(Some(allowed)) => Some(allowed),
    }
}

/// Whether a field that a key may leave out does not speak against it.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> stated != Some(false)))]
pub(crate) fn agrees(stated: Option<bool>) -> bool {
    match stated { Some(agrees) => agrees, None => true }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> allows(said)))]
pub(crate) fn verifies(said: KeyUse) -> bool {
    agrees(said.algorithm) && agrees(said.purpose) && agrees(said.operations)
}

/// Whether the key is an RSA key and the only one with its name.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> (!another && rsa)))]
pub(crate) fn sole_rsa(another: bool, rsa: bool) -> bool {
    !another && rsa
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> (!another && rsa && allows(said))))]
pub(crate) fn key_admitted(another: bool, rsa: bool, said: KeyUse) -> bool {
    sole_rsa(another, rsa) && verifies(said)
}

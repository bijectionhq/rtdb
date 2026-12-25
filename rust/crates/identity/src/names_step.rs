//! What the names of a certificate say, read byte by byte.
//!
//! The readers of X.509 hand over what a certificate carries as plain values: a URI, another name that they know, or one that
//! they do not understand. These steps say what each URI is, refuse what nobody knows, compare names only as wholes, and say
//! which peer a policy admits. The Verus area `certificate_names` proves this file.

#![allow(unexpected_cfgs)]
#![allow(clippy::indexing_slicing, reason = "Each place is compared with the length before it is read.")]

use std::cmp::Ordering;

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

use rtdb_value::lex;

use crate::pool_role::{Access, PoolKind, PoolRole, StatedAccess};

#[cfg_attr(verus_keep_ghost, verus_verify)]
pub const NODE: &[u8; 19] = b"urn:logkeeper:node:";
#[cfg_attr(verus_keep_ghost, verus_verify)]
pub const CELL: &[u8; 19] = b"urn:logkeeper:cell:";
#[cfg_attr(verus_keep_ghost, verus_verify)]
pub const POOL: &[u8; 19] = b"urn:logkeeper:pool:";
#[cfg_attr(verus_keep_ghost, verus_verify)]
pub const DOMAIN: &[u8; 21] = b"urn:logkeeper:domain:";
#[cfg_attr(verus_keep_ghost, verus_verify)]
pub const ZONE: &[u8; 19] = b"urn:logkeeper:zone:";
#[cfg_attr(verus_keep_ghost, verus_verify)]
pub const ACCESS: &[u8; 19] = b"urn:logkeeper:role:";
#[cfg_attr(verus_keep_ghost, verus_verify)]
pub const ROLE: &[u8; 14] = b"urn:rtdb:role:";
#[cfg_attr(verus_keep_ghost, verus_verify)]
pub const OPERATOR: &[u8; 18] = b"urn:rtdb:operator:";
#[cfg_attr(verus_keep_ghost, verus_verify)]
pub const CLIENT_CELL: &[u8; 21] = b"urn:rtdb:client-cell:";
#[cfg_attr(verus_keep_ghost, verus_verify)]
pub const CLIENT_POOL: &[u8; 21] = b"urn:rtdb:client-pool:";
/// What every URI of RTDB's own begins with. The letter case of a URI's scheme and namespace means nothing to others.
#[cfg_attr(verus_keep_ghost, verus_verify)]
pub const OURS: &[u8; 9] = b"urn:rtdb:";

#[cfg_attr(verus_keep_ghost, verus_verify)]
pub const FOLLOWER: &[u8; 8] = b"follower";
#[cfg_attr(verus_keep_ghost, verus_verify)]
pub const ANALYTICAL_READER: &[u8; 17] = b"analytical-reader";
#[cfg_attr(verus_keep_ghost, verus_verify)]
pub const WRITER: &[u8; 6] = b"writer";
#[cfg_attr(verus_keep_ghost, verus_verify)]
pub const READER: &[u8; 6] = b"reader";

/// One alternative name of a certificate.
#[derive(Clone, Copy)]
pub enum Name<'a> {
    Uri(&'a [u8]),
    /// A host name, a mail or network address, or a directory name. It limits nothing.
    Known,
    /// A well-formed name of a form that means nothing here.
    Foreign,
    /// Bytes that are no name.
    Unreadable,
}

/// What a URI of a certificate names.
///
/// Every node must read a new kind before an issuer writes it, because an older node refuses the whole certificate: that of a
/// peer, its own at a renewal, and that under which a founder signed. A kind that a Control certificate ever carried stays here
/// for good, because `Trust::historical_client` reads the old certificates again.
#[derive(Clone, Copy)]
pub enum Kind {
    Node,
    Cell,
    Pool,
    Domain,
    Zone,
    Access,
    Role,
    Operator,
    ClientCell,
    ClientPool,
}

/// Why the URIs of a certificate are not taken.
#[derive(Clone, Copy)]
pub enum Unread {
    /// One of them names nothing that a certificate of this sort may name.
    Unknown,
    Repeated,
    /// The client's certificate is for another cell, or for no cell or pool.
    NotGranted,
}

/// The values that the URIs of a process certificate name.
#[derive(Clone, Copy)]
pub struct ProcessNames<'a> {
    pub node: Option<&'a [u8]>,
    pub cell: Option<&'a [u8]>,
    pub pool: Option<&'a [u8]>,
    pub domain: Option<&'a [u8]>,
    pub zone: Option<&'a [u8]>,
    pub access: Option<&'a [u8]>,
    pub role: Option<&'a [u8]>,
}

/// What places a process beside its pool.
#[derive(Clone, Copy)]
pub enum Placement {
    Nothing,
    Domain,
    Zone,
}

/// Whom a TLS configuration admits, by name.
#[derive(Clone, Copy)]
pub enum Admits<'a> {
    Any,
    Cell(&'a [u8]),
    Pool { cell: &'a [u8], pool: &'a [u8] },
}

#[cfg(verus_keep_ghost)]
verus! {

pub open spec fn leads(text: Seq<u8>, lead: Seq<u8>) -> bool {
    lead.len() <= text.len() && text.subrange(0, lead.len() as int) == lead
}

pub open spec fn lead_of(kind: Kind) -> Seq<u8> {
    match kind {
        Kind::Node => NODE@,
        Kind::Cell => CELL@,
        Kind::Pool => POOL@,
        Kind::Domain => DOMAIN@,
        Kind::Zone => ZONE@,
        Kind::Access => ACCESS@,
        Kind::Role => ROLE@,
        Kind::Operator => OPERATOR@,
        Kind::ClientCell => CLIENT_CELL@,
        Kind::ClientPool => CLIENT_POOL@,
    }
}

/// What a URI names, if anybody knows it.
pub open spec fn kind_of(uri: Seq<u8>) -> Option<Kind> {
    if leads(uri, NODE@) { Some(Kind::Node) }
    else if leads(uri, CELL@) { Some(Kind::Cell) }
    else if leads(uri, POOL@) { Some(Kind::Pool) }
    else if leads(uri, DOMAIN@) { Some(Kind::Domain) }
    else if leads(uri, ZONE@) { Some(Kind::Zone) }
    else if leads(uri, ACCESS@) { Some(Kind::Access) }
    else if leads(uri, ROLE@) { Some(Kind::Role) }
    else if leads(uri, OPERATOR@) { Some(Kind::Operator) }
    else if leads(uri, CLIENT_CELL@) { Some(Kind::ClientCell) }
    else if leads(uri, CLIENT_POOL@) { Some(Kind::ClientPool) }
    else { None }
}

pub open spec fn of_process(kind: Kind) -> bool {
    !(kind is Operator) && !(kind is ClientCell) && !(kind is ClientPool)
}

/// A URI that a process certificate may carry.
pub open spec fn names_process(uri: Seq<u8>) -> bool {
    match kind_of(uri) { Some(kind) => of_process(kind), None => false }
}

pub open spec fn held<'a>(read: ProcessNames<'a>, kind: Kind) -> Option<&'a [u8]> {
    match kind {
        Kind::Node => read.node,
        Kind::Cell => read.cell,
        Kind::Pool => read.pool,
        Kind::Domain => read.domain,
        Kind::Zone => read.zone,
        Kind::Access => read.access,
        Kind::Role => read.role,
        Kind::Operator | Kind::ClientCell | Kind::ClientPool => None,
    }
}

/// What was read holds the whole of this URI: what it names, and its value to the last byte.
pub open spec fn carried(read: ProcessNames, uri: Seq<u8>) -> bool {
    match kind_of(uri) {
        Some(kind) => match held(read, kind) { Some(value) => uri == lead_of(kind) + value@, None => false },
        None => false,
    }
}

pub open spec fn lower(byte: u8) -> u8 {
    if 65 <= byte <= 90 { (byte + 32) as u8 } else { byte }
}

pub open spec fn leads_in_any_case(text: Seq<u8>, lead: Seq<u8>) -> bool {
    lead.len() <= text.len() && forall|i: int| 0 <= i < lead.len() ==> lower(#[trigger] text[i]) == lower(lead[i])
}

/// A URI that a client's certificate for `cell` may carry: that cell, a pool, or a name that is not RTDB's. The issuer is the
/// customer's own, and other programs read other names.
pub open spec fn names_client(uri: Seq<u8>, cell: Seq<u8>) -> bool {
    match kind_of(uri) {
        Some(Kind::ClientCell) => uri == CLIENT_CELL@ + cell,
        Some(Kind::ClientPool) => true,
        Some(Kind::Operator) | Some(Kind::Role) => false,
        _ => !leads_in_any_case(uri, OURS@),
    }
}

pub open spec fn role_of(value: Seq<u8>) -> Option<PoolRole> {
    if value == FOLLOWER@ { Some(PoolRole::Follower) }
    else if value == ANALYTICAL_READER@ { Some(PoolRole::AnalyticalReader) }
    else { None }
}

pub open spec fn letter_or_digit(byte: u8) -> bool { 97 <= byte <= 122 || 48 <= byte <= 57 }

pub open spec fn has_dot(name: Seq<u8>, from: int, to: int) -> bool {
    exists|i: int| from <= i < to && #[trigger] name[i] == 46
}

pub open spec fn dot_in_64(name: Seq<u8>, from: int) -> bool { has_dot(name, from, from + 64) }

/// Two or more labels, divided by dots, of 1 to 63 lowercase letters, digits and inner hyphens; at most 189 bytes in all.
pub open spec fn client_domain(name: Seq<u8>) -> bool {
    &&& 1 <= name.len() <= 189
    &&& has_dot(name, 0, name.len() as int)
    &&& forall|i: int| 0 <= i < name.len() ==> letter_or_digit(#[trigger] name[i]) || name[i] == 45 || name[i] == 46
    &&& letter_or_digit(name[0]) && letter_or_digit(name[name.len() - 1])
    &&& forall|i: int| 0 < i < name.len() - 1 && #[trigger] name[i] == 46 ==> letter_or_digit(name[i - 1]) && letter_or_digit(name[i + 1])
    &&& forall|from: int| 0 <= from && from + 64 <= name.len() ==> #[trigger] dot_in_64(name, from)
}

} // verus!

/// Whether two names are the same from the first byte to the last.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == (left@ == right@)))]
pub fn same(left: &[u8], right: &[u8]) -> bool {
    matches!(lex::compare(left, right), Ordering::Equal)
}

/// What stands after `lead`, where the text begins with it.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out is Some <==> leads(text@, lead@),
        out matches Some(rest) ==> text@ == lead@ + rest@,
))]
fn after<'a>(text: &'a [u8], lead: &[u8]) -> Option<&'a [u8]> {
    if text.len() < lead.len() || !same(&text[0..lead.len()], lead) {
        return None;
    }
    let rest = &text[lead.len()..];
    #[cfg(verus_keep_ghost)]
    proof! { assert(text@ =~= lead@ + rest@); }
    Some(rest)
}

/// Whether the text begins with `lead`, in any letter case.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == leads_in_any_case(text@, lead@)))]
fn begins_in_any_case(text: &[u8], lead: &[u8]) -> bool {
    if text.len() < lead.len() {
        return false;
    }
    let mut at = 0;
    #[cfg_attr(verus_keep_ghost, verus_spec(
        invariant
            at <= lead@.len(), lead@.len() <= text@.len(),
            forall|i: int| 0 <= i < at ==> lower(#[trigger] text@[i]) == lower(lead@[i]),
        decreases lead@.len() - at,
    ))]
    while at < lead.len() {
        if lowercase(text[at]) != lowercase(lead[at]) {
            #[cfg(verus_keep_ghost)]
            proof! { assert(lower(text@[at as int]) != lower(lead@[at as int])); }
            return false;
        }
        at += 1;
    }
    true
}

/// The byte, as a small letter where it is a large one of ASCII.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == lower(byte)))]
fn lowercase(byte: u8) -> u8 {
    if 65 <= byte && byte <= 90 { byte + 32 } else { byte }
}

/// What a URI names, and its value.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out is None ==> kind_of(uri@) is None,
        out matches Some(read) ==> kind_of(uri@) == Some(read.0) && uri@ == lead_of(read.0) + read.1@,
))]
pub fn split(uri: &[u8]) -> Option<(Kind, &[u8])> {
    if let Some(value) = after(uri, NODE) { return Some((Kind::Node, value)); }
    if let Some(value) = after(uri, CELL) { return Some((Kind::Cell, value)); }
    if let Some(value) = after(uri, POOL) { return Some((Kind::Pool, value)); }
    if let Some(value) = after(uri, DOMAIN) { return Some((Kind::Domain, value)); }
    if let Some(value) = after(uri, ZONE) { return Some((Kind::Zone, value)); }
    if let Some(value) = after(uri, ACCESS) { return Some((Kind::Access, value)); }
    if let Some(value) = after(uri, ROLE) { return Some((Kind::Role, value)); }
    if let Some(value) = after(uri, OPERATOR) { return Some((Kind::Operator, value)); }
    if let Some(value) = after(uri, CLIENT_CELL) { return Some((Kind::ClientCell, value)); }
    if let Some(value) = after(uri, CLIENT_POOL) { return Some((Kind::ClientPool, value)); }
    None
}

/// Whether every name of a certificate of our own issuers was understood. One that was not can state a restriction.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (forall|i: int| 0 <= i < names@.len() ==> !(#[trigger] names@[i] is Foreign) && !(names@[i] is Unreadable)),
))]
pub fn all_understood(names: &[Name<'_>]) -> bool {
    let mut at = 0;
    #[cfg_attr(verus_keep_ghost, verus_spec(
        invariant
            at <= names@.len(),
            forall|i: int| 0 <= i < at ==> !(#[trigger] names@[i] is Foreign) && !(names@[i] is Unreadable),
        decreases names@.len() - at,
    ))]
    while at < names.len() {
        if matches!(names[at], Name::Foreign | Name::Unreadable) {
            #[cfg(verus_keep_ghost)]
            proof! { assert(names@[at as int] is Foreign || names@[at as int] is Unreadable); }
            return false;
        }
        at += 1;
    }
    true
}

/// Whether every name of a client's certificate can be read. One of a foreign form can, and it gives nothing.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (forall|i: int| 0 <= i < names@.len() ==> !(#[trigger] names@[i] is Unreadable)),
))]
pub fn all_readable(names: &[Name<'_>]) -> bool {
    let mut at = 0;
    #[cfg_attr(verus_keep_ghost, verus_spec(
        invariant
            at <= names@.len(),
            forall|i: int| 0 <= i < at ==> !(#[trigger] names@[i] is Unreadable),
        decreases names@.len() - at,
    ))]
    while at < names.len() {
        if matches!(names[at], Name::Unreadable) {
            #[cfg(verus_keep_ghost)]
            proof! { assert(names@[at as int] is Unreadable); }
            return false;
        }
        at += 1;
    }
    true
}

/// What was read, with one more value. A kind that has a value already takes none, and neither does one of no process.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out is Some <==> of_process(kind) && held(read, kind) is None,
        out matches Some(next) ==> forall|other: Kind| #[trigger] held(next, other) == if other == kind { Some(value) } else { held(read, other) },
))]
fn place<'a>(read: ProcessNames<'a>, kind: Kind, value: &'a [u8]) -> Option<ProcessNames<'a>> {
    let before = match kind {
        Kind::Node => read.node,
        Kind::Cell => read.cell,
        Kind::Pool => read.pool,
        Kind::Domain => read.domain,
        Kind::Zone => read.zone,
        Kind::Access => read.access,
        Kind::Role => read.role,
        Kind::Operator | Kind::ClientCell | Kind::ClientPool => return None,
    };
    if before.is_some() {
        return None;
    }
    let mut next = read;
    match kind {
        Kind::Node => next.node = Some(value),
        Kind::Cell => next.cell = Some(value),
        Kind::Pool => next.pool = Some(value),
        Kind::Domain => next.domain = Some(value),
        Kind::Zone => next.zone = Some(value),
        Kind::Access => next.access = Some(value),
        Kind::Role => next.role = Some(value),
        Kind::Operator | Kind::ClientCell | Kind::ClientPool => {}
    }
    Some(next)
}

/// Reads the URIs of a process certificate. Each of them stands in what is read, whole and once, or the certificate is
/// refused; and nothing stands there that no URI says.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out matches Ok(read) ==> {
            &&& forall|i: int| 0 <= i < uris@.len() ==> carried(read, (#[trigger] uris@[i])@)
            &&& forall|i: int, j: int| 0 <= i < j < uris@.len() ==> kind_of((#[trigger] uris@[i])@) != kind_of((#[trigger] uris@[j])@)
            &&& forall|kind: Kind| #[trigger] held(read, kind) is Some ==>
                exists|i: int| 0 <= i < uris@.len() && kind_of((#[trigger] uris@[i])@) == Some(kind)
        },
        out is Err ==> {
            ||| exists|i: int| 0 <= i < uris@.len() && !names_process((#[trigger] uris@[i])@)
            ||| exists|i: int, j: int| 0 <= i < j < uris@.len() && kind_of((#[trigger] uris@[i])@) == kind_of((#[trigger] uris@[j])@)
        },
))]
pub fn read_process<'a>(uris: &[&'a [u8]]) -> Result<ProcessNames<'a>, Unread> {
    let mut read = ProcessNames { node: None, cell: None, pool: None, domain: None, zone: None, access: None, role: None };
    let mut at = 0;
    #[cfg_attr(verus_keep_ghost, verus_spec(
        invariant
            at <= uris@.len(),
            forall|i: int| 0 <= i < at ==> carried(read, (#[trigger] uris@[i])@),
            forall|i: int, j: int| 0 <= i < j < at ==> kind_of((#[trigger] uris@[i])@) != kind_of((#[trigger] uris@[j])@),
            forall|kind: Kind| #[trigger] held(read, kind) is Some ==>
                exists|i: int| 0 <= i < at && kind_of((#[trigger] uris@[i])@) == Some(kind),
        decreases uris@.len() - at,
    ))]
    while at < uris.len() {
        let uri = uris[at];
        let (kind, value) = match split(uri) {
            Some(named) => named,
            None => {
                #[cfg(verus_keep_ghost)]
                proof! { assert(!names_process(uris@[at as int]@)); }
                return Err(Unread::Unknown);
            }
        };
        if matches!(kind, Kind::Operator | Kind::ClientCell | Kind::ClientPool) {
            #[cfg(verus_keep_ghost)]
            proof! { assert(!names_process(uris@[at as int]@)); }
            return Err(Unread::Unknown);
        }
        read = match place(read, kind, value) {
            Some(next) => next,
            None => {
                #[cfg(verus_keep_ghost)]
                proof! {
                    assert(held(read, kind) is Some);
                    let before = choose|i: int| 0 <= i < at && kind_of((#[trigger] uris@[i])@) == Some(kind);
                    assert(kind_of(uris@[before]@) == kind_of(uris@[at as int]@));
                }
                return Err(Unread::Repeated);
            }
        };
        at += 1;
    }
    Ok(read)
}

/// Reads the URIs of a client's certificate for `cell`: they name that cell once and at least one pool. A URI of others is
/// passed over, and nothing but those reasons refuses.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out is Ok ==> {
            &&& forall|i: int| 0 <= i < uris@.len() ==> names_client((#[trigger] uris@[i])@, cell@)
            &&& exists|i: int| 0 <= i < uris@.len() && kind_of((#[trigger] uris@[i])@) == Some(Kind::ClientCell)
            &&& exists|i: int| 0 <= i < uris@.len() && kind_of((#[trigger] uris@[i])@) == Some(Kind::ClientPool)
            &&& forall|i: int, j: int| 0 <= i < j < uris@.len() && kind_of((#[trigger] uris@[i])@) == Some(Kind::ClientCell)
                ==> kind_of((#[trigger] uris@[j])@) != Some(Kind::ClientCell)
        },
        out is Err ==> {
            ||| exists|i: int| 0 <= i < uris@.len() && !names_client((#[trigger] uris@[i])@, cell@)
            ||| exists|i: int, j: int| 0 <= i < j < uris@.len() && kind_of((#[trigger] uris@[i])@) == Some(Kind::ClientCell)
                && kind_of((#[trigger] uris@[j])@) == Some(Kind::ClientCell)
            ||| forall|i: int| 0 <= i < uris@.len() ==> kind_of((#[trigger] uris@[i])@) != Some(Kind::ClientCell)
            ||| forall|i: int| 0 <= i < uris@.len() ==> kind_of((#[trigger] uris@[i])@) != Some(Kind::ClientPool)
        },
))]
pub fn read_client(uris: &[&[u8]], cell: &[u8]) -> Result<(), Unread> {
    let mut of_cell = false;
    let mut grants = false;
    let mut at = 0;
    #[cfg_attr(verus_keep_ghost, verus_spec(
        invariant
            at <= uris@.len(),
            forall|i: int| 0 <= i < at ==> names_client((#[trigger] uris@[i])@, cell@),
            of_cell == (exists|i: int| 0 <= i < at && kind_of((#[trigger] uris@[i])@) == Some(Kind::ClientCell)),
            grants == (exists|i: int| 0 <= i < at && kind_of((#[trigger] uris@[i])@) == Some(Kind::ClientPool)),
            forall|i: int, j: int| 0 <= i < j < at && kind_of((#[trigger] uris@[i])@) == Some(Kind::ClientCell)
                ==> kind_of((#[trigger] uris@[j])@) != Some(Kind::ClientCell),
        decreases uris@.len() - at,
    ))]
    while at < uris.len() {
        let uri = uris[at];
        match split(uri) {
            Some((Kind::ClientCell, value)) => {
                if of_cell {
                    #[cfg(verus_keep_ghost)]
                    proof! {
                        let before = choose|i: int| 0 <= i < at && kind_of((#[trigger] uris@[i])@) == Some(Kind::ClientCell);
                        assert(kind_of(uris@[before]@) == kind_of(uris@[at as int]@));
                    }
                    return Err(Unread::Repeated);
                }
                if !same(value, cell) {
                    #[cfg(verus_keep_ghost)]
                    proof! {
                        let (whole, lead) = (uris@[at as int]@, CLIENT_CELL@.len() as int);
                        assert(value@ =~= whole.subrange(lead, whole.len() as int));
                        if whole == CLIENT_CELL@ + cell@ {
                            assert(cell@ =~= whole.subrange(lead, whole.len() as int));
                        }
                        assert(!names_client(uris@[at as int]@, cell@));
                    }
                    return Err(Unread::NotGranted);
                }
                of_cell = true;
            }
            Some((Kind::ClientPool, _)) => grants = true,
            Some((Kind::Operator | Kind::Role, _)) => {
                #[cfg(verus_keep_ghost)]
                proof! { assert(!names_client(uris@[at as int]@, cell@)); }
                return Err(Unread::Unknown);
            }
            _ => {
                if begins_in_any_case(uri, OURS) {
                    #[cfg(verus_keep_ghost)]
                    proof! { assert(!names_client(uris@[at as int]@, cell@)); }
                    return Err(Unread::Unknown);
                }
            }
        }
        #[cfg(verus_keep_ghost)]
        proof! { assert(names_client(uris@[at as int]@, cell@)); }
        at += 1;
    }
    if of_cell && grants { Ok(()) } else { Err(Unread::NotGranted) }
}

/// The pool that a URI of a client's certificate names.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out is Some <==> kind_of(uri@) == Some(Kind::ClientPool),
        out matches Some(pool) ==> uri@ == CLIENT_POOL@ + pool@,
))]
pub fn client_pool(uri: &[u8]) -> Option<&[u8]> {
    match split(uri) {
        Some((Kind::ClientPool, pool)) => Some(pool),
        _ => None,
    }
}

/// The text before the first slash, and the text after it.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out is None ==> forall|i: int| 0 <= i < text@.len() ==> #[trigger] text@[i] != 47,
        out matches Some(parts) ==> text@ == parts.0@ + seq![47u8] + parts.1@
            && forall|i: int| 0 <= i < parts.0@.len() ==> #[trigger] parts.0@[i] != 47,
))]
fn at_slash(text: &[u8]) -> Option<(&[u8], &[u8])> {
    let mut at = 0;
    #[cfg_attr(verus_keep_ghost, verus_spec(
        invariant
            at <= text@.len(),
            forall|i: int| 0 <= i < at ==> #[trigger] text@[i] != 47,
        decreases text@.len() - at,
    ))]
    while at < text.len() {
        if text[at] == 47 {
            let (before, rest) = (&text[0..at], &text[at + 1..]);
            #[cfg(verus_keep_ghost)]
            proof! { assert(text@ =~= before@ + seq![47u8] + rest@); }
            return Some((before, rest));
        }
        at += 1;
    }
    None
}

/// The cell and the name of an operator, where the certificate carries one name and this is the URI of an operator.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out matches Some(parts) ==> {
        &&& names@.len() == 1
        &&& (names@[0] matches Name::Uri(uri) && uri@ == OPERATOR@ + (parts.0@ + seq![47u8] + parts.1@) && kind_of(uri@) == Some(Kind::Operator))
        &&& forall|i: int| 0 <= i < parts.0@.len() ==> #[trigger] parts.0@[i] != 47
    },
))]
pub fn read_operator<'a>(names: &[Name<'a>]) -> Option<(&'a [u8], &'a [u8])> {
    if names.len() != 1 {
        return None;
    }
    match names[0] {
        Name::Uri(uri) => match split(uri) {
            Some((Kind::Operator, value)) => at_slash(value),
            _ => None,
        },
        Name::Known | Name::Foreign | Name::Unreadable => None,
    }
}

/// The role that the value of a role URI spells. Only the two reading roles of a data pool have one.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == role_of(value@)))]
pub fn reading_role(value: &[u8]) -> Option<PoolRole> {
    if same(value, FOLLOWER) {
        Some(PoolRole::Follower)
    } else if same(value, ANALYTICAL_READER) {
        Some(PoolRole::AnalyticalReader)
    } else {
        None
    }
}

/// The Logkeeper access that a certificate states. A value that spells neither is told as one that nobody knows.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures match value {
        None => out is Absent,
        Some(value) =>
            if value@ == WRITER@ { out == StatedAccess::Known(Access::Writer) }
            else if value@ == READER@ { out == StatedAccess::Known(Access::Reader) }
            else { out is Unknown },
    },
))]
pub fn stated_access(value: Option<&[u8]>) -> StatedAccess {
    match value {
        None => StatedAccess::Absent,
        Some(value) => {
            if same(value, WRITER) {
                StatedAccess::Known(Access::Writer)
            } else if same(value, READER) {
                StatedAccess::Known(Access::Reader)
            } else {
                StatedAccess::Unknown
            }
        }
    }
}

/// What places a process of a pool, given whether its certificate names a storage domain and a zone. A keeper names its zone
/// and nothing else, a process of a data pool can name a domain, and one of another pool names neither.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out == Some(Placement::Zone) <==> pool is Keeper && zone && !domain,
        out == Some(Placement::Domain) <==> pool is Data && domain && !zone,
        out == Some(Placement::Nothing) <==> !(pool is Keeper) && !domain && !zone,
))]
pub fn placement(pool: PoolKind, domain: bool, zone: bool) -> Option<Placement> {
    match (pool, domain, zone) {
        (PoolKind::Keeper, false, true) => Some(Placement::Zone),
        (PoolKind::Keeper, _, _) => None,
        (PoolKind::Data, true, false) => Some(Placement::Domain),
        (_, false, false) => Some(Placement::Nothing),
        _ => None,
    }
}

/// Whether a policy admits a peer of this cell and pool.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == match policy {
        Admits::Any => true,
        Admits::Cell(wanted) => cell@ == wanted@,
        Admits::Pool { cell: wanted, pool: named } => cell@ == wanted@ && pool@ == named@,
    },
))]
pub fn admits(policy: Admits<'_>, cell: &[u8], pool: &[u8]) -> bool {
    match policy {
        Admits::Any => true,
        Admits::Cell(wanted) => same(cell, wanted),
        Admits::Pool { cell: wanted, pool: named } => same(cell, wanted) && same(pool, named),
    }
}

/// Whether two names are both absent, or both there and the same.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == match (left, right) {
        (Some(left), Some(right)) => left@ == right@,
        (None, None) => true,
        _ => false,
    },
))]
pub fn both_or_neither(left: Option<&[u8]>, right: Option<&[u8]>) -> bool {
    match (left, right) {
        (Some(left), Some(right)) => same(left, right),
        (None, None) => true,
        _ => false,
    }
}

/// The zone that a signing request asks for. Two of them are refused, even where they are the same. Any other URI of a request
/// gives nothing: the platform chooses every name but this one.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out matches Ok(None) ==> forall|i: int| 0 <= i < uris@.len() ==> !leads((#[trigger] uris@[i])@, ZONE@),
        out matches Ok(Some(zone)) ==> exists|asked: int| {
            &&& 0 <= asked < uris@.len() && (#[trigger] uris@[asked])@ == ZONE@ + zone@
            &&& forall|i: int| 0 <= i < uris@.len() && i != asked ==> !leads((#[trigger] uris@[i])@, ZONE@)
        },
        out is Err ==> exists|i: int, j: int| 0 <= i < j < uris@.len()
            && leads((#[trigger] uris@[i])@, ZONE@) && leads((#[trigger] uris@[j])@, ZONE@),
))]
pub fn asked_zone<'a>(uris: &[&'a [u8]]) -> Result<Option<&'a [u8]>, Unread> {
    let mut found: Option<usize> = None;
    let mut zone: Option<&'a [u8]> = None;
    let mut at = 0;
    #[cfg_attr(verus_keep_ghost, verus_spec(
        invariant
            at <= uris@.len(),
            match (found, zone) {
                (Some(asked), Some(zone)) => {
                    &&& asked < at && uris@[asked as int]@ == ZONE@ + zone@ && leads(uris@[asked as int]@, ZONE@)
                    &&& forall|i: int| 0 <= i < at && i != asked ==> !leads((#[trigger] uris@[i])@, ZONE@)
                },
                (None, None) => forall|i: int| 0 <= i < at ==> !leads((#[trigger] uris@[i])@, ZONE@),
                _ => false,
            },
        decreases uris@.len() - at,
    ))]
    while at < uris.len() {
        if let Some(value) = after(uris[at], ZONE) {
            if found.is_some() {
                return Err(Unread::Repeated);
            }
            found = Some(at);
            zone = Some(value);
        }
        at += 1;
    }
    Ok(zone)
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == letter_or_digit(byte)))]
fn is_letter_or_digit(byte: u8) -> bool {
    (97 <= byte && byte <= 122) || (48 <= byte && byte <= 57)
}

/// Whether the bytes spell a domain under which a cell serves its clients.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == client_domain(name@)))]
pub fn is_client_domain(name: &[u8]) -> bool {
    if name.len() == 0 || name.len() > 189 {
        return false;
    }
    let mut at = 0usize;
    // The length of the label that `at` stands in, so far.
    let mut label = 0usize;
    let mut divided = false;
    #[cfg_attr(verus_keep_ghost, verus_spec(
        invariant
            at <= name@.len(), 1 <= name@.len() <= 189,
            label <= at, label <= 63,
            forall|i: int| 0 <= i < at ==> letter_or_digit(#[trigger] name@[i]) || name@[i] == 45 || name@[i] == 46,
            forall|i: int| at - label <= i < at ==> #[trigger] name@[i] != 46,
            label < at ==> name@[at - label - 1] == 46,
            divided == has_dot(name@, 0, at as int),
            at > 0 ==> letter_or_digit(name@[0]),
            forall|i: int| 0 <= i < at && #[trigger] name@[i] == 46 ==> 0 < i && letter_or_digit(name@[i - 1]),
            forall|i: int| 0 <= i && i + 1 < at && #[trigger] name@[i] == 46 ==> letter_or_digit(name@[i + 1]),
            forall|from: int| 0 <= from && from + 64 <= at ==> #[trigger] dot_in_64(name@, from),
        decreases name@.len() - at,
    ))]
    while at < name.len() {
        let byte = name[at];
        if byte == 46 {
            if at == 0 || !is_letter_or_digit(name[at - 1]) {
                return false;
            }
            label = 0;
            divided = true;
        } else if label == 0 {
            if !is_letter_or_digit(byte) {
                #[cfg(verus_keep_ghost)]
                proof! { assert(at > 0 ==> name@[at - 1] == 46); }
                return false;
            }
            label = 1;
        } else {
            if !is_letter_or_digit(byte) && byte != 45 {
                return false;
            }
            if label == 63 {
                #[cfg(verus_keep_ghost)]
                proof! { assert(!dot_in_64(name@, at - 63)); }
                return false;
            }
            label += 1;
        }
        #[cfg(verus_keep_ghost)]
        proof! {
            assert(byte == 46 ==> name@[at as int] == 46);
            if at + 1 >= 64 {
                assert(name@[at - label] == 46);
                assert(dot_in_64(name@, at - 63));
            }
        }
        at += 1;
    }
    divided && is_letter_or_digit(name[name.len() - 1])
}

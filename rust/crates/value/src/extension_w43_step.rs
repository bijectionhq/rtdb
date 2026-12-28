//! Both directions of the Arrow extension vocabulary.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

use super::extension_type::ExtensionType;
#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg(verus_keep_ghost)]
verus! {
pub(crate) open spec fn canonical(kind: ExtensionType) -> Seq<char> {
    match kind {
        ExtensionType::Uuid => "arrow.uuid"@,
        ExtensionType::Keyword => "rtdb.keyword"@,
        ExtensionType::Uri => "rtdb.uri"@,
        ExtensionType::Oid => "rtdb.oid"@,
        ExtensionType::RegClass => "rtdb.regclass"@,
        ExtensionType::RegProc => "rtdb.regproc"@,
        ExtensionType::Set => "rtdb.set"@,
        ExtensionType::TimestampTzRange => "rtdb.tstz-range"@,
        ExtensionType::Interval => "rtdb.interval"@,
    }
}

pub(crate) open spec fn recognized(name: Seq<char>) -> Option<ExtensionType> {
    if name == canonical(ExtensionType::Uuid) { Some(ExtensionType::Uuid) }
    else if name == canonical(ExtensionType::Keyword) { Some(ExtensionType::Keyword) }
    else if name == canonical(ExtensionType::Uri) { Some(ExtensionType::Uri) }
    else if name == canonical(ExtensionType::Oid) { Some(ExtensionType::Oid) }
    else if name == canonical(ExtensionType::RegClass) { Some(ExtensionType::RegClass) }
    else if name == canonical(ExtensionType::RegProc) { Some(ExtensionType::RegProc) }
    else if name == canonical(ExtensionType::Set) { Some(ExtensionType::Set) }
    else if name == canonical(ExtensionType::TimestampTzRange) { Some(ExtensionType::TimestampTzRange) }
    else if name == canonical(ExtensionType::Interval) { Some(ExtensionType::Interval) }
    else { None }
}
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out@ == canonical(kind)))]
pub(super) const fn spelling(kind: ExtensionType) -> &'static str {
    match kind {
        ExtensionType::Uuid => "arrow.uuid",
        ExtensionType::Keyword => "rtdb.keyword",
        ExtensionType::Uri => "rtdb.uri",
        ExtensionType::Oid => "rtdb.oid",
        ExtensionType::RegClass => "rtdb.regclass",
        ExtensionType::RegProc => "rtdb.regproc",
        ExtensionType::Set => "rtdb.set",
        ExtensionType::TimestampTzRange => "rtdb.tstz-range",
        ExtensionType::Interval => "rtdb.interval",
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == recognized(name@)))]
pub(super) fn parse(name: &str) -> Option<ExtensionType> {
    if name == spelling(ExtensionType::Uuid) { return Some(ExtensionType::Uuid); }
    if name == spelling(ExtensionType::Keyword) { return Some(ExtensionType::Keyword); }
    if name == spelling(ExtensionType::Uri) { return Some(ExtensionType::Uri); }
    if name == spelling(ExtensionType::Oid) { return Some(ExtensionType::Oid); }
    if name == spelling(ExtensionType::RegClass) { return Some(ExtensionType::RegClass); }
    if name == spelling(ExtensionType::RegProc) { return Some(ExtensionType::RegProc); }
    if name == spelling(ExtensionType::Set) { return Some(ExtensionType::Set); }
    if name == spelling(ExtensionType::TimestampTzRange) { return Some(ExtensionType::TimestampTzRange); }
    if name == spelling(ExtensionType::Interval) { return Some(ExtensionType::Interval); }
    None
}

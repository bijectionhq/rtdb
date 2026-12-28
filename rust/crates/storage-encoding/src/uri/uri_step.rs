//! The byte rules of a Java URI: what each component admits, escapes, address numbers and the folded form.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// Validated components of a Java URI spelling, borrowed without normalization or name resolution.
/// Parsing allocates no component storage.
/// Decoded accessors allocate at most the raw component's byte length.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub struct UriParts<'a> {
    pub(super) text: &'a str,
    pub(super) scheme: Option<&'a str>,
    pub(super) user_info: Option<&'a str>,
    pub(super) host: Option<&'a str>,
    pub(super) port: Option<i32>,
    pub(super) body: UriBody<'a>,
    pub(super) fragment: Option<&'a str>,
}

#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(super) enum UriBody<'a> {
    Opaque(&'a str),
    Hierarchical { authority: Option<&'a str>, path: &'a str, query: Option<&'a str> },
}

#[cfg(verus_keep_ghost)]
verus! {
impl<'a> UriParts<'a> {
    pub closed spec fn scheme_text(self) -> Option<&'a str> { self.scheme }
    pub closed spec fn server_host(self) -> Option<&'a str> { self.host }
    pub closed spec fn server_port(self) -> Option<i32> { self.port }

    /// The original authority, path and query before decoding.
    pub closed spec fn hierarchy(self) -> (Option<&'a str>, Option<&'a str>, Option<&'a str>) {
        match self.body {
            UriBody::Opaque(_) => (None, None, None),
            UriBody::Hierarchical { authority, path, query } => (authority, Some(path), query),
        }
    }
}
}

#[cfg_attr(verus_keep_ghost, verus_verify)]
impl<'a> UriParts<'a> {
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == self.scheme_text()))]
    pub fn scheme(&self) -> Option<&'a str> { self.scheme }

    /// Borrows the original authority, including a registry authority without a parsed host.
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == self.hierarchy().0))]
    pub fn raw_authority(&self) -> Option<&'a str> {
        match self.body { UriBody::Hierarchical { authority, .. } => authority, UriBody::Opaque(_) => None }
    }

    /// Host spelling is preserved, including IPv6 brackets and scope identifiers.
    /// Registry authorities have no host.
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == self.server_host()))]
    pub fn host(&self) -> Option<&'a str> { self.host }

    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == self.server_port()))]
    pub fn port(&self) -> Option<i32> { self.port }

    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == self.hierarchy().1))]
    pub(super) fn raw_path(&self) -> Option<&'a str> {
        match self.body { UriBody::Hierarchical { path, .. } => Some(path), UriBody::Opaque(_) => None }
    }

    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == self.hierarchy().2))]
    pub(super) fn raw_query(&self) -> Option<&'a str> {
        match self.body { UriBody::Hierarchical { query, .. } => query, UriBody::Opaque(_) => None }
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> (has_scheme && !starts_with_slash)))]
pub(super) fn opaque_body(has_scheme: bool, starts_with_slash: bool) -> bool {
    has_scheme && !starts_with_slash
}

#[derive(Clone, Copy)]
pub(crate) enum Component {
    Path,
    Uric,
    User,
    Registry,
    Server,
}

/// What a scan does with the byte that it stands on.
#[derive(Clone, Copy)]
pub(crate) enum Scan {
    Take,
    Escape,
    /// The first byte of a character outside ASCII.
    Scalar,
    Stop,
}

/// How the text of an authority reads.
#[derive(Clone, Copy)]
pub(crate) enum AuthorityShape {
    Server,
    Registry,
    Malformed,
}

/// How the form of a URI folds the bytes of a component.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(crate) enum Fold {
    Case,
    EscapeHex,
}

#[cfg(verus_keep_ghost)]
verus! {
pub(crate) open spec fn digit(byte: u8) -> bool { b'0' <= byte && byte <= b'9' }

pub(crate) open spec fn letter(byte: u8) -> bool {
    (b'a' <= byte && byte <= b'z') || (b'A' <= byte && byte <= b'Z')
}

pub(crate) open spec fn hexadecimal(byte: u8) -> bool {
    digit(byte) || (b'a' <= byte && byte <= b'f') || (b'A' <= byte && byte <= b'F')
}

pub(crate) open spec fn hex_weight(byte: u8) -> int {
    if digit(byte) { byte - 48 } else if byte >= 97 { byte - 87 } else { byte - 55 }
}

pub(crate) open spec fn hex_letter(value: int) -> int {
    if value < 10 { value + 48 } else { value + 55 }
}

/// The marks `-_.!~*'()`, which every component admits.
pub(crate) open spec fn mark(byte: u8) -> bool {
    byte == 45 || byte == 95 || byte == 46 || byte == 33 || byte == 126 || (39 <= byte && byte <= 42)
}

/// The delimiters `;:&=+$,`, which every component admits.
pub(crate) open spec fn delimiter(byte: u8) -> bool {
    byte == 59 || byte == 58 || byte == 38 || byte == 61 || byte == 43 || byte == 36 || byte == 44
}

pub(crate) open spec fn admitted(byte: u8, component: Component) -> bool {
    letter(byte) || digit(byte) || mark(byte) || delimiter(byte) || match component {
        Component::Path => byte == 64 || byte == 47,
        Component::Uric => byte == 64 || byte == 47 || byte == 63 || byte == 91 || byte == 93,
        Component::User => false,
        Component::Registry => byte == 64,
        Component::Server => byte == 64 || byte == 91 || byte == 93 || byte == 37,
    }
}

pub(crate) open spec fn lowered(byte: u8) -> int { if 65 <= byte && byte <= 90 { byte + 32 } else { byte as int } }

pub(crate) open spec fn raised(byte: u8) -> int { if 97 <= byte && byte <= 122 { byte - 32 } else { byte as int } }

pub(crate) open spec fn grouped(groups: u8, dotted: bool) -> int { groups + if dotted { 2int } else { 1int } }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out is Take <==> admitted(byte, component),
    out is Escape <==> !admitted(byte, component) && byte == 37,
    out is Scalar <==> byte >= 128,
))]
pub(crate) fn scan_byte(byte: u8, component: Component) -> Scan {
    let common = matches!(byte, b'-' | b'_' | b'.' | b'!' | b'~' | b'*' | b'\'' | b'(' | b')'
        | b';' | b':' | b'&' | b'=' | b'+' | b'$' | b',');
    let own = match component {
        Component::Path => matches!(byte, b'@' | b'/'),
        Component::Uric => matches!(byte, b'@' | b'/' | b'?' | b'[' | b']'),
        Component::User => false,
        Component::Registry => byte == b'@',
        Component::Server => matches!(byte, b'@' | b'[' | b']' | b'%'),
    };
    let word = (b'a' <= byte && byte <= b'z') || (b'A' <= byte && byte <= b'Z') || (b'0' <= byte && byte <= b'9');
    if word || common || own {
        Scan::Take
    } else if byte == b'%' {
        Scan::Escape
    } else if byte >= 128 {
        Scan::Scalar
    } else {
        Scan::Stop
    }
}

/// Whether a scheme admits `byte` after its first letter.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (letter(byte) || digit(byte) || byte == 43 || byte == 45 || byte == 46),
))]
pub(crate) fn scheme_byte(byte: u8) -> bool {
    (b'a' <= byte && byte <= b'z') || (b'A' <= byte && byte <= b'Z') || (b'0' <= byte && byte <= b'9')
        || byte == b'+' || byte == b'-' || byte == b'.'
}

/// Whether a label of a host name admits `byte`.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (letter(byte) || digit(byte) || byte == 45),
))]
pub(crate) fn label_byte(byte: u8) -> bool {
    byte == b'-' || (b'0' <= byte && byte <= b'9') || (b'A' <= byte && byte <= b'Z')
        || (b'a' <= byte && byte <= b'z')
}

/// Whether the scope of an IPv6 address admits `byte`.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (letter(byte) || digit(byte) || byte == 95 || byte == 46),
))]
pub(crate) fn scope_byte(byte: u8) -> bool {
    byte == b'_' || byte == b'.' || (b'0' <= byte && byte <= b'9')
        || (b'A' <= byte && byte <= b'Z') || (b'a' <= byte && byte <= b'z')
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out is Some <==> hexadecimal(byte),
    out matches Some(value) ==> value < 16 && value == hex_weight(byte),
))]
pub(crate) fn hex_digit(byte: u8) -> Option<u8> {
    if b'0' <= byte && byte <= b'9' {
        Some(byte - b'0')
    } else if b'a' <= byte && byte <= b'f' {
        Some(byte - b'a' + 10)
    } else if b'A' <= byte && byte <= b'F' {
        Some(byte - b'A' + 10)
    } else {
        None
    }
}

/// The byte that `%` with these two digits stands for.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out is Some <==> hexadecimal(high) && hexadecimal(low),
    out matches Some(byte) ==> byte == hex_weight(high) * 16 + hex_weight(low),
))]
pub(crate) fn escaped_byte(high: u8, low: u8) -> Option<u8> {
    match (hex_digit(high), hex_digit(low)) {
        (Some(high), Some(low)) => Some(high * 16 + low),
        _ => None,
    }
}

/// The two upper-case digits that `byte` is escaped with.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out.0 == hex_letter(byte as int / 16),
    out.1 == hex_letter(byte as int % 16),
))]
pub(crate) fn escape_digits(byte: u8) -> (u8, u8) {
    let (high, low) = (byte / 16, byte % 16);
    let first = if high < 10 { high + b'0' } else { high - 10 + b'A' };
    let second = if low < 10 { low + b'0' } else { low - 10 + b'A' };
    (first, second)
}

/// `value` with one more decimal digit, while an octet of an IPv4 address holds it.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out is Some <==> digit(byte) && value * 10 + (byte - 48) <= 255,
    out matches Some(next) ==> next == value * 10 + (byte - 48),
))]
pub(crate) fn octet_digit(value: u8, byte: u8) -> Option<u8> {
    if byte < b'0' || byte > b'9' { return None; }
    let next = value as u16 * 10 + (byte - b'0') as u16;
    if next <= 255 { Some(next as u8) } else { None }
}

/// `value` with one more decimal digit, while a port holds it.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires value >= 0,
    ensures
        out is Some <==> digit(byte) && value * 10 + (byte - 48) <= i32::MAX,
        out matches Some(next) ==> next >= 0 && next == value * 10 + (byte - 48),
))]
pub(crate) fn port_digit(value: i32, byte: u8) -> Option<i32> {
    if byte < b'0' || byte > b'9' { return None; }
    let next = value as i64 * 10 + (byte - b'0') as i64;
    if next <= i32::MAX as i64 { Some(next as i32) } else { None }
}

/// Whether a character outside ASCII is a control or a space, which no component holds.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out <==> ((0x80 <= scalar && scalar <= 0xa0) || scalar == 0x1680 || (0x2000 <= scalar && scalar <= 0x200a)
        || scalar == 0x2028 || scalar == 0x2029 || scalar == 0x202f || scalar == 0x205f || scalar == 0x3000),
))]
pub(crate) fn separator(scalar: u32) -> bool {
    if scalar <= 0xa0 {
        scalar >= 0x80
    } else if scalar < 0x2028 {
        scalar == 0x1680 || (scalar >= 0x2000 && scalar <= 0x200a)
    } else {
        scalar <= 0x2029 || scalar == 0x202f || scalar == 0x205f || scalar == 0x3000
    }
}

/// The digits of an escape that are still to come after `byte`, and `byte` as the form compares it.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    fold is Case ==> out.0 == escaped && out.1 == lowered(byte),
    fold is EscapeHex && escaped > 0 ==> out.0 == escaped - 1 && out.1 == raised(byte),
    fold is EscapeHex && escaped == 0 ==> out.1 == byte && out.0 == if byte == 37 { 2int } else { 0int },
))]
pub(crate) fn fold_byte(fold: Fold, escaped: u8, byte: u8) -> (u8, u8) {
    match fold {
        Fold::Case => (escaped, if b'A' <= byte && byte <= b'Z' { byte + 32 } else { byte }),
        Fold::EscapeHex => if escaped > 0 {
            (escaped - 1, if b'a' <= byte && byte <= b'z' { byte - 32 } else { byte })
        } else if byte == b'%' {
            (2, byte)
        } else {
            (0, byte)
        },
    }
}

/// Whether a group of an IPv6 address has one to four digits.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> (1 <= length && length <= 4)))]
pub(crate) fn group_width(length: usize) -> bool {
    length != 0 && length < 5
}

/// The groups of an IPv6 address after one more part. A dotted IPv4 part takes the place of two.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires groups <= 8,
    ensures
        out is Some <==> grouped(groups, dotted) <= 8,
        out matches Some(next) ==> next == grouped(groups, dotted),
))]
pub(crate) fn groups_added(groups: u8, dotted: bool) -> Option<u8> {
    let next = if dotted { groups + 2 } else { groups + 1 };
    if next <= 8 { Some(next) } else { None }
}

/// Whether an IPv6 address is whole: `::` stands for at least one group, and without it all eight are written.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (if compressed { groups < 8 } else { groups == 8 }),
))]
pub(crate) fn groups_complete(groups: u8, compressed: bool) -> bool {
    if compressed { groups < 8 } else { groups == 8 }
}

/// A server authority is taken before a registry one.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out is Server <==> server,
    out is Registry <==> !server && registry,
))]
pub(crate) fn authority_shape(server: bool, registry: bool) -> AuthorityShape {
    match (server, registry) {
        (true, _) => AuthorityShape::Server,
        (false, true) => AuthorityShape::Registry,
        (false, false) => AuthorityShape::Malformed,
    }
}

/// Whether a host name may end in its last label. One of several labels starts with a letter there.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> (several ==> lettered)))]
pub(crate) fn labels_end(several: bool, lettered: bool) -> bool {
    !several || lettered
}

use std::borrow::Cow;
use std::cmp::Ordering;
use std::hash::{Hash, Hasher};
use unicode_normalization::UnicodeNormalization;
use rtdb_value::error::{Anomaly, Result};

#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod uri_step;
use uri_step::{self as step, AuthorityShape, Component, Fold, Scan};

/// Validated components of a Java URI spelling, borrowed without normalization or name resolution.
/// Parsing allocates no component storage; decoded accessors allocate at most the raw component's byte length.
#[derive(Clone, Copy, Debug)]
pub struct UriParts<'a> {
    text: &'a str,
    scheme: Option<&'a str>,
    user_info: Option<&'a str>,
    host: Option<&'a str>,
    port: Option<i32>,
    body: UriBody<'a>,
    fragment: Option<&'a str>,
}

#[derive(Clone, Copy, Debug)]
enum UriBody<'a> {
    Opaque(&'a str),
    Hierarchical { authority: Option<&'a str>, path: &'a str, query: Option<&'a str> },
}

impl<'a> UriParts<'a> {
    /// Applies OpenJDK 25 URI(String) syntax, including registry-authority fallback.
    /// Opaque URIs have no path or query; absent and empty components remain distinct.
    /// The input must be representable as UTF-8; isolated UTF-16 surrogates need a wider carrier.
    pub fn parse(text: &'a str) -> Result<Self> {
        let (body, fragment) = split_off(text, '#');
        let (scheme, rest) = scheme_part(body)?;
        if scheme.is_some() && !rest.starts_with('/') { return Self::opaque(text, scheme, rest, fragment); }
        let (authority, (user_info, host, port), rest) = authority_part(rest, fragment)?;
        let (path, query) = split_off(rest, '?');
        check(path, Component::Path)?;
        check_uric(query)?;
        check_uric(fragment)?;
        Ok(Self { text, scheme, user_info, host, port, body: UriBody::Hierarchical { authority, path, query }, fragment })
    }

    fn opaque(text: &'a str, scheme: Option<&'a str>, value: &'a str, fragment: Option<&'a str>) -> Result<Self> {
        if value.is_empty() { return Err(invalid("Expected scheme-specific part")); }
        check(value, Component::Uric)?;
        check_uric(fragment)?;
        Ok(Self { text, scheme, user_info: None, host: None, port: None, body: UriBody::Opaque(value), fragment })
    }

    /// Bounds normalization scratch and the returned ASCII string, excluding the borrowed input.
    /// Retain the charge through encoding until the returned string acquires its own owner.
    pub fn ascii_allocation_bound(&self) -> Result<usize> {
        if self.text.is_ascii() { return Ok(self.text.len()); }
        let overflow = || invalid("URI ASCII rendering exceeds addressable memory");
        let scalars = self.text.chars().try_fold(0usize, |total, character| {
            let mut count = 0;
            unicode_normalization::char::decompose_canonical(character, |_| count += 1);
            total.checked_add(count).ok_or_else(overflow)
        })?;
        // NFC buffers decomposed (combining class, scalar) pairs and recomposed scalars.
        // Include old and new storage during vector growth and a stable-sort scratch buffer.
        let decomposition_width = std::mem::size_of::<(u8, char)>();
        let normalization_width = 4 * decomposition_width + 3 * std::mem::size_of::<char>();
        // Each NFC scalar occupies up to four UTF-8 bytes and each byte can expand to %HH.
        // Include both the old and grown String capacity.
        let output_width = 3 * 4 * 3;
        scalars.max(8).checked_mul(normalization_width + output_width).ok_or_else(overflow)
    }

    /// Applies Java URI.toASCIIString: Unicode 16 NFC followed by UTF-8 percent encoding.
    /// ASCII input keeps its spelling; callers admit `ascii_allocation_bound` before encoding.
    pub fn to_ascii_string(&self) -> String {
        if self.text.is_ascii() { return self.text.into(); }
        let mut text = String::new();
        for character in self.text.nfc() {
            let mut bytes = [0;4];
            for byte in character.encode_utf8(&mut bytes).bytes() {
                if byte.is_ascii() { text.push(char::from(byte)); }
                else { let (high, low) = step::escape_digits(byte); text.extend(['%', char::from(high), char::from(low)]); }
            }
        }
        text
    }

    pub fn scheme(&self) -> Option<&'a str> { self.scheme }
    /// Borrows the original authority, including a registry authority without a parsed host.
    pub fn raw_authority(&self) -> Option<&'a str> {
        match self.body { UriBody::Hierarchical { authority, .. } => authority, UriBody::Opaque(_) => None }
    }
    /// Host spelling is preserved, including IPv6 brackets and scope identifiers; registry authorities have no host.
    pub fn host(&self) -> Option<&'a str> { self.host }
    pub fn port(&self) -> Option<i32> { self.port }
    /// Decodes percent escapes as Java UTF-8, replacing malformed byte sequences; '+' remains literal.
    pub fn user_info(&self) -> Option<Cow<'a, str>> { self.user_info.map(decode) }
    /// Uses the same percent-decoding contract as `user_info`.
    pub fn path(&self) -> Option<Cow<'a, str>> { match self.body { UriBody::Hierarchical { path, .. } => Some(decode(path)), UriBody::Opaque(_) => None } }
    /// Uses the same percent-decoding contract as `user_info`, including escapes inside brackets.
    pub fn query(&self) -> Option<Cow<'a, str>> { match self.body { UriBody::Hierarchical { query, .. } => query.map(decode), UriBody::Opaque(_) => None } }
    /// Uses the same percent-decoding contract as `query`.
    pub fn fragment(&self) -> Option<Cow<'a, str>> { self.fragment.map(decode) }

    /// What decides whether two URIs are equal, which comes first, and how one hashes.
    pub fn form(&self) -> UriForm<'a> {
        let case = |text| Folded { text, fold: Fold::Case };
        let hex = |text| Folded { text, fold: Fold::EscapeHex };
        UriForm {
            scheme: self.scheme.map(case),
            fragment: self.fragment.map(hex),
            body: match self.body {
                UriBody::Opaque(value) => BodyForm::Opaque(hex(value)),
                UriBody::Hierarchical { authority, path, query } => BodyForm::Hierarchical {
                    path: hex(path),
                    query: query.map(hex),
                    authority: match self.host {
                        None => AuthorityForm::Registry(authority.map(hex)),
                        Some(host) => AuthorityForm::Server { user: self.user_info.map(hex), host: case(host), port: self.port },
                    },
                },
            },
        }
    }
}

/// The normal form of a URI: the one source of its equality, its order and its hash, which are derived here and nowhere else.
///
/// It folds ASCII case in the scheme and in a server host, and the hex case of percent escapes in every other component.
/// Escapes stay encoded and path segments unnormalized, as in Java URI object equality. The parts stand in the order that
/// they compare in: the scheme, the fragment, an opaque part before a hierarchical one, the path, the query, and a registry
/// authority before a server one. An absent part comes first.
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct UriForm<'a> {
    scheme: Option<Folded<'a>>,
    fragment: Option<Folded<'a>>,
    body: BodyForm<'a>,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Hash)]
enum BodyForm<'a> {
    Opaque(Folded<'a>),
    Hierarchical { path: Folded<'a>, query: Option<Folded<'a>>, authority: AuthorityForm<'a> },
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Hash)]
enum AuthorityForm<'a> {
    Registry(Option<Folded<'a>>),
    Server { user: Option<Folded<'a>>, host: Folded<'a>, port: Option<i32> },
}

/// A component as its folded bytes. A place in the form has one fold, so the bytes alone are compared.
#[derive(Clone, Copy, Debug)]
struct Folded<'a> { text: &'a str, fold: Fold }

impl<'a> Folded<'a> {
    fn bytes(self) -> impl Iterator<Item = u8> + 'a {
        // A parsed component holds only complete escapes.
        let mut escaped = 0u8;
        self.text.bytes().map(move |byte| {
            let (left, folded) = step::fold_byte(self.fold, escaped, byte);
            escaped = left;
            folded
        })
    }
}

impl PartialEq for Folded<'_> {
    fn eq(&self, other: &Self) -> bool { self.bytes().eq(other.bytes()) }
}

impl Eq for Folded<'_> {}

impl PartialOrd for Folded<'_> {
    fn partial_cmp(&self, other: &Self) -> Option<Ordering> { Some(self.cmp(other)) }
}

impl Ord for Folded<'_> {
    fn cmp(&self, other: &Self) -> Ordering { self.bytes().cmp(other.bytes()) }
}

impl Hash for Folded<'_> {
    fn hash<H: Hasher>(&self, state: &mut H) {
        for byte in self.bytes() { state.write_u8(byte); }
        // No UTF-8 text holds this byte, so it ends the component.
        state.write_u8(0xff);
    }
}

/// `text` before the first `mark` and what follows the mark, if it has one.
fn split_off(text: &str, mark: char) -> (&str, Option<&str>) {
    text.split_once(mark).map_or((text, None), |(before, after)| (before, Some(after)))
}

/// The scheme of `body` and what follows it. A `:` after a `/` or a `?` ends no scheme.
fn scheme_part(body: &str) -> Result<(Option<&str>, &str)> {
    let Some((scheme, rest)) = body.split_once(':').filter(|(scheme, _)| !scheme.contains(['/', '?'])) else {
        return Ok((None, body));
    };
    if !scheme.starts_with(|first: char| first.is_ascii_alphabetic()) || !scheme.bytes().all(step::scheme_byte) {
        return Err(invalid("Illegal scheme name"));
    }
    Ok((Some(scheme), rest))
}

/// The authority of a hierarchical part, its server components, and the path and query after it.
fn authority_part<'a>(rest: &'a str, fragment: Option<&str>) -> Result<(Option<&'a str>, Authority<'a>, &'a str)> {
    let Some(marked) = rest.strip_prefix("//") else { return Ok((None, (None, None, None), rest)); };
    let (authority, rest) = split_before(marked, ['/', '?']);
    if !authority.is_empty() { return Ok((Some(authority), authority_parts(authority)?, rest)); }
    if rest.is_empty() && fragment.is_none() { return Err(invalid("Expected authority")); }
    Ok((None, (None, None, None), rest))
}

/// The bytes that `component` admits from the start of `text`.
fn scan(text: &str, component: Component) -> Result<usize> {
    let mut offset = 0;
    while let Some(&byte) = text.as_bytes().get(offset) {
        let width = unit_width(text, offset, step::scan_byte(byte, component))?;
        if width == 0 { break; }
        offset += width;
    }
    Ok(offset)
}

/// The bytes of the unit at `offset`, or zero when the scan stops there.
fn unit_width(text: &str, offset: usize, scan: Scan) -> Result<usize> {
    match scan {
        Scan::Take => Ok(1),
        Scan::Escape => match text.as_bytes().get(offset + 1..offset + 3) {
            Some(&[high, low]) if step::escaped_byte(high, low).is_some() => Ok(3),
            _ => Err(invalid("Malformed escape pair")),
        },
        Scan::Scalar => {
            let character = text.get(offset..).and_then(|rest| rest.chars().next()).ok_or_else(|| invalid("Missing URI character"))?;
            Ok(if step::separator(u32::from(character)) { 0 } else { character.len_utf8() })
        }
        Scan::Stop => Ok(0),
    }
}

fn check(text: &str, component: Component) -> Result<()> {
    if scan(text, component)? == text.len() { Ok(()) } else { Err(invalid("Illegal URI character")) }
}

fn check_uric(text: Option<&str>) -> Result<()> {
    text.map_or(Ok(()), |text| check(text, Component::Uric))
}

/// `text` before the first of `marks`, and from that mark on. Without a mark the second part is empty.
fn split_before<const N: usize>(text: &str, marks: [char; N]) -> (&str, &str) {
    text.find(marks).and_then(|at| text.split_at_checked(at)).unwrap_or((text, ""))
}

type Authority<'a> = (Option<&'a str>, Option<&'a str>, Option<i32>);
fn authority_parts(text: &str) -> Result<Authority<'_>> {
    let registry = scan(text, Component::Registry)? == text.len();
    let server = if scan(text, Component::Server)? == text.len() { server_parts(text) } else { None };
    match (step::authority_shape(server.is_some(), registry), server) {
        (AuthorityShape::Server, Some((user, host, port))) => Ok((user, Some(host), port)),
        (AuthorityShape::Registry, _) => Ok((None, None, None)),
        (AuthorityShape::Server, None) | (AuthorityShape::Malformed, _) => Err(invalid("Malformed authority")),
    }
}

fn server_parts(text: &str) -> Option<(Option<&str>, &str, Option<i32>)> {
    let (user, rest) = match text.split_once('@') {
        Some((user, rest)) => (Some(user), rest),
        None => (None, text),
    };
    if user.is_some_and(|user| check(user, Component::User).is_err()) { return None; }
    let (host, port) = if rest.starts_with('[') { bracketed_host(rest)? } else { named_host(rest)? };
    Some((user, host, port_number(port)?))
}

/// A bracketed IPv6 host with its scope, and what follows it.
fn bracketed_host(text: &str) -> Option<(&str, &str)> {
    let (address, port) = text.strip_prefix('[')?.split_once(']')?;
    let (address, scope) = split_off(address, '%');
    if scope.is_some_and(|scope| scope.is_empty() || !scope.bytes().all(step::scope_byte)) || !ipv6(address) { return None; }
    Some((text.strip_suffix(port)?, port))
}

/// An IPv4 address or a host name, and what follows it.
fn named_host(text: &str) -> Option<(&str, &str)> {
    let (host, port) = split_before(text, [':']);
    (ipv4(host) || hostname(host)).then_some((host, port))
}

/// The port that `text` names after its colon, if any.
fn port_number(text: &str) -> Option<Option<i32>> {
    if text.is_empty() || text == ":" { return Some(None); }
    text.strip_prefix(':')?.bytes().try_fold(0, step::port_digit).map(Some)
}

fn hostname(text: &str) -> bool {
    let text = text.strip_suffix('.').unwrap_or(text);
    let lettered = text.rsplit('.').next().is_some_and(|label| label.starts_with(|first: char| first.is_ascii_alphabetic()));
    text.split('.').all(label) && step::labels_end(text.contains('.'), lettered)
}

fn label(text: &str) -> bool {
    text.starts_with(|first: char| first.is_ascii_alphanumeric()) && text.ends_with(|last: char| last.is_ascii_alphanumeric())
        && text.bytes().all(step::label_byte)
}

fn ipv4(text: &str) -> bool {
    text.split('.').count() == 4
        && text.split('.').all(|part| !part.is_empty() && part.bytes().try_fold(0, step::octet_digit).is_some())
}

fn ipv6(text: &str) -> bool {
    let (left, right) = text.split_once("::").map_or((text, None), |(left, right)| (left, Some(right)));
    if right.is_some_and(|right| right.contains("::")) { return false; }
    side_groups(left, right.is_none(), 0)
        .and_then(|groups| right.map_or(Some(groups), |right| side_groups(right, true, groups)))
        .is_some_and(|groups| step::groups_complete(groups, right.is_some()))
}

/// `groups` and those of one side of a `::`. Only the last part of the address may be a dotted IPv4 one.
fn side_groups(side: &str, is_last: bool, groups: u8) -> Option<u8> {
    if side.is_empty() { return Some(groups); }
    let parts = side.split(':').count();
    side.split(':').zip(1..).try_fold(groups, |groups, (part, place)| part_groups(part, is_last && place == parts, groups))
}

fn part_groups(part: &str, closes: bool, groups: u8) -> Option<u8> {
    let dotted = part.contains('.');
    let valid = if dotted { closes && ipv4(part) } else {
        step::group_width(part.len()) && part.bytes().all(|byte| step::hex_digit(byte).is_some())
    };
    if valid { step::groups_added(groups, dotted) } else { None }
}

fn decode(text: &str) -> Cow<'_, str> {
    if !text.contains('%') { return Cow::Borrowed(text); }
    let mut output = String::with_capacity(text.len());
    let mut rest = text;
    loop {
        let (plain, escapes) = split_before(rest, ['%']);
        output.push_str(plain);
        rest = escapes;
        rtdb_scalar::utf8::append_java_utf8(&mut output, std::iter::from_fn(|| {
            let (byte, after) = escape(rest)?;
            rest = after;
            Some(byte)
        }));
        // A parsed component holds only complete escapes; any other `%` stands for itself.
        if rest.len() == escapes.len() { break; }
    }
    output.push_str(rest);
    Cow::Owned(output)
}

/// The byte of the escape `text` starts with, and what follows it.
fn escape(text: &str) -> Option<(u8, &str)> {
    let (escape, after) = text.split_at_checked(3)?;
    let &[b'%', high, low] = escape.as_bytes() else { return None; };
    Some((step::escaped_byte(high, low)?, after))
}

fn invalid(reason: &str) -> Anomaly { Anomaly::from_code(rtdb_value::errors::INVALID_URI, reason) }

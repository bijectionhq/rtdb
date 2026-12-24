use std::borrow::Cow;
use std::cmp::Ordering;
use std::hash::{Hash, Hasher};
use unicode_normalization::UnicodeNormalization;
use crate::error::{Anomaly, Result};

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
        let (body, fragment) = text.split_once('#').map_or((text, None), |(body, fragment)| (body, Some(fragment)));
        let mut parts = Self { text, scheme: None, user_info: None, host: None, port: None, body: UriBody::Hierarchical { authority: None, path: "", query: None }, fragment };
        let mut rest = body;
        if let Some((scheme, after)) = body.split_once(':')
            && !scheme.contains(['/', '?']) {
                if !scheme.as_bytes().first().is_some_and(u8::is_ascii_alphabetic)
                    || !scheme.bytes().all(|byte| byte.is_ascii_alphanumeric() || b"+-.".contains(&byte)) {
                    return Err(invalid("Illegal scheme name"));
                }
                parts.scheme = Some(scheme);
                rest = after;
                if !rest.starts_with('/') {
                    if rest.is_empty() { return Err(invalid("Expected scheme-specific part")); }
                    check(rest, Component::Uric)?;
                    if let Some(fragment) = fragment { check(fragment, Component::Uric)?; }
                    parts.body = UriBody::Opaque(rest);
                    return Ok(parts);
                }
            }
        let mut raw_authority = None;
        if let Some(authority_and_path) = rest.strip_prefix("//") {
            let authority;
            (authority, rest) = split_before(authority_and_path, ['/', '?']);
            if authority.is_empty() {
                if rest.is_empty() && fragment.is_none() { return Err(invalid("Expected authority")); }
            } else {
                raw_authority = Some(authority);
                let (user_info, host, port) = authority_parts(authority)?;
                parts.user_info = user_info;
                parts.host = host;
                parts.port = port;
            }
        }
        let (path, query) = rest.split_once('?').map_or((rest, None), |(path, query)| (path, Some(query)));
        check(path, Component::Path)?;
        if let Some(query) = query { check(query, Component::Uric)?; }
        if let Some(fragment) = fragment { check(fragment, Component::Uric)?; }
        parts.body = UriBody::Hierarchical { authority: raw_authority, path, query };
        Ok(parts)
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
    #[allow(clippy::indexing_slicing, reason = "Half a byte is below sixteen.")]
    pub fn to_ascii_string(&self) -> String {
        if self.text.is_ascii() { return self.text.into(); }
        const HEX: &[u8; 16] = b"0123456789ABCDEF";
        let mut text = String::new();
        for character in self.text.nfc() {
            let mut bytes = [0;4];
            for byte in character.encode_utf8(&mut bytes).bytes() {
                if byte.is_ascii() { text.push(char::from(byte)); }
                else { text.push('%'); text.push(char::from(HEX[usize::from(byte >> 4)])); text.push(char::from(HEX[usize::from(byte & 15)])); }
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

#[derive(Clone, Copy, Debug)]
enum Fold { Case, EscapeHex }

/// A component as its folded bytes. A place in the form has one fold, so the bytes alone are compared.
#[derive(Clone, Copy, Debug)]
struct Folded<'a> { text: &'a str, fold: Fold }

impl<'a> Folded<'a> {
    fn bytes(self) -> impl Iterator<Item = u8> + 'a {
        let mut escaped = 0u8;
        self.text.bytes().map(move |byte| match self.fold {
            Fold::Case => byte.to_ascii_lowercase(),
            // A parsed component holds only complete escapes.
            Fold::EscapeHex if escaped > 0 => { escaped -= 1; byte.to_ascii_uppercase() }
            Fold::EscapeHex => { if byte == b'%' { escaped = 2; } byte }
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

#[derive(Clone, Copy)]
enum Component { Path, Uric, User, Registry, Server }

fn ascii_allowed(byte: u8, component: Component) -> bool {
    byte.is_ascii_alphanumeric() || b"-_.!~*'()".contains(&byte) || match component {
        Component::Path => b":@&=+$,;/".contains(&byte),
        Component::Uric => b";/?:@&=+$,[]".contains(&byte),
        Component::User => b";:&=+$,".contains(&byte),
        Component::Registry => b";:@&=+$,".contains(&byte),
        Component::Server => b";:@&=+$,[]%".contains(&byte),
    }
}

fn scan(text: &str, component: Component) -> Result<usize> {
    let mut offset = 0;
    while let Some(&byte) = text.as_bytes().get(offset) {
        if ascii_allowed(byte, component) { offset += 1; }
        else if byte == b'%' {
            if text.as_bytes().get(offset + 1..offset + 3).is_none_or(|pair| !pair.iter().all(u8::is_ascii_hexdigit)) {
                return Err(invalid("Malformed escape pair"));
            }
            offset += 3;
        } else if byte >= 128 {
            let character = text.get(offset..).and_then(|rest| rest.chars().next()).ok_or_else(|| invalid("Missing URI character"))?;
            if matches!(character as u32, 0x80..=0x9f | 0xa0 | 0x1680 | 0x2000..=0x200a | 0x2028 | 0x2029 | 0x202f | 0x205f | 0x3000) { break; }
            offset += character.len_utf8();
        } else { break; }
    }
    Ok(offset)
}

fn check(text: &str, component: Component) -> Result<()> {
    if scan(text, component)? == text.len() { Ok(()) } else { Err(invalid("Illegal URI character")) }
}

/// `text` before the first of `marks`, and from that mark on. Without a mark the second part is empty.
fn split_before<const N: usize>(text: &str, marks: [char; N]) -> (&str, &str) {
    text.find(marks).and_then(|at| text.split_at_checked(at)).unwrap_or((text, ""))
}

type Authority<'a> = (Option<&'a str>, Option<&'a str>, Option<i32>);
fn authority_parts(text: &str) -> Result<Authority<'_>> {
    let registry = scan(text, Component::Registry)? == text.len();
    let server = scan(text, Component::Server)? == text.len();
    if server
        && let Some((user, host, port)) = server_parts(text) { return Ok((user, Some(host), port)); }
    if registry { Ok((None, None, None)) } else { Err(invalid("Malformed authority")) }
}

fn server_parts(text: &str) -> Option<(Option<&str>, &str, Option<i32>)> {
    let (user, rest) = if let Some((user, rest)) = text.split_once('@') {
        if scan(user, Component::User).ok()? != user.len() { return None; }
        (Some(user), rest)
    } else { (None, text) };
    let (host, port) = if let Some(bracketed) = rest.strip_prefix('[') {
        let (address, port) = bracketed.split_once(']')?;
        let address = if let Some((address, scope)) = address.split_once('%') {
            if scope.is_empty() || !scope.bytes().all(|byte| byte.is_ascii_alphanumeric() || b"_.".contains(&byte)) { return None; }
            address
        } else { address };
        if !ipv6(address) { return None; }
        (rest.strip_suffix(port)?, port)
    } else {
        let (host, port) = split_before(rest, [':']);
        if !ipv4(host) && !hostname(host) { return None; }
        (host, port)
    };
    let port = if port.is_empty() || port == ":" { None } else {
        let digits = port.strip_prefix(':')?;
        if !digits.bytes().all(|byte| byte.is_ascii_digit()) { return None; }
        Some(digits.bytes().try_fold(0i32, |value, byte| value.checked_mul(10)?.checked_add(i32::from(byte - b'0')))?)
    };
    Some((user, host, port))
}

fn hostname(text: &str) -> bool {
    let text = text.strip_suffix('.').unwrap_or(text);
    let multiple = text.contains('.');
    let mut final_label = "";
    for label in text.split('.') {
        if !label.as_bytes().first().is_some_and(u8::is_ascii_alphanumeric)
            || !label.as_bytes().last().is_some_and(u8::is_ascii_alphanumeric)
            || !label.bytes().all(|byte| byte.is_ascii_alphanumeric() || byte == b'-') { return false; }
        final_label = label;
    }
    !multiple || final_label.as_bytes().first().is_some_and(u8::is_ascii_alphabetic)
}

fn ipv4(text: &str) -> bool {
    let mut count = 0;
    for part in text.split('.') {
        if part.is_empty() || !part.bytes().all(|byte| byte.is_ascii_digit()) { return false; }
        if part.bytes().try_fold(0u8, |value, byte| value.checked_mul(10)?.checked_add(byte - b'0')).is_none() { return false; }
        count += 1;
        if count > 4 { return false; }
    }
    count == 4
}

fn ipv6(text: &str) -> bool {
    if text.is_empty() { return false; }
    let (left, right) = text.split_once("::").map_or((text, None), |(left, right)| (left, Some(right)));
    if right.is_some_and(|right| right.contains("::")) { return false; }
    let mut groups = 0;
    for (side, is_last) in [(left, right.is_none()), (right.unwrap_or(""), true)] {
        if side.is_empty() { continue; }
        let mut parts = side.split(':').peekable();
        while let Some(part) = parts.next() {
            if part.contains('.') {
                if !is_last || parts.peek().is_some() || !ipv4(part) { return false; }
                groups += 2;
            } else {
                if part.is_empty() || part.len() > 4 || !part.bytes().all(|byte| byte.is_ascii_hexdigit()) { return false; }
                groups += 1;
            }
            if groups > 8 { return false; }
        }
    }
    if right.is_some() { groups < 8 } else { groups == 8 }
}

fn decode(text: &str) -> Cow<'_, str> {
    if !text.contains('%') { return Cow::Borrowed(text); }
    let mut output = String::with_capacity(text.len());
    let mut rest = text;
    loop {
        let (plain, escapes) = split_before(rest, ['%']);
        output.push_str(plain);
        rest = escapes;
        crate::utf8::append_java_utf8(&mut output, std::iter::from_fn(|| {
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
    Some(((hex(high) << 4) | hex(low), after))
}

fn hex(byte: u8) -> u8 { match byte { b'0'..=b'9' => byte - b'0', b'a'..=b'f' => byte - b'a' + 10, _ => byte - b'A' + 10 } }
fn invalid(reason: &str) -> Anomaly { Anomaly::from_code(crate::errors::INVALID_URI, reason) }

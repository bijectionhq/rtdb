use std::borrow::Cow;
use std::cmp::Ordering;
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
    /// Borrows the original user information for a server authority, including an explicitly empty value.
    pub fn raw_user_info(&self) -> Option<&'a str> { self.user_info }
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

    /// Java URI object equality: the URIs share a normal form ([`UriParts::compare`]).
    pub fn equivalent(&self, other: &Self) -> bool {
        self.compare(other) == Ordering::Equal
    }

    /// The order of URIs by their normal form, the one order equality, sorting and every comparison use.
    ///
    /// The normal form folds ASCII case in the scheme and in a server host, and the hex case of percent escapes in
    /// every other component. Escapes stay encoded and path segments unnormalized, as in Java URI object equality.
    /// It compares the scheme, the fragment, then an opaque part before a hierarchical one. A hierarchical URI
    /// compares its path and query, then a registry authority (raw, absent first) before a server one (user
    /// information, host, port). Two URIs compare equal exactly when every component Java compares agrees.
    pub fn compare(&self, other: &Self) -> Ordering {
        // A registry authority (raw, possibly absent) orders before a server one.
        let named = |parts: &UriParts<'a>, authority: Option<&'a str>| match parts.host {
            Some(host) => (true, None, parts.user_info, Some(host), parts.port),
            None => (false, authority, None, None, None),
        };
        ascii_order(self.scheme, other.scheme)
            .then_with(|| raw_order(self.fragment, other.fragment))
            .then_with(|| match (self.body, other.body) {
                (UriBody::Opaque(left), UriBody::Opaque(right)) => raw_order(Some(left), Some(right)),
                (UriBody::Opaque(_), UriBody::Hierarchical { .. }) => Ordering::Less,
                (UriBody::Hierarchical { .. }, UriBody::Opaque(_)) => Ordering::Greater,
                (UriBody::Hierarchical { authority: left, path: lp, query: lq }, UriBody::Hierarchical { authority: right, path: rp, query: rq }) =>
                    raw_order(Some(lp), Some(rp)).then_with(|| raw_order(lq, rq)).then_with(|| {
                        let (left, right) = (named(self, left), named(other, right));
                        left.0.cmp(&right.0)
                            .then_with(|| raw_order(left.1, right.1))
                            .then_with(|| raw_order(left.2, right.2))
                            .then_with(|| ascii_order(left.3, right.3))
                            .then_with(|| left.4.cmp(&right.4))
                    }),
            })
    }

    /// Java URI object hash, using UTF-16 components and the same case folding as `equivalent`.
    pub fn java_hash_code(&self) -> i32 {
        let mut hash = hash_case(0,self.scheme);
        hash = hash_component(hash,self.fragment);
        match self.body {
            UriBody::Opaque(value) => hash_component(hash,Some(value)),
            UriBody::Hierarchical { authority,path,query } => {
                hash = hash_component(hash,Some(path));
                hash = hash_component(hash,query);
                if self.host.is_some() {
                    hash = hash_component(hash,self.user_info);
                    hash = hash_case(hash,self.host);
                    hash.wrapping_add(1949i32.wrapping_mul(self.port.unwrap_or(-1)))
                } else { hash_component(hash,authority) }
            }
        }
    }
}

fn hash_case(hash: i32,value: Option<&str>) -> i32 {
    value.map_or(hash,|value|value.encode_utf16().fold(hash,|hash,ch| {
        let ch = if (u16::from(b'A')..=u16::from(b'Z')).contains(&ch) { ch + 32 } else { ch };
        hash.wrapping_mul(31).wrapping_add(i32::from(ch))
    }))
}
fn hash_component(hash: i32,value: Option<&str>) -> i32 {
    let Some(value) = value else { return hash; };
    let mut escaped = 0;let mut component = 0i32;
    for ch in value.encode_utf16() {
        let ch = if escaped != 0 {
            escaped -= 1;if (u16::from(b'a')..=u16::from(b'f')).contains(&ch) { ch - 32 } else { ch }
        } else { if ch == u16::from(b'%') { escaped = 2; }ch };
        component = component.wrapping_mul(31).wrapping_add(i32::from(ch));
    }
    hash.wrapping_mul(127).wrapping_add(component)
}

/// ASCII case folded, absent first.
fn ascii_order(left: Option<&str>, right: Option<&str>) -> Ordering {
    match (left, right) {
        (Some(left), Some(right)) => left.bytes().map(|byte| byte.to_ascii_lowercase()).cmp(right.bytes().map(|byte| byte.to_ascii_lowercase())),
        (left, right) => left.is_some().cmp(&right.is_some()),
    }
}

/// Hex case folded inside percent escapes, absent first. A parsed component holds only complete escapes.
fn raw_order(left: Option<&str>, right: Option<&str>) -> Ordering {
    fn folded(text: &str) -> impl Iterator<Item = u8> + '_ {
        let mut escaped = 0u8;
        text.bytes().map(move |byte| {
            if escaped > 0 { escaped -= 1; byte.to_ascii_uppercase() }
            else { if byte == b'%' { escaped = 2; } byte }
        })
    }
    match (left, right) {
        (Some(left), Some(right)) => folded(left).cmp(folded(right)),
        (left, right) => left.is_some().cmp(&right.is_some()),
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

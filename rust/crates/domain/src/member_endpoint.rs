//! Member addresses: traffic between members is IPv6 only.
//!
//! Every member network reuses one local IPv4 block, so the IPv4 address of a member names nothing to another member.
//! It is never advertised, dialed or admitted.

use std::{fmt, net::{SocketAddr, SocketAddrV6}};

use crate::{endpoint_step, errors};
use rtdb_value::error::{Anomaly, Result};

pub const MEMORY_SCHEME: &str = "mem://";

pub fn memory_name(address: &str) -> Option<&str> {
    let start = endpoint_step::memory_offset(address.as_bytes(), MEMORY_SCHEME.as_bytes())?;
    address.get(start..)
}

/// Checks a concrete socket address against the member address contract of RTDB.
pub fn require_member_address(address: SocketAddr) -> Result<()> {
    member_address(address).map(drop).map_err(member_address_refusal)
}

/// Checks the syntax of an advertisement and the address family of a literal.
/// DNS names are checked for the address family at resolution.
pub fn check_member_endpoint(endpoint: &str) -> Result<()> {
    if memory_name(endpoint).is_some() {
        return Ok(());
    }
    match member_endpoint(endpoint) {
        Ok(_) => Ok(()),
        Err(MemberAddressError::NotLiteral) => named_member_endpoint(endpoint).map(drop),
        Err(error) => Err(member_address_refusal(error)),
    }
}

pub fn named_member_endpoint(endpoint: &str) -> Result<(&str, u16)> {
    endpoint.rsplit_once(':')
        .and_then(|(host, port)| Some((host, port.parse().ok()?)))
        .filter(|(host, port)| {
            let blank_or_control = host.chars().any(|c| c.is_whitespace() || c.is_control());
            endpoint_step::names_endpoint(*port, host.as_bytes(), blank_or_control)
        })
        .ok_or_else(|| Anomaly::from_code(errors::ADDRESS_KIND, format!("Invalid endpoint {endpoint}")))
}

fn member_address_refusal(error: MemberAddressError) -> Anomaly {
    let code = match error {
        MemberAddressError::Ipv4 | MemberAddressError::Ipv4Mapped => errors::MEMBER_IPV4,
        MemberAddressError::NotLiteral | MemberAddressError::NotEndpoint => errors::ADDRESS_KIND,
    };
    Anomaly::from_code(code, error.to_string())
}

/// Why an address is not a member address.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum MemberAddressError {
    /// An IPv4 address.
    Ipv4,
    /// An IPv4-mapped IPv6 address (`::ffff:a.b.c.d`): IPv4 on an IPv6 socket.
    Ipv4Mapped,
    /// Not a literal `[v6]:port`: a host name or malformed text.
    NotLiteral,
    /// Not an endpoint that a peer can dial: the unspecified or a multicast address, port 0, or a zone id.
    NotEndpoint,
}

impl fmt::Display for MemberAddressError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(match self {
            Self::Ipv4 => "member networking is IPv6 only: an IPv4 address is refused",
            Self::Ipv4Mapped => "member networking is IPv6 only: an IPv4-mapped IPv6 address is refused",
            Self::NotLiteral => "a member endpoint is a literal [ipv6]:port",
            Self::NotEndpoint => "a member endpoint names one unicast IPv6 address, a nonzero port and no zone id",
        })
    }
}

/// `address` as a member address. A listener may bind the unspecified address or port 0.
fn member_address(address: SocketAddr) -> std::result::Result<SocketAddrV6, MemberAddressError> {
    match address {
        SocketAddr::V4(_) => Err(MemberAddressError::Ipv4),
        SocketAddr::V6(v6) if v6.ip().to_ipv4_mapped().is_some() => Err(MemberAddressError::Ipv4Mapped),
        SocketAddr::V6(v6) => Ok(v6),
    }
}

/// The advertised literal `text` as a member address that a peer can dial.
fn member_endpoint(text: &str) -> std::result::Result<SocketAddrV6, MemberAddressError> {
    let v6 = member_address(text.parse().map_err(|_| MemberAddressError::NotLiteral)?)?;
    let dialable = !v6.ip().is_unspecified() && !v6.ip().is_multicast() && v6.port() != 0 && v6.scope_id() == 0;
    if dialable { Ok(v6) } else { Err(MemberAddressError::NotEndpoint) }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn only_ipv6_is_a_member_address() {
        let at = |text: &str| member_address(text.parse().unwrap());
        assert_eq!(at("10.0.1.17:5448"), Err(MemberAddressError::Ipv4));
        assert_eq!(at("0.0.0.0:5448"), Err(MemberAddressError::Ipv4));
        assert_eq!(at("[::ffff:10.0.1.17]:5448"), Err(MemberAddressError::Ipv4Mapped));
        assert_eq!(at("[::ffff:0.0.0.0]:5448"), Err(MemberAddressError::Ipv4Mapped));
        for text in ["[fd00::17]:5448", "[::]:5448", "[::1]:0", "[::10.0.1.17]:5448", "[::fffe:10.0.1.17]:5448", "[1::ffff:10.0.1.17]:5448"] {
            assert_eq!(at(text), Ok(text.parse().unwrap()), "{text}");
        }
    }

    #[test]
    fn an_endpoint_is_a_dialable_ipv6_literal() {
        for text in ["[fd00::17]:5448", "[::1]:1", "[fe80::1]:65535"] {
            assert_eq!(member_endpoint(text), Ok(text.parse().unwrap()), "{text}");
        }
        for (text, refusal) in [
            ("10.0.1.17:5448", MemberAddressError::Ipv4),
            ("10.0.1.17:0", MemberAddressError::Ipv4),
            ("[::ffff:10.0.1.17]:5448", MemberAddressError::Ipv4Mapped),
            ("keeper-a:5448", MemberAddressError::NotLiteral),
            ("fd00::17", MemberAddressError::NotLiteral),
            ("", MemberAddressError::NotLiteral),
            ("[::]:5448", MemberAddressError::NotEndpoint),
            ("[ff02::1]:5448", MemberAddressError::NotEndpoint),
            ("[fd00::17]:0", MemberAddressError::NotEndpoint),
            ("[fe80::1%7]:5448", MemberAddressError::NotEndpoint),
        ] {
            assert_eq!(member_endpoint(text), Err(refusal), "{text}");
        }
    }
}

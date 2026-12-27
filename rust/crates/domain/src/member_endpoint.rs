//! Member addresses: traffic between members is IPv6 only.
//!
//! Every member network reuses one local IPv4 block, so the IPv4 address of a member names nothing to another member.
//! It is never advertised, dialed or admitted.

use std::net::{SocketAddr, SocketAddrV6};

use crate::endpoint_step::{self, Advertisement, MemberAddressError};
use crate::errors;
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
    match endpoint_step::advertisement(member_endpoint(endpoint)) {
        Advertisement::Accepted => Ok(()),
        Advertisement::CheckName => named_member_endpoint(endpoint).map(drop),
        Advertisement::Refused(error) => Err(member_address_refusal(error)),
    }
}

pub fn named_member_endpoint(endpoint: &str) -> Result<(&str, u16)> {
    endpoint.rsplit_once(':')
        .and_then(|(host, port)| {
            let port = port.parse().ok()?;
            let forbidden = host.chars().any(|c| endpoint_step::forbidden_char(c.is_whitespace(), c.is_control()));
            Some((host, endpoint_step::named_port(host.as_bytes(), port, forbidden)?))
        })
        .ok_or_else(|| Anomaly::from_code(errors::ADDRESS_KIND, format!("Invalid endpoint {endpoint}")))
}

fn member_address_refusal(error: MemberAddressError) -> Anomaly {
    let code = endpoint_step::refusal_code(error, errors::MEMBER_IPV4, errors::ADDRESS_KIND);
    Anomaly::from_code(code, endpoint_step::refusal_message(error))
}

/// `address` as a member address. A listener may bind the unspecified address or port 0.
fn member_address(address: SocketAddr) -> std::result::Result<SocketAddrV6, MemberAddressError> {
    endpoint_step::listener(match address {
        SocketAddr::V4(_) => None,
        SocketAddr::V6(v6) => Some((v6, v6.ip().to_ipv4_mapped().is_some())),
    })
}

/// The advertised literal `text` as a member address that a peer can dial.
fn member_endpoint(text: &str) -> std::result::Result<SocketAddrV6, MemberAddressError> {
    let v6 = member_address(endpoint_step::literal(text.parse())?)?;
    endpoint_step::advertised(v6, v6.ip().is_unspecified(), v6.ip().is_multicast(), v6.port(), v6.scope_id())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn only_non_literals_fall_back_to_names() {
        for endpoint in ["mem://peer", "keeper-a:5448", "[::1]:5448"] {
            assert!(check_member_endpoint(endpoint).is_ok(), "{endpoint}");
        }
        for endpoint in ["mem://", "10.0.1.17:5448", "[::ffff:10.0.1.17]:5448", "keeper:0", "a\u{2003}b:1", "a\0b:1"] {
            assert!(check_member_endpoint(endpoint).is_err(), "{endpoint}");
        }
    }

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

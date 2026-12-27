use std::net::{IpAddr, Ipv4Addr, Ipv6Addr, SocketAddr};

use rtdb_value::error::{Anomaly, Result};
use serde::{Deserialize, Serialize};
use url::Url;

#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod egress_w38_step;

/// Scheme of an admitted outbound destination.
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub enum DestinationScheme {
    Http,
    Https,
}

/// Host match rule in a node's [`EgressPolicy`].
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum HostRule {
    /// Exact hostname or IP literal (case-insensitive for DNS names).
    Exact(String),
    /// DNS suffix match (e.g. `".internal.example"` matches `"pg.internal.example"`).
    Suffix(String),
    /// Any host (still subject to private/loopback IP restrictions unless explicitly enabled).
    Any,
}

impl HostRule {
    fn matches(&self, host: &str) -> bool {
        let lower = host.to_ascii_lowercase();
        match self {
            Self::Exact(target) => lower == target.to_ascii_lowercase(),
            Self::Suffix(suffix) => {
                let norm = suffix.to_ascii_lowercase();
                let dot_suffix = if norm.starts_with('.') { norm } else { format!(".{norm}") };
                crate::outbound_step::suffix_rule_matches(lower.len(), dot_suffix.len(), lower.ends_with(&dot_suffix))
            }
            Self::Any => true,
        }
    }
}

/// Admission policy for outbound HTTP and HTTPS destinations.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct EgressPolicy {
    /// Allowed destination hosts; an empty list denies all outbound destinations (fail closed).
    pub allowed_hosts: Vec<HostRule>,
    /// Allowed destination ports; if non-empty, only listed ports are permitted.
    pub allowed_ports: Vec<u16>,
    /// Whether loopback addresses (`127.0.0.0/8`, `::1`) may be contacted (false by default).
    pub allow_loopback: bool,
    /// Whether RFC-1918 / RFC-4193 private addresses may be contacted (false by default).
    pub allow_private: bool,
    /// Whether plaintext HTTP is permitted by node policy (false by default).
    pub allow_plaintext: bool,
}

impl Default for EgressPolicy {
    fn default() -> Self {
        Self {
            allowed_hosts: Vec::new(),
            allowed_ports: Vec::new(),
            allow_loopback: false,
            allow_private: false,
            allow_plaintext: false,
        }
    }
}

impl EgressPolicy {
    /// Exactly `hosts`, over HTTPS to public addresses and on any port. No host admits nothing.
    pub fn exact_hosts(hosts: impl IntoIterator<Item = impl Into<String>>) -> Self {
        Self {
            allowed_hosts: hosts.into_iter().map(|host| HostRule::Exact(host.into())).collect(),
            ..Self::default()
        }
    }

    /// Permissive policy for deterministic in-process or local-loopback test harnesses only.
    #[cfg(test)]
    pub fn allow_loopback_for_local() -> Self {
        Self {
            allowed_hosts: vec![
                HostRule::Exact("localhost".into()),
                HostRule::Exact("127.0.0.1".into()),
                HostRule::Exact("::1".into()),
            ],
            allowed_ports: Vec::new(),
            allow_loopback: true,
            allow_private: false,
            allow_plaintext: true,
        }
    }

    /// Admits an HTTP or HTTPS URL against this policy.
    pub fn admit_url(&self, raw: &str) -> Result<Destination> {
        let destination = Destination::parse_http(raw)?;
        self.check_destination(&destination)?;
        Ok(destination)
    }

    /// Verifies a resolved [`SocketAddr`] immediately before opening a TCP socket, blocking DNS
    /// rebinding into link-local/metadata (`169.254.169.254`), loopback, or private networks.
    pub fn admit_socket_addr(&self, addr: SocketAddr) -> Result<SocketAddr> {
        self.check_ip(addr.ip())?;
        if !egress_w38_step::admits_port(self.allowed_ports.is_empty(), self.allowed_ports.contains(&addr.port())) {
            return Err(egress_denied(format!(
                "Outbound port {} is not permitted by egress policy",
                addr.port()
            )));
        }
        Ok(addr)
    }

    pub(crate) fn check_destination(&self, destination: &Destination) -> Result<()> {
        if !crate::outbound_step::plaintext_connection_admitted(
            destination.scheme == DestinationScheme::Http,
            self.allow_plaintext,
        ) {
            return Err(egress_denied("Plaintext outbound HTTP is forbidden"));
        }
        self.check_host_and_port(destination.host(), destination.port())
    }

    fn check_host_and_port(&self, host: &str, port: u16) -> Result<()> {
        use crate::outbound_step::{HostPortVerdict, host_port_policy_check};
        let host_matched = self.allowed_hosts.iter().any(|rule| rule.matches(host));
        let port_matched = self.allowed_ports.contains(&port);
        match host_port_policy_check(
            !host.is_empty(),
            port,
            host_matched,
            self.allowed_ports.is_empty(),
            port_matched,
            is_metadata_host(host),
        ) {
            HostPortVerdict::MissingHostOrPort => {
                return Err(egress_denied("Outbound destination requires non-empty host and non-zero port"));
            }
            HostPortVerdict::HostDenied => {
                return Err(egress_denied(format!("Outbound host {host:?} is not permitted by egress policy")));
            }
            HostPortVerdict::PortDenied => {
                return Err(egress_denied(format!("Outbound port {port} is not permitted by egress policy")));
            }
            HostPortVerdict::MetadataDenied => {
                return Err(egress_denied("Instance metadata requires an infrastructure metadata grant"));
            }
            HostPortVerdict::Admit => {}
        }
        if let Ok(ip) = host.parse::<IpAddr>() {
            self.check_ip(ip)?;
        }
        Ok(())
    }

    fn check_ip(&self, ip: IpAddr) -> Result<()> {
        use crate::outbound_step::{IpVerdict, ip_policy_check};
        let ip = ip.to_canonical();
        let cgnat = match ip {
            IpAddr::V4(v4) => is_cgnat(v4),
            IpAddr::V6(_) => false,
        };
        match ip_policy_check(
            is_reserved_ip(ip),
            cgnat,
            ip.is_loopback(),
            self.allow_loopback,
            is_private_ip(ip),
            self.allow_private,
        ) {
            IpVerdict::BlockedReserved => Err(egress_denied(format!(
                "Outbound address {ip} is in a blocked link-local, multicast, or unspecified range"
            ))),
            IpVerdict::BlockedLoopback => Err(egress_denied(format!(
                "Loopback address {ip} is forbidden by egress policy"
            ))),
            IpVerdict::BlockedPrivate => Err(egress_denied(format!(
                "Private address {ip} is forbidden by egress policy"
            ))),
            IpVerdict::Admit => Ok(()),
        }
    }
}

pub(crate) fn is_metadata_host(host: &str) -> bool {
    matches!(host.trim_end_matches('.').to_ascii_lowercase().as_str(), "metadata" | "metadata.google.internal")
}

pub(crate) fn is_reserved_ip(ip: IpAddr) -> bool {
    match ip.to_canonical() {
        IpAddr::V4(v4) => {
            v4.is_unspecified()
                || v4.is_broadcast()
                || v4.is_multicast()
                || v4.is_link_local()
        }
        IpAddr::V6(v6) => {
            v6.is_unspecified() || v6.is_multicast() || is_v6_link_local(v6)
                || v6 == Ipv6Addr::new(0xfd00, 0x0ec2, 0, 0, 0, 0, 0, 0x0254)
        }
    }
}

fn is_private_ip(ip: IpAddr) -> bool {
    match ip {
        IpAddr::V4(v4) => v4.is_private(),
        IpAddr::V6(v6) => {
            if let Some(mapped) = v6.to_ipv4_mapped() {
                return mapped.is_private();
            }
            crate::outbound_step::is_ipv6_unique_local(v6.segments()[0])
        }
    }
}

fn is_cgnat(v4: Ipv4Addr) -> bool {
    let octets = v4.octets();
    crate::outbound_step::is_ipv4_cgnat(octets[0], octets[1])
}

fn is_v6_link_local(v6: Ipv6Addr) -> bool {
    crate::outbound_step::is_ipv6_link_local(v6.segments()[0])
}

/// The configured policy grants no access to the requested destination.
pub fn egress_denied(message: impl rtdb_value::error::Wording) -> Anomaly {
    Anomaly::from_code(crate::errors::OUTBOUND_EGRESS, message)
}

/// An admitted outbound destination.
/// Constructible only through [`EgressPolicy::admit_url`].
#[derive(Clone, Debug, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct Destination {
    pub(crate) scheme: DestinationScheme,
    pub(crate) host: String,
    pub(crate) port: u16,
    pub(crate) path_and_query: Option<String>,
}

impl Destination {
    pub(crate) fn parse_http(raw: &str) -> Result<Self> {
        let url = Url::parse(raw).map_err(|error| egress_denied(format!("Invalid outbound URL: {error}")))?;
        let scheme = match url.scheme() {
            "https" => DestinationScheme::Https,
            "http" => DestinationScheme::Http,
            _ => return Err(egress_denied("Unsupported outbound URL scheme")),
        };
        if !crate::outbound_step::url_credentials_absent(url.username().is_empty(), url.password().is_some()) {
            return Err(egress_denied("Outbound URL must not embed credentials in userinfo"));
        }
        let host = url.host_str().ok_or_else(|| egress_denied("Outbound URL is missing host"))?
            .trim_start_matches('[').trim_end_matches(']');
        let port = egress_w38_step::usable_port(url.port_or_known_default())
            .ok_or_else(|| egress_denied("Outbound URL requires a non-zero port"))?;
        let path = match url.query() {
            Some(query) => format!("{}?{query}", url.path()),
            None => url.path().to_owned(),
        };
        Ok(Self { scheme, host: host.into(), port, path_and_query: Some(path) })
    }

    pub(crate) fn same_origin(&self, other: &Self) -> bool {
        (self.scheme, self.host(), self.port) == (other.scheme, other.host(), other.port)
    }

    pub(crate) fn http_authority(&self) -> String {
        if crate::outbound_step::is_default_http_port(self.scheme == DestinationScheme::Https, self.port) {
            if self.host.contains(':') { format!("[{}]", self.host) } else { self.host.clone() }
        } else {
            self.authority()
        }
    }

    pub const fn scheme(&self) -> DestinationScheme {
        self.scheme
    }

    pub fn host(&self) -> &str {
        &self.host
    }

    pub const fn port(&self) -> u16 {
        self.port
    }

    pub fn path_and_query(&self) -> Option<&str> {
        self.path_and_query.as_deref()
    }

    pub fn authority(&self) -> String {
        if self.host.contains(':') {
            format!("[{}]:{}", self.host, self.port)
        } else {
            format!("{}:{}", self.host, self.port)
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn default_egress_policy_denies_all_and_blocks_metadata_and_loopback() {
        let deny = EgressPolicy::default();
        assert_eq!(deny.admit_url("https://db.example.com:5432").unwrap_err().code.name, "rtdb/outbound-egress");

        let broad = EgressPolicy {
            allowed_hosts: vec![HostRule::Any],
            allowed_ports: vec![443, 5432, 9092],
            allow_loopback: false,
            allow_private: false,
            allow_plaintext: false,
        };
        assert!(broad.admit_url("https://db.example.com:5432").is_ok());
        assert_eq!(broad.admit_url("http://db.example.com:5432").unwrap_err().code.name, "rtdb/outbound-egress");
        assert_eq!(broad.admit_url("https://169.254.169.254/latest").unwrap_err().code.name, "rtdb/outbound-egress");
        assert_eq!(broad.admit_url("https://127.0.0.1/token").unwrap_err().code.name, "rtdb/outbound-egress");
        assert_eq!(broad.admit_url("https://10.0.0.5/token").unwrap_err().code.name, "rtdb/outbound-egress");
        assert_eq!(broad.admit_url("http://registry.example.com/schemas/ids/1").unwrap_err().code.name, "rtdb/outbound-egress");
        assert_eq!(broad.admit_url("https://user:pass@registry.example.com/").unwrap_err().code.name, "rtdb/outbound-egress");
    }

    #[test]
    fn exact_hosts_admit_only_public_https_to_those_names() {
        let policy = EgressPolicy::exact_hosts(["api.example.com", "10.0.0.5"]);
        assert!(policy.admit_url("https://API.example.com/v1").is_ok());
        assert!(policy.admit_url("https://api.example.com:8443/v1").is_ok());
        for url in [
            "http://api.example.com/v1",
            "https://example.com/",
            "https://sub.api.example.com/",
            "https://api.example.com.evil.test/",
            "https://10.0.0.5/",
        ] {
            assert!(policy.admit_url(url).is_err(), "{url}");
        }
        assert!(policy.admit_socket_addr("10.1.2.3:443".parse().unwrap()).is_err());
        assert!(EgressPolicy::exact_hosts(Vec::<String>::new()).admit_url("https://api.example.com/").is_err());
    }

    #[test]
    fn suffix_and_port_rules_admit_matching_destinations_and_check_resolved_addrs() {
        let policy = EgressPolicy {
            allowed_hosts: vec![HostRule::Suffix(".prod.example".into())],
            allowed_ports: vec![443, 9092],
            allow_loopback: false,
            allow_private: true,
            allow_plaintext: false,
        };
        let dest = policy.admit_url("https://registry.prod.example/schemas/ids/7").unwrap();
        assert_eq!(dest.host(), "registry.prod.example");
        assert_eq!(dest.port(), 443);
        assert_eq!(dest.path_and_query(), Some("/schemas/ids/7"));
        assert!(policy.admit_url("https://evil.example/schemas/ids/7").is_err());
        assert!(policy.admit_socket_addr("10.1.2.3:9092".parse().unwrap()).is_ok());
        assert!(policy.admit_socket_addr("169.254.169.254:443".parse().unwrap()).is_err());
    }
}

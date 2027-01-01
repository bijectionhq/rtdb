use std::net::SocketAddr;

use bijection_outbound::HostRule;
use rtdb_value::error::{Anomaly, Result};
use url::Url;

/// Scheme of an admitted outbound destination.
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub enum DestinationScheme {
    Http,
    Https,
}

/// OIDC grants name hosts and may restrict ports. Bind an unrestricted port to the
/// actual destination before asking the shared policy to admit it.
#[derive(Clone, Debug, Default)]
pub struct EgressPolicy {
    pub allowed_hosts: Vec<HostRule>,
    pub allowed_ports: Vec<u16>,
    pub allow_loopback: bool,
    pub allow_private: bool,
    pub allow_plaintext: bool,
}

impl EgressPolicy {
    pub fn exact_hosts(hosts: impl IntoIterator<Item = impl Into<String>>) -> Self {
        Self {
            allowed_hosts: hosts.into_iter().map(|host| HostRule::Exact(host.into())).collect(),
            ..Self::default()
        }
    }

    fn for_port(&self, port: u16) -> bijection_outbound::EgressPolicy {
        bijection_outbound::EgressPolicy {
            hosts: self.allowed_hosts.clone(),
            ports: if self.allowed_ports.is_empty() { vec![port] } else { self.allowed_ports.clone() },
            allow_private: self.allow_private,
            allow_loopback: self.allow_loopback,
            allow_http: self.allow_plaintext,
        }
    }

    pub fn admit_url(&self, raw: &str) -> Result<Destination> {
        let destination = Destination::parse_http(raw)?;
        self.check_destination(&destination)?;
        Ok(destination)
    }

    pub fn admit_socket_addr(&self, addr: SocketAddr) -> Result<()> {
        self.for_port(addr.port()).admit_socket_addr(addr).map_err(crate::errors::outbound)
    }

    pub(crate) fn check_destination(&self, destination: &Destination) -> Result<()> {
        self.for_port(destination.port()).admit(&destination.uri()?, false)
            .map(drop).map_err(crate::errors::outbound)
    }

    #[cfg(test)]
    pub(crate) fn allow_loopback_for_local() -> Self {
        Self { allow_loopback: true, allow_plaintext: true, ..Self::exact_hosts(["localhost"]) }
    }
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
        let scheme = crate::outbound_step::http_scheme(
            url.scheme() == "https", url.scheme() == "http", DestinationScheme::Https, DestinationScheme::Http,
        ).ok_or_else(|| egress_denied("Unsupported outbound URL scheme"))?;
        if !crate::outbound_step::url_credentials_absent(url.username().is_empty(), url.password().is_some()) {
            return Err(egress_denied("Outbound URL must not embed credentials in userinfo"));
        }
        let host = url.host_str().ok_or_else(|| egress_denied("Outbound URL is missing host"))?
            .trim_start_matches('[').trim_end_matches(']');
        let port = crate::outbound_step::destination_port(url.port_or_known_default())
            .ok_or_else(|| egress_denied("Outbound URL requires a non-zero port"))?;
        let path = match url.query() {
            Some(query) => format!("{}?{query}", url.path()),
            None => url.path().to_owned(),
        };
        Ok(Self { scheme, host: host.into(), port, path_and_query: Some(path) })
    }

    pub(crate) fn uri(&self) -> Result<http::Uri> {
        let scheme = match self.scheme { DestinationScheme::Https => "https", DestinationScheme::Http => "http" };
        http::Uri::builder().scheme(scheme).authority(self.http_authority())
            .path_and_query(self.path_and_query().unwrap_or("/")).build()
            .map_err(|error| egress_denied(format!("Invalid destination: {error}")))
    }

    pub(crate) fn same_origin(&self, other: &Self) -> bool {
        crate::outbound_step::origin_matches(
            (self.scheme == DestinationScheme::Https, self.host(), self.port),
            (other.scheme == DestinationScheme::Https, other.host(), other.port),
        )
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
    fn origin_grants_match_the_normalized_host_scheme_and_effective_port() {
        let grant = Destination::parse_http("https://API.example.com:443/a").unwrap();
        assert!(grant.same_origin(&Destination::parse_http("https://api.example.com/b?q=1").unwrap()));
        for url in [
            "http://api.example.com:443/a",
            "https://sub.api.example.com/a",
            "https://api.example.com:444/a",
        ] {
            assert!(!grant.same_origin(&Destination::parse_http(url).unwrap()), "{url}");
        }
        assert_eq!(Destination::parse_http("https://api.example.com:0").unwrap_err().code, crate::errors::OUTBOUND_EGRESS);
        assert_eq!(crate::outbound_step::destination_port(None), None);
        assert_eq!(crate::outbound_step::destination_port(Some(u16::MAX)), Some(u16::MAX));
    }

    #[test]
    fn default_egress_policy_denies_all_and_blocks_metadata_and_loopback() {
        let deny = EgressPolicy::default();
        assert_eq!(deny.admit_url("https://db.example.com:5432").unwrap_err().code.name, "rtdb/outbound-egress");

        let broad = EgressPolicy {
            allowed_hosts: ["db.example.com", "169.254.169.254", "127.0.0.1", "10.0.0.5"].map(|host| HostRule::Exact(host.into())).into(),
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
            allowed_hosts: vec![HostRule::Subdomain("prod.example".into())],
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

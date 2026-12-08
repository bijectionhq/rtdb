//! The node's egress policy (Pass F §1.4 `EgressPolicy` + `Destination`, §3.2 Egress): which upstream destinations a
//! source may reach. Every Postgres host, broker (Metadata-advertised ones included), schema registry and token
//! endpoint is admitted against it before a socket opens.

use rtdb_format::config::{Yaml, YamlFields, scalar_string};
use rtdb_outbound::{EgressPolicy, HostRule};
use rtdb_value::error::Result;

use super::invalid;

/// Decodes the `egress` section. An absent section, or one naming no host, denies every destination.
///
/// `allowedHosts` lists `*` (any host), `.suffix` (any host under that DNS suffix) or an exact host name or IP literal;
/// `allowedPorts`, when non-empty, limits every destination to those ports. Loopback, private ranges and plaintext stay
/// refused unless `allowLoopback`, `allowPrivate` and `allowPlaintext` say otherwise; link-local, multicast and
/// unspecified addresses are refused whatever the section says.
pub(super) fn decode(value: Option<Yaml>) -> Result<EgressPolicy> {
    let Some(value) = value else { return Ok(EgressPolicy::default()) };
    let mut fields = YamlFields::new(value, "egress")?;
    let allowed_hosts = fields.sequence("allowedHosts")?.unwrap_or_default().iter()
        .map(|value| host_rule(&scalar_string(value, "allowedHosts")?))
        .collect::<Result<_>>()?;
    let allowed_ports = fields.sequence("allowedPorts")?.unwrap_or_default().iter().map(port).collect::<Result<_>>()?;
    let policy = EgressPolicy {
        allowed_hosts,
        allowed_ports,
        allow_loopback: fields.boolean("allowLoopback")?.unwrap_or(false),
        allow_private: fields.boolean("allowPrivate")?.unwrap_or(false),
        allow_plaintext: fields.boolean("allowPlaintext")?.unwrap_or(false),
    };
    fields.finish()?;
    Ok(policy)
}

fn host_rule(text: &str) -> Result<HostRule> {
    match text {
        "*" => Ok(HostRule::Any),
        "" | "." => Err(invalid("An egress host must name a host, a '.suffix' or '*'")),
        suffix if suffix.starts_with('.') => Ok(HostRule::Suffix(suffix.to_owned())),
        exact => Ok(HostRule::Exact(exact.to_owned())),
    }
}

fn port(value: &Yaml) -> Result<u16> {
    scalar_string(value, "allowedPorts")?.parse::<u16>().ok().filter(|port| *port != 0)
        .ok_or_else(|| invalid("An egress port must be an integer from 1 to 65535"))
}

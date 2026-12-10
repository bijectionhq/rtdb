//! The credentials a request presents in its headers, and the configured login they resolve to (Pass N §3.3 N-7).
//!
//! Flight SQL and the gRPC services parse the same `authorization` and `x-rtdb-capability-chain` headers and run the
//! same rule's method; this module is that one owner. A capability chain is authority, not a credential: it is admitted
//! by [`rtdb_session::admission::chain::ChainAdmission`], and the credentials beside it only decide its bearer ([`Credentials::chain_login`]).

use std::sync::Arc;

use base64::{Engine, engine::general_purpose::{STANDARD, STANDARD_NO_PAD}};
use rtdb_auth::{AccountIdentity, Authenticator, CAPABILITY_CHAIN_HEADER, MAX_CAPABILITY_CHAIN_HEADER_BYTES, Method, MethodOutcome, Principal};
use rtdb_value::error::{Anomaly, AnomalyCategory};
use tonic::Status;
use zeroize::Zeroizing;

use rtdb_session::admission::chain::ChainLogin;

/// The request's one capability chain header, bounded; `None` without one.
pub fn capability_chain(headers: &http::HeaderMap) -> Result<Option<&[u8]>, Status> {
    let mut values = headers.get_all(CAPABILITY_CHAIN_HEADER).iter();
    let Some(value) = values.next() else { return Ok(None) };
    if values.next().is_some() {
        return Err(unauthenticated("more than one capability chain header"));
    }
    let bytes = value.as_bytes();
    if bytes.len() > MAX_CAPABILITY_CHAIN_HEADER_BYTES {
        return Err(unauthenticated("capability chain header exceeds 7168 bytes"));
    }
    Ok(Some(bytes))
}

fn decode_pair(encoded: &str, scheme: &str) -> Result<(Zeroizing<String>, Zeroizing<String>), Status> {
    let malformed = || unauthenticated(format!("malformed {scheme} credentials"));
    let bytes = Zeroizing::new(STANDARD.decode(encoded).or_else(|_| STANDARD_NO_PAD.decode(encoded)).map_err(|_| malformed())?);
    let decoded = std::str::from_utf8(&bytes).map_err(|_| malformed())?;
    let (user, secret) = decoded.split_once(':').filter(|(user, _)| !user.is_empty()).ok_or_else(malformed)?;
    Ok((Zeroizing::new(user.into()), Zeroizing::new(secret.into())))
}

/// The request's `authorization` header, parsed once.
pub enum Credentials<'a> {
    None,
    Basic { raw: &'a str, user: Zeroizing<String>, secret: Zeroizing<String> },
    Client { raw: &'a str, id: Zeroizing<String>, secret: Zeroizing<String> },
    Bearer(&'a str),
}

impl<'a> Credentials<'a> {
    pub fn parse(headers: &'a http::HeaderMap) -> Result<Self, Status> {
        let mut values = headers.get_all("authorization").iter();
        let Some(value) = values.next() else { return Ok(Self::None) };
        if values.next().is_some() {
            return Err(unauthenticated("more than one authorization header"));
        }
        let raw = value.to_str().map_err(|_| unauthenticated("invalid authorization header"))?;
        let trimmed = raw.trim();
        let (scheme, encoded) = match trimmed.split_once(' ') {
            Some((scheme, value)) => (scheme, value.trim()),
            None => (trimmed, ""),
        };
        if scheme.eq_ignore_ascii_case("basic") {
            let (user, secret) = decode_pair(encoded, "Basic")?;
            return Ok(Self::Basic { raw, user, secret });
        }
        if scheme.eq_ignore_ascii_case("client") {
            let (id, secret) = decode_pair(encoded, "Client")?;
            return Ok(Self::Client { raw, id, secret });
        }
        if scheme.eq_ignore_ascii_case("bearer") && !encoded.is_empty() {
            return Ok(Self::Bearer(encoded));
        }
        Err(unauthenticated("unsupported authorization scheme"))
    }

    /// The raw header of verifiable credentials (Basic or Client); `None` for none or a bearer token.
    pub fn raw(&self) -> Option<&str> {
        match self {
            Self::Basic { raw, .. } | Self::Client { raw, .. } => Some(raw),
            _ => None,
        }
    }

    pub fn bearer(&self) -> Option<&str> {
        if let Self::Bearer(id) = self { Some(id) } else { None }
    }

    /// The login these credentials present beside a capability chain. A bearer token names a session, which a chain
    /// never resumes.
    pub fn chain_login<'b>(&'b self, peer: Option<&'b str>) -> Result<ChainLogin<'b>, Status> {
        Ok(match self {
            Self::None => ChainLogin::KeyOnly,
            Self::Bearer(_) => return Err(unauthenticated("unknown session")),
            Self::Basic { user, secret, .. } => ChainLogin::Password { user, secret, peer },
            Self::Client { id, secret, .. } => ChainLogin::ClientCredentials { id, secret, peer },
        })
    }
}

/// The configured principal chainless credentials log in as, by the rule matching `(user, peer)`: its method alone
/// decides, and `transport` names the protocol in the refusal of a method it cannot run.
pub async fn configured(
    authenticator: &Authenticator, credentials: &Credentials<'_>, peer: Option<&str>, transport: &str,
) -> Result<Arc<Principal>, Status> {
    let trust = |user: Option<&str>| -> Result<Arc<Principal>, Status> {
        let account = match authenticator.trust_outcome(user, peer).map_err(auth_error)? {
            MethodOutcome::Named(name) => AccountIdentity::Local(name),
            MethodOutcome::Proved(account) => account,
            MethodOutcome::NoRule => return Err(unauthenticated("authentication required")),
        };
        authenticator.configured(account).map_err(auth_error)
    };
    match credentials {
        Credentials::None => trust(None),
        Credentials::Bearer(_) => Err(unauthenticated("unknown session")),
        Credentials::Basic { user, secret, .. } => match authenticator.method_for(Some(user), peer) {
            Some(Method::Trust) => trust(Some(user)),
            Some(Method::Password) => authenticator.verify_password(user, secret).await.map_err(auth_error),
            Some(Method::ClientCredentials) => {
                Err(unauthenticated("send client credentials as `authorization: Client <base64(client-id:client-secret)>`"))
            }
            Some(Method::DeviceAuth) => Err(Status::unimplemented(format!("device authorisation isn't supported over {transport}"))),
            None => Err(unauthenticated(format!("no authentication record found for user: {}", user.as_str()))),
        },
        Credentials::Client { id, secret, .. } => {
            let principal = authenticator.verify_client_credentials(id, secret).await.map_err(auth_error)?;
            if authenticator.method_for(principal.user_id(), peer) != Some(Method::ClientCredentials) {
                return Err(unauthenticated(format!("Client credentials authentication failed for client: {}", id.as_str())));
            }
            Ok(principal)
        }
    }
}

/// The status an authentication anomaly answers with: a fault discloses nothing, and every other refusal is
/// `UNAUTHENTICATED` with its message.
pub fn auth_error(error: Anomaly) -> Status {
    match error.category() {
        AnomalyCategory::Fault => Status::internal("authentication failed"),
        AnomalyCategory::Unsupported => Status::unimplemented(error.message.unwrap_or_default()),
        _ => {
            let detail = error.rejected_grant_root().map(|_| rtdb_wire::error_codec::encode_error_bytes(&error));
            let mut status = unauthenticated(error.message.unwrap_or_else(|| "authentication failed".into()));
            if let Some(detail) = detail {
                status.metadata_mut().insert_bin("rtdb-error-bin", tonic::metadata::MetadataValue::from_bytes(&detail));
            }
            status
        },
    }
}

pub fn unauthenticated(message: impl Into<String>) -> Status {
    Status::unauthenticated(message)
}

#[cfg(test)]
mod tests {
    use super::*;

    fn headers(authorization: &str) -> http::HeaderMap {
        let mut headers = http::HeaderMap::new();
        headers.insert("authorization", authorization.parse().unwrap());
        headers
    }

    #[test]
    fn a_capability_chain_header_is_single_and_bounded() {
        let mut headers = http::HeaderMap::new();
        assert_eq!(capability_chain(&headers).unwrap(), None);
        let largest = "a".repeat(MAX_CAPABILITY_CHAIN_HEADER_BYTES);
        headers.insert(CAPABILITY_CHAIN_HEADER, largest.parse().unwrap());
        assert_eq!(capability_chain(&headers).unwrap(), Some(largest.as_bytes()));
        headers.append(CAPABILITY_CHAIN_HEADER, "{}".parse().unwrap());
        assert!(capability_chain(&headers).is_err());
        headers.remove(CAPABILITY_CHAIN_HEADER);
        headers.insert(CAPABILITY_CHAIN_HEADER, "a".repeat(MAX_CAPABILITY_CHAIN_HEADER_BYTES + 1).parse().unwrap());
        assert!(capability_chain(&headers).is_err());
    }

    #[test]
    fn a_bearer_token_never_logs_a_chain_in() {
        let headers = headers("Bearer sess-1");
        let credentials = Credentials::parse(&headers).unwrap();
        assert_eq!(credentials.chain_login(None).err().unwrap().code(), tonic::Code::Unauthenticated);
        assert!(matches!(Credentials::None.chain_login(None).unwrap(), ChainLogin::KeyOnly));
    }

    #[test]
    fn verifiable_credentials_keep_their_raw_header() {
        let basic = headers("  bAsIc dXNlcjo=  ");
        let Credentials::Basic { raw, user, secret } = Credentials::parse(&basic).unwrap() else { panic!("basic credentials") };
        assert_eq!((raw, user.as_str(), secret.is_empty()), ("  bAsIc dXNlcjo=  ", "user", true));
        let client = headers("Client aWQ6c2VjcmV0OnRhaWw");
        let Credentials::Client { id, secret, .. } = Credentials::parse(&client).unwrap() else { panic!("client credentials") };
        assert_eq!((id.as_str(), secret.as_str()), ("id", "secret:tail"));
    }
}

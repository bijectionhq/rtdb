//! The credentials a request presents in its headers, and the configured login they resolve to (Pass N §3.3 N-7).
//!
//! Flight SQL and the gRPC services parse the same `authorization` and `x-rtdb-capability-chain` headers and run the
//! same rule's method; this module is that one owner. A capability chain is authority, not a credential: it is admitted
//! by [`rtdb_auth::chain::ChainAdmission`], and the credentials beside it only decide its bearer.

#[path = "login_step.rs"]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod login_step;

use std::{future::Future, net::{IpAddr, Ipv6Addr, SocketAddr}, sync::Arc};

use base64::{Engine, engine::general_purpose::{STANDARD, STANDARD_NO_PAD}};
use rtdb_auth::{Authenticator, CAPABILITY_CHAIN_HEADER, ListenerAuth, MAX_CAPABILITY_CHAIN_HEADER_BYTES, Method, MethodOutcome, Principal};
use futures::FutureExt;
use rtdb_budget::shares::Shares;
use rtdb_value::error::{Anomaly, AnomalyCategory, Overload};
use rtdb_wire::grpc::anomaly;
use tokio::sync::Semaphore;
use tonic::Status;
use zeroize::Zeroizing;

use rtdb_auth::chain::ChainAdmission;
use rtdb_crypto::ConnectionProof;
use bijection_effects::WallTime;

fn single_header<'a>(headers: &'a http::HeaderMap, name: &str, duplicate: &'static str) -> Result<Option<&'a http::HeaderValue>, Status> {
    let mut values = headers.get_all(name).iter();
    let first = values.next();
    match login_step::header_count(first.is_some(), values.next().is_some()) {
        login_step::Header::Absent => Ok(None),
        login_step::Header::Single => Ok(first),
        login_step::Header::Repeated => Err(unauthenticated(duplicate)),
    }
}

/// The request's one capability chain header, bounded; `None` without one.
pub fn capability_chain(headers: &http::HeaderMap) -> Result<Option<&[u8]>, Status> {
    let Some(value) = single_header(headers, CAPABILITY_CHAIN_HEADER, "more than one capability chain header")? else {
        return Ok(None);
    };
    let bytes = value.as_bytes();
    if !login_step::chain_fits(bytes.len(), MAX_CAPABILITY_CHAIN_HEADER_BYTES) {
        return Err(rtdb_adapter_api::status::chain_too_long_status(MAX_CAPABILITY_CHAIN_HEADER_BYTES));
    }
    Ok(Some(bytes))
}

fn decode_pair(encoded: &str, scheme: &str) -> Result<(Zeroizing<String>, Zeroizing<String>), Status> {
    let malformed = || unauthenticated(format!("malformed {scheme} credentials"));
    let bytes = Zeroizing::new(STANDARD.decode(encoded).or_else(|_| STANDARD_NO_PAD.decode(encoded)).map_err(|_| malformed())?);
    let decoded = std::str::from_utf8(&bytes).map_err(|_| malformed())?;
    let (user, secret) = decoded.split_once(':').filter(|(user, _)| login_step::has_identity(user.len())).ok_or_else(malformed)?;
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
        let Some(value) = single_header(headers, "authorization", "more than one authorization header")? else {
            return Ok(Self::None);
        };
        let raw = value.to_str().map_err(|_| unauthenticated("invalid authorization header"))?;
        Self::from_header(raw)
    }

    fn from_header(raw: &'a str) -> Result<Self, Status> {
        let trimmed = raw.trim();
        let (scheme, encoded) = match trimmed.split_once(' ') {
            Some((scheme, value)) => (scheme, value.trim()),
            None => (trimmed, ""),
        };
        match login_step::pair_scheme(scheme.eq_ignore_ascii_case("basic"), scheme.eq_ignore_ascii_case("client")) {
            Some(login_step::Pair::Basic) => {
                let (user, secret) = decode_pair(encoded, "Basic")?;
                Ok(Self::Basic { raw, user, secret })
            }
            Some(login_step::Pair::Client) => {
                let (id, secret) = decode_pair(encoded, "Client")?;
                Ok(Self::Client { raw, id, secret })
            }
            None if login_step::accept_bearer(scheme.eq_ignore_ascii_case("bearer"), encoded.len()) => Ok(Self::Bearer(encoded)),
            None => Err(unauthenticated("unsupported authorization scheme")),
        }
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

}

/// The places of callers that nobody knows yet, apart from the places of calls. A login waits for a password hash or an
/// issuer, and one that will fail waits as long as any other, so it takes no place from a call whose caller is known.
pub struct LoginPlaces {
    places: Semaphore,
    sources: Arc<Shares<Option<IpAddr>>>,
}

impl LoginPlaces {
    /// `total` logins at once, of which one source has at most three quarters.
    pub fn new(total: usize) -> Self {
        Self { places: Semaphore::new(total), sources: Shares::of(total) }
    }

    /// Runs `login` for a connection from `remote` in one of the places. Without a free place, only a login that has
    /// nothing to wait for, such as one whose password was proved before, is answered.
    pub async fn run<T>(&self, remote: Option<SocketAddr>, login: impl Future<Output = Result<T, Status>>) -> Result<T, Status> {
        let place = self.sources.take(remote.map(|remote| source(remote.ip())))
            .and_then(|share| Some((share, self.places.try_acquire().ok()?)));
        match place {
            Some(_place) => login.await,
            None => login.now_or_never().unwrap_or_else(|| {
                Err(anomaly(Anomaly::overloaded(Overload::Connections, "The logins that can wait at once are in use")))
            }),
        }
    }
}

/// Whose share a login from `address` counts in: an IPv6 network of 64 bits is one source, since one host has all of it.
fn source(address: IpAddr) -> IpAddr {
    match address.to_canonical() {
        IpAddr::V4(address) => address.into(),
        IpAddr::V6(address) => Ipv6Addr::from_bits(login_step::source_network(address.to_bits())).into(),
    }
}

async fn outcome(
    authenticator: &Authenticator, listener: ListenerAuth, credentials: &Credentials<'_>,
    peer: Option<&str>, protocol: &str, with_chain: bool,
) -> Result<MethodOutcome, Status> {
    if login_step::chain_only(with_chain, !matches!(credentials, Credentials::None)) {
        return Ok(MethodOutcome::NoRule);
    }
    match credentials {
        Credentials::None => match listener.select(authenticator, None, peer).map_err(auth_error)? {
            Some(Method::Trust) => authenticator.name_trusted(None, peer).map_err(auth_error),
            _ => Err(unauthenticated("authentication required")),
        },
        Credentials::Bearer(_) => Err(unauthenticated("unknown session")),
        Credentials::Basic { user, secret, .. } => {
            let method = listener.select(authenticator, Some(user), peer).map_err(auth_error)?;
            basic_login(authenticator, method, user, secret, peer, protocol, with_chain).await
        }
        Credentials::Client { id, secret, .. } => {
            listener.client_credentials(authenticator, id, secret, peer).await.map_err(auth_error)
        }
    }
}

async fn basic_login(
    authenticator: &Authenticator, method: Option<Method>, user: &str, secret: &str,
    peer: Option<&str>, protocol: &str, with_chain: bool,
) -> Result<MethodOutcome, Status> {
    if login_step::unmatched_basic(with_chain, method.is_some()) {
        return Ok(MethodOutcome::NoRule);
    }
    match method {
        Some(Method::Trust) => authenticator.name_trusted(Some(user), peer).map_err(auth_error),
        Some(Method::Password) => authenticator.password_login(user, secret, peer).await.map_err(auth_error),
        Some(Method::ClientCredentials) => {
            Err(unauthenticated("send client credentials as `authorization: Client <base64(client-id:client-secret)>`"))
        }
        Some(Method::DeviceAuth) => Err(Status::unimplemented(format!("device authorisation isn't supported over {protocol}"))),
        None => Err(unauthenticated(format!("no authentication record found for user: {user}"))),
    }
}

/// A configured principal admitted over the listener's observed transport.
pub async fn configured(
    authenticator: &Authenticator, listener: ListenerAuth, credentials: &Credentials<'_>,
    peer: Option<&str>, protocol: &str,
) -> Result<Arc<Principal>, Status> {
    let outcome = outcome(authenticator, listener, credentials, peer, protocol, false).await?;
    authenticator.admit_configured(outcome).map_err(auth_error)
}

/// A chain admitted against the proved connection key and the listener's login outcome.
pub async fn admit_chain(
    authenticator: &Authenticator, listener: ListenerAuth, credentials: &Credentials<'_>,
    peer: Option<&str>, protocol: &str, chains: &ChainAdmission, raw: &[u8], proof: ConnectionProof, now: WallTime,
) -> Result<Arc<Principal>, Status> {
    rtdb_auth::require_chain_key(proof).map_err(auth_error)?;
    let outcome = outcome(authenticator, listener, credentials, peer, protocol, true).await?;
    chains.admit_login(raw, proof, outcome, now).await.map_err(auth_error)
}

/// The status an authentication anomaly answers with: a fault discloses nothing, a login that could not be judged keeps
/// its own status, and every other refusal is `UNAUTHENTICATED` with its message.
pub fn auth_error(error: Anomaly) -> Status {
    match error.category() {
        AnomalyCategory::Fault => Status::internal("authentication failed"),
        AnomalyCategory::Unsupported => Status::unimplemented(error.message.unwrap_or_default()),
        AnomalyCategory::Busy | AnomalyCategory::Unavailable | AnomalyCategory::Interrupted => anomaly(error),
        AnomalyCategory::Incorrect | AnomalyCategory::NotFound | AnomalyCategory::Forbidden | AnomalyCategory::Conflict => {
            rejected_login(error)
        },
    }
}

fn rejected_login(error: Anomaly) -> Status {
    let detail = error.rejected_grant_root().map(|_| rtdb_wire::error_codec::encode_error_bytes(&error));
    let mut status = unauthenticated(error.message.unwrap_or_else(|| "authentication failed".into()));
    if let Some(detail) = detail {
        status.metadata_mut().insert_bin("rtdb-error-bin", tonic::metadata::MetadataValue::from_bytes(&detail));
    }
    status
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
        let refused = capability_chain(&headers).unwrap_err();
        assert_eq!(refused.code(), tonic::Code::InvalidArgument, "another login does not help");
        let refusal = rtdb_adapter_api::status::decode_refusal(&refused).unwrap().unwrap();
        let Some(rtdb_adapter_api::data::v1::refusal::Reason::LimitExceeded(limit)) = refusal.reason else { panic!("a typed limit") };
        assert_eq!(limit.kind(), rtdb_adapter_api::data::v1::refusal::LimitKind::CapabilityChainBytes);
        assert_eq!(limit.limit, Some(MAX_CAPABILITY_CHAIN_HEADER_BYTES as u64));
    }

    #[tokio::test]
    async fn logins_that_wait_leave_places_for_other_sources_and_for_those_already_proved() {
        let places = LoginPlaces::new(4);
        let from = |address: &str| Some(SocketAddr::new(address.parse().unwrap(), 9));
        let mut waiting: Vec<_> = (0..3).map(|last| {
            let address = from(&format!("2001:db8::{last}"));
            Box::pin(places.run(address, std::future::pending::<Result<(), Status>>()))
        }).collect();
        for login in &mut waiting { assert!(login.as_mut().now_or_never().is_none()); }

        let wait = || async { tokio::task::yield_now().await; Ok::<_, Status>(()) };
        let refused = places.run(from("2001:db8::9"), wait()).await.unwrap_err();
        assert_eq!(rtdb_wire::grpc::decode_status_anomaly(&refused).unwrap().overload(), Some(Overload::Connections));
        assert!(places.run(from("2001:db8::9"), async { Ok::<_, Status>(()) }).await.is_ok(), "nothing to wait for");
        assert!(places.run(from("192.0.2.1"), wait()).await.is_ok(), "another source has the last place");
        waiting.pop();
        assert!(places.run(from("2001:db8::9"), wait()).await.is_ok());
    }

    #[test]
    fn a_login_that_was_not_judged_does_not_read_as_a_bad_credential() {
        use rtdb_value::error::{BusyKind, Kind, UnavailableKind};
        for kind in [Kind::Unavailable(UnavailableKind::Unavailable), Kind::Busy(BusyKind::ResourceExhausted)] {
            let status = auth_error(Anomaly::from_code(kind.code(), "not judged"));
            assert!(matches!(status.code(), tonic::Code::Unavailable | tonic::Code::ResourceExhausted));
        }
    }

    #[tokio::test]
    async fn a_bearer_token_never_logs_a_chain_in() {
        let auth = Authenticator::open(
            rtdb_auth::AuthConfig::Disabled, rtdb_budget::memory::MemoryBudget::new(1 << 20),
            rtdb_effects::system::monotonic(), None,
        ).await.unwrap();
        let headers = headers("Bearer sess-1");
        let credentials = Credentials::parse(&headers).unwrap();
        assert_eq!(outcome(&auth, ListenerAuth::Tls, &credentials, None, "gRPC", true).await.err().unwrap().code(), tonic::Code::Unauthenticated);
        assert!(matches!(outcome(&auth, ListenerAuth::Tls, &Credentials::None, None, "gRPC", true).await.unwrap(), MethodOutcome::NoRule));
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

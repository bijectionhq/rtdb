//! Operator certificates have one URI and no process identity.
use std::{sync::Arc, time::{Duration, SystemTime}};

use rtdb_crypto::{KeyDigest, PublicKey};
use rtdb_domain::names::CellName;
use bijection_effects::WallClock;
use rtdb_net::{Acceptance, NetStream, Network, dial_name};
use rtdb_value::error::Result;
use rustls::{ClientConfig, pki_types::{CertificateDer, ServerName}};

use crate::{Certificate, NodeIdentity, NodeKey, PeerPolicy, Trust, Usage, peer_step, certificate::{alternative_names, leaf, parse_certificate, text}, node::tls_error};
use rtdb_identity_records::{PoolAddress, names_step, subject::{invalid, same_cell}};

#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod operator_step;

const PREFIX: &str = "urn:rtdb:operator:";

#[derive(Clone, Debug, Eq, PartialEq)]
pub struct OperatorSubject {
    cell: CellName,
    name: String,
}

impl OperatorSubject {
    pub fn new(cell: &str, name: &str) -> Result<Self> {
        if !operator_step::may_name_operator(peer_step::is_operator_name(name.as_bytes()), name.as_bytes()) {
            return Err(invalid("Invalid operator name"));
        }
        Ok(Self { cell: CellName::try_from(cell.to_owned())?, name: name.to_owned() })
    }

    pub fn cell(&self) -> &CellName { &self.cell }
    pub fn name(&self) -> &str { &self.name }
    pub fn uri(&self) -> String { format!("{PREFIX}{}/{}", self.cell, self.name) }

    fn parse(leaf: &CertificateDer<'_>) -> Result<Self> {
        let cert = parse_certificate(leaf)?;
        let names = alternative_names(&cert)?;
        let (cell, name) = names_step::read_operator(&names)
            .ok_or_else(|| invalid("An operator certificate must have exactly one name, the URI of an operator"))?;
        Self::new(text(cell)?, text(name)?)
    }
}

#[derive(Clone, Debug)]
pub struct CertifiedOperator {
    subject: OperatorSubject,
    key: KeyDigest,
    not_after: SystemTime,
}

impl CertifiedOperator {
    fn verify(trust: &Trust, chain: &[CertificateDer<'_>], now: SystemTime) -> Result<Self> {
        let not_after = trust.validate(chain, now, Usage::Client)?;
        let leaf = leaf(chain)?;
        let subject = OperatorSubject::parse(leaf)?;
        let key = PublicKey::from_spki(parse_certificate(leaf)?.public_key().raw)?.digest();
        Ok(Self { subject, key, not_after })
    }

    pub fn subject(&self) -> &OperatorSubject { &self.subject }
    pub fn key(&self) -> KeyDigest { self.key }
    pub fn not_after(&self) -> SystemTime { self.not_after }
}

/// Client credentials for a single operator invocation.
#[derive(Clone)]
pub struct OperatorIdentity {
    key: KeyDigest,
    config: Arc<ClientConfig>,
    trust: Trust,
    control: PoolAddress,
}

impl OperatorIdentity {
    pub fn new(key: NodeKey, certificate: Certificate, trust: Trust, now: SystemTime) -> Result<Self> {
        let operator = CertifiedOperator::verify(&trust, certificate.chain(), now)?;
        if operator.key != key.digest() { return Err(invalid("The operator certificate does not certify this key")); }
        let control = PoolAddress::control(operator.subject.cell.as_str())?;
        let mut config = ClientConfig::builder_with_provider(Arc::clone(trust.provider()))
            .with_safe_default_protocol_versions().map_err(tls_error)?
            .dangerous().with_custom_certificate_verifier(trust.server_verifier(PeerPolicy::Pool(control.clone())))
            .with_client_auth_cert(certificate.chain().to_vec(), key.private_key_der()).map_err(tls_error)?;
        config.resumption = rustls::client::Resumption::disabled();
        config.alpn_protocols = vec![b"h2".to_vec()];
        Ok(Self { key: operator.key, config: Arc::new(config), trust, control })
    }

    pub fn key_digest(&self) -> KeyDigest { self.key }

    /// Validate Control's certificate at the same virtual instant as local issuance and renewal.
    #[cfg(feature = "sim")]
    pub fn with_simulation_clock(mut self, wall: Arc<dyn WallClock>) -> Self {
        let mut config = (*self.config).clone();
        config.time_provider = Arc::new(crate::node::SimulationTime(wall));
        self.config = Arc::new(config);
        self
    }

    pub async fn connect(&self, network: &dyn Network, wall: Arc<dyn WallClock>, addr: &str, within: Duration) -> Result<NetStream> {
        let stream = dial_name(network, addr, within).await?;
        let name = ServerName::try_from("rtdb-control").map_err(|_| invalid("Invalid server name"))?;
        #[cfg(feature = "sim")]
        let config = {
            let mut config = (*self.config).clone();
            config.time_provider = Arc::new(crate::node::SimulationTime(Arc::clone(&wall)));
            Arc::new(config)
        };
        #[cfg(not(feature = "sim"))]
        let config = self.config.clone();
        let stream = stream.secure_client(name, config, within).await?;
        let (stream, ()) = stream.admit_peer_lifetime(wall, |stream, now| {
            let chain = stream.peer_chain().ok_or_else(|| invalid("Missing Control certificate"))?;
            let peer = self.trust.verify(chain, now, Usage::Server)?;
            if !operator_step::is_control_endpoint(peer.scope == self.control, stream.alpn_protocol()) {
                return Err(invalid("Expected the cell's Control operator endpoint"));
            }
            Ok(((), peer.not_after))
        })?;
        Ok(stream)
    }
}

/// Server-side admission keeps the renewable Control identity and operator-only TLS policy together.
pub struct OperatorAdmission {
    control: NodeIdentity,
    acceptance: Acceptance,
    wall: Arc<dyn WallClock>,
}

impl OperatorAdmission {
    pub fn new(control: NodeIdentity, wall: Arc<dyn WallClock>) -> Result<Self> {
        let scope = control.scope();
        if !scope.is_control() { return Err(invalid("Only Control admits operators")); }
        let verifier = control.trust().verifier.client_verifier(Arc::new(move |leaf| {
            if OperatorSubject::parse(leaf).is_ok_and(|operator| same_cell(&operator.cell, &scope.cell)) {
                Ok(())
            } else {
                Err(rustls::Error::InvalidCertificate(rustls::CertificateError::ApplicationVerificationFailure))
            }
        }), true);
        let mut config = control.client_listener_with(verifier)?;
        config.alpn_protocols = vec![b"h2".to_vec()];
        Ok(Self { control, acceptance: Acceptance::Tls(Arc::new(config)), wall })
    }

    pub async fn accept(&self, stream: NetStream, within: Duration) -> Result<(NetStream, CertifiedOperator)> {
        let stream = stream.secure_server(&self.acceptance, within).await?;
        stream.admit_peer_lifetime(Arc::clone(&self.wall), |stream, now| {
            let chain = stream.peer_chain().ok_or_else(|| invalid("Missing operator certificate"))?;
            let actor = CertifiedOperator::verify(self.control.trust(), chain, now)?;
            if !same_cell(&actor.subject.cell, &self.control.scope().cell) || !operator_step::speaks_h2(stream.alpn_protocol()) {
                return Err(invalid("Expected an operator of this cell over HTTP/2"));
            }
            let cutoff = actor.not_after;
            Ok((actor, cutoff))
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::{UrnSubjectCodec, local::LocalAuthority};
    use rtdb_identity_records::{NodeSubject, SubjectCodec};
    use rtdb_net::MemoryNetwork;

    #[tokio::test]
    async fn operator_admission_is_disjoint_from_process_admission() {
        let wall = rtdb_effects::system::wall();
        let authority = LocalAuthority::new(rtdb_effects::system::entropy().as_ref(), wall.clone(), Duration::from_secs(60), UrnSubjectCodec::logkeeper()).unwrap();
        let now = wall.now().to_system_time().unwrap();
        let scope = PoolAddress::control("cell").unwrap();
        let process = NodeSubject::member(rtdb_domain::names::NodeId::new(uuid::Uuid::from_u128(1)).unwrap(), scope);
        let control = NodeIdentity::obtain(rtdb_effects::system::entropy().as_ref(), &authority.caller(process.clone()), authority.trust(), now).await.unwrap();
        let subject = OperatorSubject::new("cell", "alice").unwrap();
        let operator = authority.operator(rtdb_effects::system::entropy().as_ref(), subject.clone()).unwrap();
        let codec = UrnSubjectCodec::logkeeper();
        let mut mixed = codec.encode(&process);
        mixed.push(subject.uri());
        assert!(codec.decode(&mut mixed.iter().map(String::as_str)).is_err());
        assert!(CertifiedOperator::verify(&authority.trust(), &control.chain(), now).is_err());
        let admission = OperatorAdmission::new(control.clone(), wall.clone()).unwrap();
        let network = MemoryNetwork::new(rtdb_effects::system::monotonic());
        let mut listener = network.bind(rtdb_net::NetAddress::memory("operators")).await.unwrap();
        let within = Duration::from_secs(5);
        let accept = async { admission.accept(listener.accept().await.unwrap(), within).await };
        let (client, server) = tokio::join!(operator.connect(&network, wall.clone(), "mem://operators", within), accept);
        let (stream, actor) = server.unwrap();
        assert_eq!(actor.subject(), &subject);
        assert!(client.unwrap().peer_deadline().is_some() && stream.peer_deadline().is_some());
        assert!(authority.trust().verify(stream.peer_chain().unwrap(), now, Usage::Client).is_err());
        let foreign = authority.operator(rtdb_effects::system::entropy().as_ref(), OperatorSubject::new("other", "alice").unwrap()).unwrap();
        let mut process = (*control.client_config(PeerPolicy::Any).unwrap()).clone();
        process.alpn_protocols = vec![b"h2".to_vec()];
        for config in [foreign.config, Arc::new(process)] {
            let dial = async {
                let stream = dial_name(&network, "mem://operators", within).await.unwrap();
                stream.secure_client(ServerName::try_from("rtdb-control").unwrap(), config, within).await
            };
            let accept = async { admission.accept(listener.accept().await.unwrap(), within).await };
            assert!(tokio::join!(dial, accept).1.is_err());
        }
    }

    #[cfg(feature = "sim")]
    #[test]
    fn operator_connect_validates_control_certificate_against_simulation_clock() {
        let driver = rtdb_effects::deterministic::DeterministicEffects::new(
            rtdb_effects::deterministic::Seed(7),
            rtdb_effects::deterministic::FaultPlan::empty(),
        )
        .unwrap();
        let effects = driver.effects();
        driver.block_on(async {
            let wall = effects.wall().clone();
            let authority = LocalAuthority::new(effects.entropy().as_ref(), wall.clone(), Duration::from_secs(60), UrnSubjectCodec::logkeeper()).unwrap();
            let now = wall.now().to_system_time().unwrap();
            let scope = PoolAddress::control("cell").unwrap();
            let process = NodeSubject::member(rtdb_domain::names::NodeId::new(uuid::Uuid::from_u128(2)).unwrap(), scope);
            let control = NodeIdentity::obtain(effects.entropy().as_ref(), &authority.caller(process), authority.trust(), now)
                .await
                .unwrap()
                .with_simulation_clock(wall.clone());
            let subject = OperatorSubject::new("cell", "sim-op").unwrap();
            let operator = authority.operator(effects.entropy().as_ref(), subject.clone()).unwrap();
            let admission = OperatorAdmission::new(control, wall.clone()).unwrap();
            let network = MemoryNetwork::new(effects.monotonic().clone());
            let mut listener = network.bind(rtdb_net::NetAddress::memory("sim-operators")).await.unwrap();
            let within = Duration::from_secs(5);
            let accept = async { admission.accept(listener.accept().await.unwrap(), within).await };
            let (client, server) = tokio::join!(operator.connect(&network, wall.clone(), "mem://sim-operators", within), accept);
            assert!(client.is_ok(), "simulated operator TLS handshake failed: {:?}", client.err());
            let (_, actor) = server.unwrap();
            assert_eq!(actor.subject(), &subject);
        });
    }
}

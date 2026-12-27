//! An HTTPS origin in memory, for the tests of a crate that calls a service through [`AwsHttpClient`].

use std::{num::NonZeroUsize, sync::Arc};

use rcgen::{BasicConstraints, CertificateParams, IsCa, Issuer, KeyPair};
use rtdb_net::{Acceptance, BoundListener, MemoryNetwork, NetAddress, Network};
use rustls::pki_types::{PrivateKeyDer, PrivatePkcs8KeyDer};

use crate::{AwsHttpClient, HttpClient, Infrastructure, InfrastructureEndpoint, NonZeroTimeout, TrustAnchors};

/// A listener for `https://{host}` with its certificate, a client granted that origin alone, and the origin's URL.
#[allow(clippy::unwrap_used, reason = "A fixture that cannot be built fails its test.")]
pub async fn memory_origin(host: &str) -> (Box<dyn BoundListener>, Acceptance, AwsHttpClient, String) {
    let mut ca_params = CertificateParams::default();
    ca_params.is_ca = IsCa::Ca(BasicConstraints::Unconstrained);
    let ca_key = KeyPair::generate().unwrap();
    let ca = ca_params.self_signed(&ca_key).unwrap();
    let issuer = Issuer::new(ca_params, ca_key);
    let key = KeyPair::generate().unwrap();
    let leaf = CertificateParams::new(vec![host.into()]).unwrap().signed_by(&key, &issuer).unwrap();
    let tls = rustls::ServerConfig::builder_with_provider(Arc::new(rustls::crypto::aws_lc_rs::default_provider()))
        .with_safe_default_protocol_versions().unwrap().with_no_client_auth()
        .with_single_cert(vec![leaf.der().clone()], PrivateKeyDer::Pkcs8(PrivatePkcs8KeyDer::from(key.serialize_der()))).unwrap();
    let network = Arc::new(MemoryNetwork::new(rtdb_effects::system::monotonic()));
    let listener = network.bind(NetAddress::memory(format!("{host}:443"))).await.unwrap();
    let origin = format!("https://{host}");
    let anchors = TrustAnchors::new(vec![ca.der().as_ref().to_vec()]).unwrap();
    let endpoint = InfrastructureEndpoint::new(&origin, Some(anchors)).unwrap();
    let grant = Infrastructure::new(network, vec![endpoint], None).unwrap();
    let http = AwsHttpClient::new(
        HttpClient::new(grant, rtdb_budget::memory::MemoryBudget::new(1 << 20)),
        NonZeroTimeout::from_secs(5).unwrap(), NonZeroUsize::new(1 << 20).unwrap(),
    );
    (listener, Acceptance::Tls(Arc::new(tls)), http, origin)
}

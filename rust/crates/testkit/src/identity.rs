//! A deterministic fake of the identity port for the simulator.
//!
//! One `FakeAuthority` is the regional root. `caller` binds a port to a
//! simulated task role, so, as with the real issuance function, the caller
//! never chooses its names. Validity comes from the supplied clock, serial
//! numbers count up, and `set_reachable(false)` simulates a CA outage.

use std::{
    sync::{
        Arc,
        atomic::{AtomicBool, AtomicU64, Ordering},
    },
    time::{Duration, SystemTime},
};

use async_trait::async_trait;
use rcgen::{
    BasicConstraints, CertificateParams, CertificateSigningRequestParams, DistinguishedName, DnType,
    ExtendedKeyUsagePurpose, IsCa, Issuer, KeyPair, KeyUsagePurpose, SanType, SerialNumber,
    string::Ia5String,
};
use rtdb_value::error::{Anomaly, AnomalyCategory, Result};
use rustls::pki_types::{CertificateDer, CertificateSigningRequestDer};
use time::OffsetDateTime;

use rtdb_effects::WallClock;
use rtdb_identity::{
    Certificate, Certified, IdentityPort, NodeKey, NodeSubject, SubjectCodec, Trust, Usage, issuance::CertificateAuthority,
};

pub struct FakeAuthority {
    issuer: Issuer<'static, KeyPair>,
    root: CertificateDer<'static>,
    trust: Trust,
    codec: Arc<dyn SubjectCodec>,
    wall: Arc<dyn WallClock>,
    lifetime: Duration,
    serial: AtomicU64,
    reachable: AtomicBool,
}

impl FakeAuthority {
    /// `lifetime` is `T_cert`.
    pub fn new(wall: Arc<dyn WallClock>, lifetime: Duration, codec: impl SubjectCodec + 'static) -> Result<Arc<Self>> {
        let key = KeyPair::generate().map_err(fault)?;
        let mut params = CertificateParams::default();
        params.distinguished_name = DistinguishedName::new();
        params
            .distinguished_name
            .push(DnType::CommonName, "rtdb simulated regional root");
        params.is_ca = IsCa::Ca(BasicConstraints::Unconstrained);
        params.key_usages = vec![KeyUsagePurpose::KeyCertSign, KeyUsagePurpose::CrlSign];
        params.not_before = OffsetDateTime::UNIX_EPOCH;
        params.not_after = OffsetDateTime::from(SystemTime::UNIX_EPOCH + Duration::from_secs(1 << 36));
        params.serial_number = Some(SerialNumber::from(1u64));
        let root = params.self_signed(&key).map_err(fault)?.der().clone();
        let codec: Arc<dyn SubjectCodec> = Arc::new(codec);
        let trust = Trust::new(std::slice::from_ref(&root), Arc::clone(&codec))?;
        Ok(Arc::new(Self {
            issuer: Issuer::new(params, key),
            root,
            trust,
            codec,
            wall,
            lifetime,
            serial: AtomicU64::new(2),
            reachable: AtomicBool::new(true),
        }))
    }

    pub fn trust(&self) -> Trust {
        self.trust.clone()
    }

    pub fn root(&self) -> &CertificateDer<'static> {
        &self.root
    }

    pub fn set_reachable(&self, reachable: bool) {
        self.reachable.store(reachable, Ordering::SeqCst);
    }

    /// A port for one simulated process whose task role maps to `subject`.
    pub fn caller(self: &Arc<Self>, subject: NodeSubject) -> FakePort {
        FakePort {
            authority: Arc::clone(self),
            subject,
        }
    }

    fn sign(&self, csr: &[u8], subject: &NodeSubject, not_after: SystemTime) -> Result<Certificate> {
        if !self.reachable.load(Ordering::SeqCst) {
            return Err(Anomaly::new(
                AnomalyCategory::Unavailable,
                "rtdb.identity/ca-unreachable",
                "The simulated CA is unreachable",
            ));
        }
        let request = CertificateSigningRequestParams::from_der(&CertificateSigningRequestDer::from(csr))
            .map_err(|_| Anomaly::new(
                AnomalyCategory::Forbidden,
                "rtdb.identity/invalid-certificate",
                "The CSR is malformed or not signed by its key",
            ))?;
        let mut params = CertificateParams::default();
        params.distinguished_name = DistinguishedName::new();
        params
            .distinguished_name
            .push(DnType::CommonName, subject.node.to_string());
        params.subject_alt_names = self.codec.encode(subject)
            .into_iter()
            .map(|uri| Ia5String::try_from(uri).map(SanType::URI).map_err(fault))
            .collect::<Result<_>>()?;
        params.key_usages = vec![KeyUsagePurpose::DigitalSignature];
        params.extended_key_usages = vec![
            ExtendedKeyUsagePurpose::ClientAuth,
            ExtendedKeyUsagePurpose::ServerAuth,
        ];
        params.use_authority_key_identifier_extension = true;
        params.not_before = OffsetDateTime::from(self.wall.now().to_system_time().unwrap_or(SystemTime::UNIX_EPOCH));
        params.not_after = OffsetDateTime::from(not_after);
        params.serial_number = Some(SerialNumber::from(self.serial.fetch_add(1, Ordering::SeqCst)));
        let leaf = params
            .signed_by(&request.public_key, &self.issuer)
            .map_err(fault)?;
        Certificate::new(vec![leaf.der().clone()])
    }
}

#[async_trait]
impl CertificateAuthority for FakeAuthority {
    async fn issue(&self, csr: &[u8], subject: &NodeSubject, not_after: SystemTime) -> Result<Certificate> {
        self.sign(csr, subject, not_after)
    }
}

pub struct FakePort {
    authority: Arc<FakeAuthority>,
    subject: NodeSubject,
}

impl FakePort {
    fn issue(&self, key: &NodeKey) -> Result<Certificate> {
        let not_after = self.authority.wall.now().saturating_add(self.authority.lifetime)
            .to_system_time().unwrap_or(SystemTime::UNIX_EPOCH);
        self.authority.sign(&key.csr()?, &self.subject, not_after)
    }
}

#[async_trait]
impl IdentityPort for FakePort {
    async fn obtain(&self, key: &NodeKey) -> Result<Certificate> {
        self.issue(key)
    }

    async fn renew(&self, key: &NodeKey) -> Result<Certificate> {
        self.issue(key)
    }

    fn verify(&self, chain: &[CertificateDer<'_>], now: SystemTime) -> Result<Certified> {
        self.authority.trust.verify(chain, now, Usage::Client)
    }
}

fn fault(error: rcgen::Error) -> Anomaly {
    Anomaly::fault("rtdb.identity/fake-ca", error.to_string())
}

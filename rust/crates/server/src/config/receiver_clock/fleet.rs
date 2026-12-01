use std::{io::ErrorKind, num::NonZeroUsize, path::PathBuf, sync::{Arc, Mutex}};

use rtdb_crypt::receiver_clock::{ReceiverCertificateBinding, VerifiedReceiverCertificate};
use rtdb_flight_sql::TimedStoreClocks;
use rtdb_format::config::{Yaml, YamlFields};
use rtdb_node::{ApplicationPlacement, CertifiedDecisionClock};
use rtdb_types::Result;
use serde::Deserialize;
use tokio::io::AsyncReadExt;
use uuid::Uuid;

use super::{MAX_INSTALLATION_BYTES, Transport, invalid, nonzero_hex};

#[derive(Clone)]
pub(crate) struct Fleet {
    installations: PathBuf,
    issuer: [u8; 32],
    purpose: String,
    cell: String,
    image: String,
    transport: Transport,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Site {
    domain: Uuid,
    service_scope: String,
    certificate: String,
}

impl Fleet {
    pub(crate) fn decode(value: Yaml) -> Result<Self> {
        let mut fields = YamlFields::new(value, "fundedReceiverClockFleet")?;
        let installations = PathBuf::from(fields.required_string("installationDirectory")?);
        let issuer = nonzero_hex(&fields.required_string("issuer")?).ok_or_else(invalid)?;
        let purpose = fields.required_string("purpose")?;
        let cell = fields.required_string("cell")?;
        let image = fields.required_string("image")?;
        let transport = Transport::decode_fleet(fields.take("transport").ok_or_else(invalid)?)?;
        fields.finish()?;
        if !installations.is_absolute() || purpose.is_empty() || cell.is_empty() || image.is_empty() {
            return Err(invalid());
        }
        Ok(Self { installations, issuer, purpose, cell, image, transport })
    }

    pub(crate) fn clocks(&self) -> Arc<dyn TimedStoreClocks> {
        Arc::new(MountedClocks {
            fleet: self.clone(),
            verified: Mutex::new(lru::LruCache::new(NonZeroUsize::new(16_384).unwrap())),
        })
    }
}

struct CachedClock {
    fingerprint: [u8; 32],
    clock: Arc<CertifiedDecisionClock>,
}

struct MountedClocks {
    fleet: Fleet,
    verified: Mutex<lru::LruCache<(Uuid, Uuid), CachedClock>>,
}

impl std::fmt::Debug for MountedClocks {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter.debug_struct("MountedClocks").finish_non_exhaustive()
    }
}

#[async_trait::async_trait]
impl TimedStoreClocks for MountedClocks {
    async fn clock_for(&self, placement: Option<ApplicationPlacement>, incarnation: [u8; 16])
        -> Result<Option<Arc<CertifiedDecisionClock>>> {
        let Some(placement) = placement else { return Ok(None); };
        let source = Uuid::from_bytes(incarnation);
        let fleet = &self.fleet;
        let path = fleet.installations.join(format!("{source}.json"));
        let metadata = match tokio::fs::symlink_metadata(&path).await {
            Ok(metadata) if metadata.is_file() && metadata.len() <= MAX_INSTALLATION_BYTES => metadata,
            Err(error) if error.kind() == ErrorKind::NotFound => return Ok(None),
            _ => return Err(invalid()),
        };
        let file = match tokio::fs::File::open(path).await {
            Ok(file) => file,
            Err(error) if error.kind() == ErrorKind::NotFound => return Ok(None),
            Err(_) => return Err(invalid()),
        };
        let mut bytes = Vec::with_capacity(metadata.len() as usize);
        file.take(MAX_INSTALLATION_BYTES + 1).read_to_end(&mut bytes).await.map_err(|_| invalid())?;
        if bytes.len() as u64 > MAX_INSTALLATION_BYTES { return Err(invalid()); }
        let fingerprint = ring::digest::digest(&ring::digest::SHA256, &bytes).as_ref().try_into().unwrap();
        let key = (placement.installation, source);
        let lookup = |cache: &mut lru::LruCache<_, CachedClock>| {
            cache.get(&key).filter(|cached| cached.fingerprint == fingerprint).map(|cached| cached.clock.clone())
        };
        if let Some(clock) = lookup(&mut self.verified.lock().expect("verified clocks")) {
            return Ok(Some(clock));
        }
        let site: Site = serde_json::from_slice(&bytes).map_err(|_| invalid())?;
        let certificate = VerifiedReceiverCertificate::verify(site.certificate.as_bytes(), ReceiverCertificateBinding {
            issuer: &fleet.issuer, purpose: &fleet.purpose, source, deployment: placement.installation,
            cell: &fleet.cell, image: &fleet.image, service_scope: &site.service_scope,
        })?;
        let domain = *site.domain.as_bytes();
        let receiver = fleet.transport.bind(&fleet.purpose, domain,
            &site.certificate, &site.service_scope, &fleet.issuer, &certificate)?;
        let clock = Arc::new(CertifiedDecisionClock::new(Arc::new(receiver), certificate, domain)?);
        let mut verified = self.verified.lock().expect("verified clocks");
        if let Some(clock) = lookup(&mut verified) { return Ok(Some(clock)); }
        verified.put(key, CachedClock { fingerprint, clock: clock.clone() });
        Ok(Some(clock))
    }
}

#[cfg(all(test, unix))]
mod tests {
    use std::{fs, os::unix::fs::PermissionsExt as _};

    use ring::signature::{Ed25519KeyPair, KeyPair as _};
    use rtdb_node::DecisionClock;
    use serde_json::json;
    use tokio::{io::{AsyncReadExt as _, AsyncWriteExt as _}, net::UnixListener};

    use super::*;

    fn hex(bytes: &[u8]) -> String {
        bytes.iter().map(|byte| format!("{byte:02x}")).collect()
    }

    #[tokio::test]
    async fn timed_store_two_placed_installations_sample_their_exact_clocks_concurrently() {
        let mount = tempfile::tempdir().unwrap();
        let socket = mount.path().join("clock.sock");
        let issuer = Ed25519KeyPair::from_seed_unchecked(&[7; 32]).unwrap();
        let signer = Ed25519KeyPair::from_seed_unchecked(&[8; 32]).unwrap();
        let purpose = "bijection.rtdb.durable-acceptance-clock.v4";
        let binding = |index: u128| {
            let source = Uuid::from_u128(10 + index);
            let deployment = Uuid::from_u128(20 + index);
            let domain = Uuid::from_u128(30 + index);
            let scope = hex(&[index as u8; 32]);
            let evidence = [index as u8 + 16; 32];
            let statement = json!({
                "purpose": purpose, "deployment": deployment, "source": source, "cell": "cell",
                "rtdbImage": "image", "serviceScope": scope, "maxStageToDurableLagNs": 1500,
                "maxJournalClockErrorNs": 999, "expiresAtNs": 20_000_000_000u64, "evidenceSha256": hex(&evidence),
            }).to_string();
            let certificate = json!({
                "signature": hex(issuer.sign(statement.as_bytes()).as_ref()), "statement": statement,
            }).to_string();
            let file = mount.path().join(format!("{source}.json"));
            fs::write(file, json!({ "domain": domain, "service_scope": scope, "certificate": certificate }).to_string()).unwrap();

            let mut prefix = b"rtdb/native/receiver-clock/v1\0bijection.rtdb.durable-acceptance-clock.v4\0".to_vec();
            prefix.extend_from_slice(source.as_bytes());
            prefix.extend_from_slice(domain.as_bytes());
            prefix.extend_from_slice(ring::digest::digest(&ring::digest::SHA256, certificate.as_bytes()).as_ref());
            prefix.extend_from_slice(&evidence);
            (ApplicationPlacement { installation: deployment, directory_epoch: 7 }, *source.as_bytes(), domain, prefix)
        };
        let (a_placement, a_source, a_domain, a_prefix) = binding(1);
        let (b_placement, b_source, b_domain, b_prefix) = binding(2);
        let yaml = format!(
            "fundedReceiverClockFleet:\n  installationDirectory: {}\n  issuer: \"{}\"\n  purpose: {purpose}\n  cell: cell\n  image: image\n  transport:\n    socket: {}\n    verificationKey: \"{}\"\n    timeoutMillis: 1000\n",
            mount.path().display(), hex(issuer.public_key().as_ref()), socket.display(), hex(signer.public_key().as_ref()),
        );
        let config = crate::config::NodeConfiguration::from_yaml_with_environment(&yaml, &|_| None, false).unwrap();
        let clocks = config.funded_receiver_clock_fleet.unwrap().clocks();
        let a = clocks.clock_for(Some(a_placement), a_source).await.unwrap().unwrap();
        let b = clocks.clock_for(Some(b_placement), b_source).await.unwrap().unwrap();
        assert!(Arc::ptr_eq(&a, &clocks.clock_for(Some(a_placement), a_source).await.unwrap().unwrap()));
        assert!(clocks.clock_for(Some(a_placement), b_source).await.is_err());
        assert!(clocks.clock_for(None, a_source).await.unwrap().is_none());
        assert!(!a.supports_timed_store(b_source));
        assert!(!b.supports_timed_store(a_source));

        let listener = UnixListener::bind(&socket).unwrap();
        fs::set_permissions(&socket, fs::Permissions::from_mode(0o660)).unwrap();
        let serve = tokio::spawn(async move {
            let (mut first, _) = listener.accept().await.unwrap();
            let (mut second, _) = listener.accept().await.unwrap();
            let mut seen = Vec::new();
            for connection in [&mut first, &mut second] {
                let mut request = vec![0; a_prefix.len() + 32];
                connection.read_exact(&mut request).await.unwrap();
                let sample = if request.starts_with(&a_prefix) {
                    1_100_000_000
                } else {
                    assert!(request.starts_with(&b_prefix));
                    1_200_000_000
                };
                seen.push(sample);
                let reading: Vec<_> = [41u64, 50, sample, 999].into_iter().flat_map(u64::to_be_bytes).collect();
                request.extend_from_slice(&reading);
                connection.write_all(&reading).await.unwrap();
                connection.write_all(signer.sign(&request).as_ref()).await.unwrap();
                connection.shutdown().await.unwrap();
            }
            assert_ne!(seen[0], seen[1]);
        });
        let (a_sample, b_sample) = tokio::join!(a.observe(), b.observe());
        serve.await.unwrap();
        let a_sample = a_sample.unwrap();
        let b_sample = b_sample.unwrap();
        assert_eq!((a_sample.domain, a_sample.instant.0), (*a_domain.as_bytes(), 1_100_001));
        assert_eq!((b_sample.domain, b_sample.instant.0), (*b_domain.as_bytes(), 1_200_001));

        fs::remove_file(mount.path().join(format!("{}.json", Uuid::from_bytes(a_source)))).unwrap();
        assert!(clocks.clock_for(Some(a_placement), a_source).await.unwrap().is_none());
        assert!(clocks.clock_for(Some(b_placement), b_source).await.unwrap().is_some());
    }
}

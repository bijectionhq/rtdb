use std::{collections::HashSet, fs::OpenOptions, io::Write};

use base64::{Engine, engine::general_purpose::STANDARD};
use serde::Deserialize;
use tempfile::TempDir;
use tokio_rustls::rustls::pki_types::{CertificateDer, PrivateKeyDer, pem::PemObject};
use x509_parser::{extensions::GeneralName, parse_x509_certificate};
use zeroize::{Zeroize, Zeroizing};

use super::{
    Genesis, JournalFile, JournalTrustAnchor, MAX_BINDING_BYTES, Result, StreamId, invalid,
    parse_root, validate_url,
};

const BINDING_VARIABLE: &str = "RTDB_JOURNAL_BINDING";
const CLIENT_COUNT_VARIABLE: &str = "RTDB_JOURNAL_CLIENT_COUNT";
const MAX_CLIENTS: usize = 8;
const CLIENT_URI: &str = "urn:logkeeper:client:";

/// One commissioned root and its stable, numbered client identities.
pub(crate) struct InstalledJournal {
    url: String,
    anchor: JournalTrustAnchor,
    root: StreamId,
    root_genesis: Genesis,
    stream_quota_bytes: Option<std::num::NonZeroU64>,
    clients: Vec<(String, Client)>,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Manifest {
    url: String,
    anchor: String,
    root: String,
    root_genesis: String,
    stream_quota_bytes: Option<std::num::NonZeroU64>,
    clients: Vec<Client>,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Client {
    certificate: String,
    private_key: String,
    ca: String,
}

impl Drop for Client {
    fn drop(&mut self) {
        self.private_key.zeroize();
    }
}

impl InstalledJournal {
    pub(crate) fn from_environment(environment: impl Fn(&str) -> Option<String>) -> Result<Self> {
        let count = environment(CLIENT_COUNT_VARIABLE)
            .and_then(|value| value.parse::<usize>().ok())
            .filter(|count| (1..=MAX_CLIENTS).contains(count))
            .ok_or_else(|| {
                invalid(format!(
                    "{CLIENT_COUNT_VARIABLE} must be between 1 and {MAX_CLIENTS}"
                ))
            })?;
        let document = Zeroizing::new(
            environment(BINDING_VARIABLE)
                .filter(|value| !value.trim().is_empty())
                .ok_or_else(|| invalid(format!("Installed Multi requires {BINDING_VARIABLE}")))?,
        );
        if document.len() as u64 > MAX_BINDING_BYTES {
            return Err(invalid(format!("{BINDING_VARIABLE} exceeds 64 KiB")));
        }
        let Manifest {
            url,
            anchor,
            root,
            root_genesis,
            stream_quota_bytes,
            clients,
        } = serde_json::from_str(&document)
            .map_err(|_| invalid(format!("Invalid {BINDING_VARIABLE} manifest")))?;
        if clients.len() != count {
            return Err(invalid(format!(
                "{BINDING_VARIABLE} must contain {count} clients"
            )));
        }
        validate_url(&url)?;
        let (root, root_genesis) = parse_root(&root, &root_genesis)?;
        let anchor = STANDARD
            .decode(anchor)
            .map_err(|_| invalid("A journal binding anchor is standard base64"))?;
        let anchor = JournalTrustAnchor::read_from(&mut anchor.as_slice())
            .map_err(|_| invalid("A journal binding anchor must be a Logkeeper trust anchor"))?;

        let mut identities = HashSet::with_capacity(count);
        let clients = clients
            .into_iter()
            .map(|client| {
                let identity = client.identity()?;
                if !identities.insert(identity.clone()) {
                    return Err(invalid(
                        "Each journal client slot requires a distinct Logkeeper identity",
                    ));
                }
                CertificateDer::from_pem_slice(client.ca.as_bytes())
                    .map_err(|_| invalid("Each journal client requires a PEM CA certificate"))?;
                PrivateKeyDer::from_pem_slice(client.private_key.as_bytes())
                    .map_err(|_| invalid("Each journal client requires a PEM private key"))?
                    .zeroize();
                Ok((identity, client))
            })
            .collect::<Result<_>>()?;
        Ok(Self {
            url,
            anchor,
            root,
            root_genesis,
            stream_quota_bytes,
            clients,
        })
    }

    pub(crate) fn client_identities(&self) -> impl Iterator<Item = &str> {
        self.clients.iter().map(|(identity, _)| identity.as_str())
    }

    /// Materializes only the claimed identity. The caller retains the directory
    /// until every transport using its credentials has closed.
    pub(crate) fn materialize(self, slot: usize) -> Result<(JournalFile, TempDir)> {
        let (_, client) = self
            .clients
            .get(slot)
            .ok_or_else(|| invalid("Invalid journal client slot"))?;
        let mut builder = tempfile::Builder::new();
        builder.prefix("rtdb-journal-");
        #[cfg(unix)]
        {
            use std::os::unix::fs::PermissionsExt;
            builder.permissions(std::fs::Permissions::from_mode(0o700));
        }
        let directory = builder.tempdir().map_err(credential_error)?;
        for (name, pem) in [
            ("certificate.pem", &client.certificate),
            ("private-key.pem", &client.private_key),
            ("ca.pem", &client.ca),
        ] {
            let mut options = OpenOptions::new();
            options.write(true).create_new(true);
            #[cfg(unix)]
            {
                use std::os::unix::fs::OpenOptionsExt;
                options.mode(0o600);
            }
            options
                .open(directory.path().join(name))
                .and_then(|mut file| file.write_all(pem.as_bytes()))
                .map_err(credential_error)?;
        }
        let binding = JournalFile {
            url: self.url,
            anchor: self.anchor,
            root: self.root,
            root_genesis: self.root_genesis,
            stream_quota_bytes: self.stream_quota_bytes,
            tls_dir: directory.path().to_owned(),
        };
        Ok((binding, directory))
    }
}

impl Client {
    fn identity(&self) -> Result<String> {
        let malformed = || {
            invalid(
                "Each journal client needs one Logkeeper client URI SAN in its leaf certificate",
            )
        };
        let leaf =
            CertificateDer::from_pem_slice(self.certificate.as_bytes()).map_err(|_| malformed())?;
        let (remaining, leaf) = parse_x509_certificate(leaf.as_ref()).map_err(|_| malformed())?;
        if !remaining.is_empty() {
            return Err(malformed());
        }
        let names = leaf
            .subject_alternative_name()
            .map_err(|_| malformed())?
            .ok_or_else(malformed)?;
        let mut identities = names
            .value
            .general_names
            .iter()
            .filter_map(|name| match name {
                GeneralName::URI(uri) if uri.starts_with(CLIENT_URI) => Some(*uri),
                _ => None,
            });
        let identity = identities
            .next()
            .filter(|uri| (CLIENT_URI.len() + 1..=4096).contains(&uri.len()))
            .ok_or_else(malformed)?;
        if identities.next().is_some() {
            return Err(malformed());
        }
        Ok(identity.into())
    }
}

fn credential_error(error: std::io::Error) -> rtdb_types::Anomaly {
    rtdb_types::Anomaly::fault("rtdb.multi/journal-credentials", error.to_string())
}

#[cfg(test)]
mod tests {
    use bytes::Bytes;
    use rtdb_stream_journal::testing::{Cluster, Options};
    use rtdb_stream_journal::text::{genesis_to_text, stream_to_text};
    use serde_json::{Value, json};

    use super::*;

    fn read(count: &str, document: &str) -> Result<InstalledJournal> {
        InstalledJournal::from_environment(|name| match name {
            CLIENT_COUNT_VARIABLE => Some(count.into()),
            BINDING_VARIABLE => Some(document.into()),
            _ => None,
        })
    }

    async fn manifest() -> (Value, Genesis) {
        let cluster = Cluster::in_memory(Options::new(["urn:logkeeper:client:test"]))
            .await
            .unwrap();
        let genesis = Genesis::new(Bytes::from_static(b"root genesis"));
        let mut anchor = Vec::new();
        cluster.anchor().write_to(&mut anchor).unwrap();
        (
            json!({
                "url": cluster.url(),
                "anchor": STANDARD.encode(anchor),
                "root": stream_to_text(genesis.stream_id()),
                "root_genesis": genesis_to_text(&genesis),
                "stream_quota_bytes": 1 << 20,
                "clients": [client("first"), client("second")],
            }),
            genesis,
        )
    }

    fn client(name: &str) -> Value {
        let mut params = rcgen::CertificateParams::default();
        let uri = format!("{CLIENT_URI}{name}").try_into().unwrap();
        params.subject_alt_names.push(rcgen::SanType::URI(uri));
        let key = rcgen::KeyPair::generate().unwrap();
        let certificate = params.self_signed(&key).unwrap().pem();
        json!({
            "certificate": certificate,
            "private_key": key.serialize_pem(),
            "ca": certificate,
        })
    }

    #[tokio::test]
    async fn the_claimed_client_uses_the_shared_root_and_owns_its_private_files() {
        let (manifest, genesis) = manifest().await;
        let installed = read("2", &manifest.to_string()).ok().unwrap();
        assert_eq!(
            installed.client_identities().collect::<Vec<_>>(),
            ["urn:logkeeper:client:first", "urn:logkeeper:client:second"]
        );
        let (binding, files) = installed.materialize(1).unwrap();
        assert_eq!(binding.root, genesis.stream_id());
        assert_eq!(binding.root_genesis, genesis);
        assert_eq!(binding.binding().stream_quota_bytes.unwrap().get(), 1 << 20);
        let credentials = binding.credentials();
        assert_eq!(
            std::fs::read_to_string(&credentials.certificate).unwrap(),
            manifest["clients"][1]["certificate"].as_str().unwrap()
        );
        #[cfg(unix)]
        {
            use std::os::unix::fs::PermissionsExt;
            assert_eq!(
                std::fs::metadata(&binding.tls_dir)
                    .unwrap()
                    .permissions()
                    .mode()
                    & 0o077,
                0
            );
            assert_eq!(
                std::fs::metadata(&credentials.private_key)
                    .unwrap()
                    .permissions()
                    .mode()
                    & 0o077,
                0
            );
        }
        drop(files);
        assert!(!binding.tls_dir.exists());
    }

    #[tokio::test]
    async fn the_manifest_refuses_an_uncommissioned_root_or_credential_slots() {
        let (mut manifest, _) = manifest().await;
        for count in ["", "0", "1", "9"] {
            assert!(read(count, &manifest.to_string()).is_err(), "{count}");
        }
        assert!(read("2", "").is_err());
        let original = manifest["clients"][1].clone();
        manifest["clients"][1] = client("first");
        assert!(read("2", &manifest.to_string()).is_err());
        manifest["clients"][1] = original;
        manifest["root"] = json!(stream_to_text(StreamId(4)));
        assert!(read("2", &manifest.to_string()).is_err());
    }
}

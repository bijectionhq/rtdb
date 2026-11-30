use std::{collections::BTreeMap, fs::File, io::Read as _, path::PathBuf};

use legacy_journal::Lsn;
use rtdb_stream_journal::{
    HistoryInclusion, JournalTrustAnchor, StreamId,
    authenticated::{CatalogRoot, Inclusion},
};
use rtdb_types::{Anomaly, Result};
use serde::Deserialize;
use serde_json::{Value, json};
use sha2::{Digest, Sha256};
use uuid::Uuid;

use super::{arguments_error, binding, digest_hex, hex_digest, id, take};
use rtdb_lineage::{
    ApplicationStream, Authorization, Binding, ControlStream, PublicationProof, SettlementCut, SignedAuthorization,
    verify_settlement_at, verify_signed_settlement,
};

const MAX_EVIDENCE_BYTES: u64 = 16 * 1024 * 1024;

#[derive(Clone, Debug)]
pub(super) struct Verification {
    database: String,
    authority: Uuid,
    application: ApplicationProofSource,
    /// The anchor of the journal that holds the control stream, and the stream.
    control_anchor: JournalTrustAnchor,
    control_stream: StreamId,
    predecessor: Binding,
    /// The closed cut the issuer expects, or none to accept an open floor.
    cut: Option<SettlementCut>,
    evidence: PathBuf,
}

#[derive(Clone, Debug)]
enum ApplicationProofSource {
    Catalog(CatalogRoot),
    Signed { anchor: JournalTrustAnchor, stream: StreamId },
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Evidence<A, I> {
    authorization: A,
    publication: Option<PublicationProof>,
    inclusion: Option<I>,
}

impl Verification {
    pub(super) fn parse(database: String, mut fields: BTreeMap<String, String>) -> Result<Self> {
        let authority = id(take(&mut fields, "--authority-id")?)?;
        let application = match (
            fields.remove("--application-root"),
            fields.remove("--application-anchor"),
            fields.remove("--application-stream"),
        ) {
            (Some(root), None, None) => ApplicationProofSource::Catalog(CatalogRoot(hex_digest(root)?)),
            (None, Some(anchor), Some(stream)) => ApplicationProofSource::Signed {
                anchor: JournalTrustAnchor::read(std::path::Path::new(&anchor)).map_err(|_| arguments_error())?,
                stream: rtdb_stream_journal::text::stream_from_text(&stream).ok_or_else(arguments_error)?,
            },
            _ => return Err(arguments_error()),
        };
        let control_anchor = JournalTrustAnchor::read(std::path::Path::new(&take(&mut fields, "--control-anchor")?))
            .map_err(|_| arguments_error())?;
        let control_stream = rtdb_stream_journal::text::stream_from_text(&take(&mut fields, "--control-stream")?)
            .ok_or_else(arguments_error)?;
        let predecessor = binding(&mut fields)?;
        let cut = match (
            fields.remove("--successor-incarnation"),
            fields.remove("--successor-revision"),
            fields.remove("--selected-end"),
        ) {
            (Some(incarnation), Some(revision), Some(end)) => Some(SettlementCut {
                predecessor,
                successor: Binding {
                    incarnation: id(incarnation)?,
                    revision: revision.parse().map_err(|_| arguments_error())?,
                },
                end: Lsn(end.parse().map_err(|_| arguments_error())?),
            }),
            (None, None, None) => None,
            _ => return Err(arguments_error()),
        };
        let evidence = take(&mut fields, "--evidence")?.into();
        if !fields.is_empty() {
            return Err(arguments_error());
        }
        Ok(Self {
            database, authority, application, control_anchor, control_stream, predecessor, cut, evidence,
        })
    }

    pub(super) fn run(self) -> Result<Value> {
        let mut bytes = Vec::new();
        if self.evidence.as_os_str() == "-" {
            std::io::stdin().lock().take(MAX_EVIDENCE_BYTES + 1).read_to_end(&mut bytes).map_err(|_| invalid_evidence())?;
        } else {
            let file = File::open(&self.evidence).map_err(|_| invalid_evidence())?;
            let metadata = file.metadata().map_err(|_| invalid_evidence())?;
            if !metadata.is_file() || metadata.len() > MAX_EVIDENCE_BYTES {
                return Err(invalid_evidence());
            }
            file.take(MAX_EVIDENCE_BYTES + 1).read_to_end(&mut bytes).map_err(|_| invalid_evidence())?;
        }
        if bytes.len() as u64 > MAX_EVIDENCE_BYTES {
            return Err(invalid_evidence());
        }
        let control = ControlStream { stream: self.control_stream, anchor: &self.control_anchor };
        let (settlement, publication) = match &self.application {
            ApplicationProofSource::Catalog(root) => {
                let Evidence { authorization, publication, inclusion }: Evidence<Authorization, Inclusion> =
                    serde_json::from_slice(&bytes).map_err(|_| invalid_evidence())?;
                let settlement = verify_settlement_at(
                    self.authority, &self.database, control, *root, authorization,
                    publication.as_ref(), inclusion.as_ref(), self.cut,
                )?;
                (settlement, publication)
            }
            ApplicationProofSource::Signed { anchor, stream } => {
                let Evidence { authorization, publication, inclusion }: Evidence<SignedAuthorization, HistoryInclusion> =
                    serde_json::from_slice(&bytes).map_err(|_| invalid_evidence())?;
                let settlement = verify_signed_settlement(
                    self.authority, &self.database, control, ApplicationStream { stream: *stream, anchor },
                    self.predecessor, authorization, publication.as_ref(), inclusion.as_ref(), self.cut,
                )?;
                (settlement, publication)
            }
        };
        let mut reply = json!({ "format": 1, "settlement": settlement });
        if let Some(proof) = publication {
            reply["publication_sha256"] = Value::String(digest_hex(&Sha256::digest(proof.control_record).into()));
        }
        Ok(reply)
    }
}

fn invalid_evidence() -> Anomaly {
    Anomaly::incorrect("rtdb/lineage-evidence", "Expected bounded settlement evidence JSON")
}

#[cfg(test)]
mod tests {
    use legacy_journal::{Epoch, StreamId};
    use rtdb_stream_journal::authenticated::Timing;

    use super::*;

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn offline_settlement_preserves_pending_and_full_width_stream_ids() {
        let predecessor = Uuid::from_u128(1 << 100);
        let authorization = Authorization {
            catalog: Uuid::from_u128(1),
            stream: StreamId(predecessor.as_u128()),
            writer_epoch: Epoch(1),
            at: Lsn(1),
            payload_sha256: [5; 32],
            timing: Timing { exclusive_cutoff_micros: 100, receiver_certificate_sha256: [6; 32] },
        };
        let control = crate::multi::activation::testing::Control::start().await;
        let evidence = tempfile::NamedTempFile::new().unwrap();
        let verify = Verification {
            database: "lineagetest".into(),
            authority: Uuid::from_u128(2),
            application: ApplicationProofSource::Catalog(CatalogRoot([3; 32])),
            control_anchor: control.anchor(),
            control_stream: StreamId(4),
            predecessor: Binding { incarnation: predecessor, revision: 1 },
            cut: Some(SettlementCut {
                predecessor: Binding { incarnation: predecessor, revision: 1 },
                successor: Binding { incarnation: Uuid::from_u128(3), revision: 2 },
                end: Lsn(1),
            }),
            evidence: evidence.path().to_owned(),
        };
        let authorization = serde_json::to_string(&authorization).unwrap();
        std::fs::write(evidence.path(), format!(r#"{{"authorization":{authorization}}}"#)).unwrap();
        assert_eq!(verify.clone().run().unwrap(), json!({"format": 1, "settlement": "pending"}));

        std::fs::write(evidence.path(), format!(r#"{{"authorization":{authorization},"control_stream":[]}}"#)).unwrap();
        assert_eq!(verify.run().unwrap_err().code, "rtdb/lineage-evidence");
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn signed_floor_returns_the_exact_control_and_application_proof() {
        use bytes::Bytes;
        use rtdb_lineage::AuthorizedTiming;
        use rtdb_stream_journal::{Journal, StreamJournal};
        use stream_logkeeper::stream::testing::{Cluster, Options};
        use crate::multi::activation::testing;

        const PRINCIPAL: &str = "urn:logkeeper:client:application";
        let database = "lineagetest";
        let identity = Uuid::new_v4();
        let control = testing::Control::start().await;
        let authority = testing::fast(control.authority(identity).await);
        let predecessor = authority.bootstrap(database, Uuid::new_v4()).await.unwrap();
        let application = Cluster::in_memory(Options::new([PRINCIPAL])).await.unwrap();
        let journal = StreamJournal::for_cluster(&application, PRINCIPAL).unwrap();
        let stream = journal.create(application.genesis(0)).await.unwrap();
        journal.seal(stream, Epoch(1)).await.unwrap();
        let at = Lsn(1);
        journal.append(stream, Epoch(1), at, vec![Bytes::from_static(b"one")]).await.unwrap();
        let publication = authority.publish_signed_lineage_floor(database, predecessor, &journal, stream, at).await.unwrap();
        let control_stream = authority.control_stream(database).await.unwrap();
        let digest = digest_hex(&Sha256::digest(&publication.control_record).into());
        let inclusion = journal.inclusion(stream, at, at).await.unwrap();
        let authorization = SignedAuthorization {
            journal: journal.anchor().journal().0,
            stream,
            writer_epoch: Epoch(1),
            at,
            payload_sha256: [5; 32],
            timing: AuthorizedTiming { exclusive_cutoff_micros: 100, receiver_certificate_sha256: [6; 32] },
        };
        let evidence = tempfile::NamedTempFile::new().unwrap();
        std::fs::write(evidence.path(), json!({ "authorization": authorization, "publication": publication, "inclusion": inclusion }).to_string()).unwrap();
        let verification = Verification {
            database: database.to_owned(),
            authority: identity,
            application: ApplicationProofSource::Signed { anchor: journal.anchor().clone(), stream },
            control_anchor: control.anchor(),
            control_stream,
            predecessor,
            cut: None,
            evidence: evidence.path().to_owned(),
        };
        assert_eq!(verification.clone().run().unwrap(), json!({ "format": 1, "settlement": "release", "publication_sha256": digest }));
        assert!(Verification { predecessor: Binding { revision: 2, ..predecessor }, ..verification }.run().is_err());
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn closed_settlement_returns_the_verified_publication_digest() {
        use crate::multi::activation::testing;

        let database = "lineagetest";
        let identity = Uuid::from_u128(1);
        let control = testing::Control::start().await;
        let authority = testing::fast(control.authority(identity).await);
        let predecessor = authority.bootstrap(database, Uuid::from_u128(2)).await.unwrap();
        let successor = testing::recover(&authority, database, predecessor, 5).await;
        let (control_stream, publication) = authority.lineage_publication_proof(database, predecessor).await.unwrap();
        let digest = digest_hex(&Sha256::digest(&publication.control_record).into());
        let (source, _) = testing::authenticated(predecessor.incarnation, 5);
        let authorization = Authorization {
            catalog: source.head.catalog,
            stream: source.head.stream,
            writer_epoch: Epoch(1),
            at: Lsn(6),
            payload_sha256: [5; 32],
            timing: Timing { exclusive_cutoff_micros: 100, receiver_certificate_sha256: [6; 32] },
        };
        let evidence = tempfile::NamedTempFile::new().unwrap();
        std::fs::write(evidence.path(), json!({ "authorization": authorization, "publication": publication }).to_string()).unwrap();
        let verification = Verification {
            database: database.to_owned(),
            authority: identity,
            application: ApplicationProofSource::Catalog(source.catalog_root),
            control_anchor: control.anchor(),
            control_stream,
            predecessor,
            cut: Some(SettlementCut { predecessor, successor, end: Lsn(5) }),
            evidence: evidence.path().to_owned(),
        };
        assert_eq!(verification.run().unwrap(), json!({ "format": 1, "settlement": "release", "publication_sha256": digest }));
    }

}

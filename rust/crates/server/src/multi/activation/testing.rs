//! A writer-driven journal for tests: an in-memory cluster whose journal
//! holds the control streams, as `logkeeper dev` does for a development
//! deployment.

use std::{
    sync::{
        Arc,
        atomic::{AtomicU64, Ordering},
    },
    time::Duration,
};

use rtdb_stream_journal::{Genesis, JournalTrustAnchor, StreamJournal};
use rtdb_stream_journal::testing::{self, Cluster, Options};
use uuid::Uuid;

use super::{Access, ActivationAuthority};

/// The principal of a test's activation operator.
pub(in crate::multi) const OPERATOR: &str = "urn:logkeeper:client:activation-operator";
/// A second operator racing the first.
pub(in crate::multi) const PEER: &str = "urn:logkeeper:client:activation-peer";
const ROOT: u128 = 0xac71;

pub(in crate::multi) struct Control {
    cluster: Cluster,
}

impl Control {
    pub(in crate::multi) async fn start() -> Self {
        Self {
            cluster: Cluster::in_memory(Options::new([OPERATOR, PEER]))
                .await
                .unwrap(),
        }
    }

    pub(in crate::multi) fn anchor(&self) -> JournalTrustAnchor {
        self.journal(OPERATOR).anchor().clone()
    }

    pub(in crate::multi) fn journal(&self, principal: &str) -> Arc<StreamJournal> {
        Arc::new(StreamJournal::for_cluster(&self.cluster, principal).unwrap())
    }

    pub(in crate::multi) fn root(&self) -> Genesis {
        testing::genesis(&self.cluster, ROOT)
    }

    /// An operator of the control streams, as `principal`.
    pub(in crate::multi) async fn authority_as(
        &self,
        principal: &str,
        identity: Uuid,
    ) -> Arc<ActivationAuthority> {
        let root = self.root();
        ActivationAuthority::with_journal(self.journal(principal), root.stream_id(), root, identity)
            .await
            .unwrap()
    }

    pub(in crate::multi) async fn authority(&self, identity: Uuid) -> Arc<ActivationAuthority> {
        self.authority_as(OPERATOR, identity).await
    }

    /// A reader of the same control streams.
    pub(in crate::multi) async fn reader(&self, identity: Uuid) -> Arc<ActivationAuthority> {
        let root = self.root();
        ActivationAuthority::with_access(
            self.journal(PEER),
            root.stream_id(),
            root,
            identity,
            Access::Reader,
        )
        .await
        .unwrap()
    }
}

#[cfg(all(unix, feature = "backup-object-holds"))]
pub(in crate::multi) fn verify_hosted_installation(
    proof: &super::operator::attestation::Attestation,
    manifest: [u8; 32],
    attestor: [u8; 32],
) -> super::Result<super::VerifiedSuccessor> {
    let (intent, _) = proof.held_key()?;
    let cell = intent.cell.ok_or_else(super::configuration)?;
    proof.verify(intent, manifest, &std::collections::BTreeMap::from([(cell, attestor)]))
}

/// An authenticated cut of `incarnation` through `lsn` and the anchor that
/// commits it, shaped as a verified installation reports them. The authority
/// checks their shape and their agreement, not a catalog's signatures.
pub(in crate::multi) fn authenticated(
    incarnation: Uuid,
    lsn: u64,
) -> (rtdb_db::AuthenticatedCut, rtdb_db::InstallationAnchor) {
    use rtdb_stream_journal::authenticated::{CatalogRoot, Head};

    let (catalog, catalog_root) = (Uuid::from_u128(0xca7a109), CatalogRoot([9; 32]));
    let head = Head {
        catalog,
        stream: rtdb_stream_journal::StreamId(incarnation.as_u128()),
        size: lsn,
        root: [7; 32],
        timestamp_micros: 1,
        authority_sha256: [8; 32],
    };
    (
        rtdb_db::AuthenticatedCut { head, catalog_root },
        rtdb_db::InstallationAnchor {
            catalog,
            catalog_root,
            position: rtdb_stream_journal::Lsn(lsn),
        },
    )
}

/// The installation of `candidate` that replaces `predecessor` at `lsn`.
pub(in crate::multi) fn installed(
    authority: &ActivationAuthority,
    name: &str,
    predecessor: super::Binding,
    candidate: Uuid,
    lsn: u64,
) -> super::VerifiedSuccessor {
    let (source_head, installation_anchor) = authenticated(predecessor.incarnation, lsn);
    super::VerifiedSuccessor {
        predecessor: predecessor.incarnation,
        successor: candidate,
        manifest_digest: [3; 32],
        destination_cell: None,
        key_hold: None,
        hold: None,
        objects_sha256: None,
        source_head: Some(source_head),
        installation_anchor: Some(installation_anchor),
        signed_authentication: None,
        source_cut: super::recovery::SourceCut {
            lsn,
            position: lsn,
            system_time: 1,
        },
        activation_scope: Some(rtdb_db::ActivationScope::new(authority.identity(), name).unwrap()),
    }
}

/// Publishes the recovery that replaces `predecessor`, through every step the
/// operator takes, and returns the successor's binding.
pub(in crate::multi) async fn recover(
    authority: &ActivationAuthority,
    name: &str,
    predecessor: super::Binding,
    lsn: u64,
) -> super::Binding {
    use super::recovery::{Intent, LossPolicy, Operation, Status};

    let operation = Operation {
        predecessor,
        operation_id: Uuid::new_v4(),
    };
    let intent = Intent {
        operation,
        destination_cell: None,
        loss_policy: LossPolicy::AcceptUnknownTail,
    };
    let Status::Pending { candidate, .. } =
        authority.begin_recovery(name, intent, None).await.unwrap()
    else {
        panic!("expected a pending recovery")
    };
    authority
        .record_recovery_installation(
            name,
            operation,
            installed(authority, name, predecessor, candidate, lsn),
        )
        .await
        .unwrap();
    authority.freeze_recovery(name, operation).await.unwrap();
    let Status::Published { binding, .. } =
        authority.publish_recovery(name, operation).await.unwrap()
    else {
        panic!("expected a published recovery")
    };
    binding
}

/// An authority whose clock leaps six seconds per sample, so a wait for a
/// holder window ends at once. It cannot serve: its grants expire as issued.
pub(in crate::multi) fn fast(mut authority: Arc<ActivationAuthority>) -> Arc<ActivationAuthority> {
    let ticks = AtomicU64::new(0);
    Arc::get_mut(&mut authority)
        .expect("a fresh authority")
        .clock = Arc::new(move || Some(Duration::from_secs(ticks.fetch_add(6, Ordering::SeqCst))));
    authority
}

/// An authority that names its journal connection as `sha256`, as a key custody must.
pub(in crate::multi) fn connected(mut authority: Arc<ActivationAuthority>, sha256: [u8; 32]) -> Arc<ActivationAuthority> {
    Arc::get_mut(&mut authority).expect("a fresh authority").connection_sha256 = Some(sha256);
    authority
}

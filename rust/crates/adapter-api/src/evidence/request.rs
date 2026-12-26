//! The digest of a write request that its recorded decision signs.
//!
//! The server computes it from the request it decoded and the caller from the request it sent, both with the functions
//! here. A decision recorded for another request under the same retry key therefore cannot verify as the answer.
//!
//! The digest covers every field that says what to write and under which conditions. It leaves out the fields that a retry
//! of the same write can change: the name that routes it, the writer or generation the attempt runs under, its queue turn,
//! its lease, and which seal or work report the reply carries. Each literal below names every field, so a new field cannot
//! be added to the wire without a choice here.

use prost::Message;
use rtdb_history::{certificate::Invalid, commit_proof::CommitRequirement};
use rtdb_value::{error::Result, hash::Digest, retry_identity::RetryIdentity};

use crate::data::v1 as proto;

#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod request_step;
use request_step::WriteKind;

const SUBMIT: &[u8] = b"rtdb/request/submit/v1\0";
const PUBLISH: &[u8] = b"rtdb/request/publish/v1\0";
const _: () = assert!(rtdb_value::framing::apart(SUBMIT, PUBLISH));

/// What the caller must keep to verify one recorded reply. The attempt chooses its proof requirement
/// independently of the signed digest, so dropping a request flag cannot downgrade the caller's check.
#[derive(Clone, Debug)]
pub struct DecisionRequest {
    digest: Digest,
    key: RetryIdentity,
    pub(super) requirement: CommitRequirement,
}

impl DecisionRequest {
    pub fn submit(request: &proto::SubmitRequest) -> Result<Self> {
        let key = signed_key(request.retry_identity.as_ref())?;
        Ok(Self::detached(submit_digest(request), key, request.require_keeper_quorum))
    }

    pub fn publish(request: &proto::PublishRequest) -> Result<Self> {
        let identity = request.target.as_ref().map(|target| target.publication_identity.as_ref());
        let key = signed_key(request_step::target_identity(identity))?;
        Ok(Self::detached(publish_digest(request), key, request.require_keeper_quorum))
    }

    /// Reconstruct the expectation from the caller's retained inputs, never from the reply.
    pub fn detached(digest: Digest, key: RetryIdentity, require_keeper_quorum: bool) -> Self {
        Self { digest, key, requirement: CommitRequirement::for_reply(require_keeper_quorum) }
    }

    pub fn digest(&self) -> Digest { self.digest }
    pub fn key(&self) -> &RetryIdentity { &self.key }
}

fn signed_key(wire: Option<&proto::RetryKey>) -> Result<RetryIdentity> {
    request_step::whole_key(crate::typed::retry_key_from_wire(wire)).ok_or_else(|| Invalid::Malformed.anomaly())
}

/// The digest of a Submit request, without its attempt fields.
pub fn submit_digest(request: &proto::SubmitRequest) -> Digest {
    of(WriteKind::Submit, &proto::SubmitRequest {
        database_id: request.database_id.clone(),
        guards: request.guards.clone(),
        mutations: request.mutations.clone(),
        alternative: request.alternative.clone(),
        within: request.within,
        rows: request.rows.clone(),
        fence_claims: request.fence_claims.clone(),
        incarnation: request.incarnation.clone(),
        expect_global: request.expect_global.clone(),
        conditions: request.conditions,
        custody_edep: request.custody_edep,
        client_admission_tag: request.client_admission_tag.clone(),
        fence_lineage: request.fence_lineage.clone(),
        blinding: request.blinding.clone(),
        retry_identity: request.retry_identity.clone(),
        database: Default::default(),
        bound: Default::default(),
        basis_generation: Default::default(),
        report_work: request_step::unsigned_flag(),
        dedicated_turn: Default::default(),
        reserve_dedicated_turn_before_micros: Default::default(),
        generation_lease: request_step::unsigned_lease().into(),
        require_keeper_quorum: request_step::unsigned_flag(),
        expect_epochs: Default::default(),
    })
}

/// The digest of a Publish request, without its attempt fields. The manifest binds every staged part.
pub fn publish_digest(request: &proto::PublishRequest) -> Digest {
    of(WriteKind::Publish, &proto::PublishRequest {
        target: request.target.as_ref().map(|target| proto::PublicationTarget {
            database_id: target.database_id.clone(),
            incarnation: target.incarnation.clone(),
            publication_identity: target.publication_identity.clone(),
            database: Default::default(),
            bound: Default::default(),
        }),
        manifest: request.manifest.clone(),
        within: request.within,
        terminal: request.terminal.clone(),
        expect_global: request.expect_global.clone(),
        conditions: request.conditions,
        custody_edep: request.custody_edep,
        client_admission_tag: request.client_admission_tag.clone(),
        dedicated_turn: Default::default(),
        reserve_dedicated_turn_before_micros: Default::default(),
        generation_lease: request_step::unsigned_lease().into(),
        require_keeper_quorum: request_step::unsigned_flag(),
    })
}

fn of(kind: WriteKind, request: &impl Message) -> Digest {
    let domain = request_step::domain(kind, SUBMIT, PUBLISH);
    rtdb_value::domain_hash::of(domain, &request.encode_to_vec())
}

#[cfg(test)]
mod tests {
    use bytes::Bytes;

    use super::*;

    #[test]
    fn a_submit_digest_changes_with_the_write_and_not_with_the_attempt() {
        let request = proto::SubmitRequest {
            database_id: Bytes::from_static(&[1; 16]), mutations: vec![proto::Mutation::default()],
            custody_edep: Some(3), within: Some(proto::HistoryWindow::open()), bound: Some(proto::submit_request::Bound::of(None)), incarnation: Some(proto::submit_request::Incarnation::of(None)), ..Default::default()
        };
        let digest = submit_digest(&request);
        let attempts: [fn(&mut proto::SubmitRequest); 9] = [
            |request| request.database = "renamed".into(),
            |request| request.bound = Some(proto::submit_request::Bound::of(Some(9))),
            |request| request.basis_generation = Some(Default::default()),
            |request| request.report_work = true,
            |request| request.dedicated_turn = Some(Default::default()),
            |request| request.reserve_dedicated_turn_before_micros = Some(4),
            |request| request.require_keeper_quorum = true,
            |request| request.generation_lease = Bytes::from_static(b"lease"),
            |request| request.expect_epochs = Some(Default::default()),
        ];
        for attempt in attempts {
            let mut retried = request.clone();
            attempt(&mut retried);
            assert_eq!(submit_digest(&retried), digest);
        }
        let writes: [fn(&mut proto::SubmitRequest); 14] = [
            |request| request.database_id = Bytes::from_static(&[2; 16]),
            |request| request.guards.push(Default::default()),
            |request| request.mutations.push(Default::default()),
            |request| request.alternative = Some(Default::default()),
            |request| request.within = Some(Default::default()),
            |request| request.rows.push(Default::default()),
            |request| request.fence_claims.push(Default::default()),
            |request| request.incarnation = Some(proto::submit_request::Incarnation::of(Some(Bytes::from_static(&[5; 16])))),
            |request| request.expect_global.push(Default::default()),
            |request| request.custody_edep = None,
            |request| request.client_admission_tag = Some(Default::default()),
            |request| request.fence_lineage = Some("lane".into()),
            |request| request.blinding = Some(Bytes::from_static(&[6; 32])),
            |request| request.retry_identity = Some(Default::default()),
        ];
        let mut seen = std::collections::BTreeSet::from([digest]);
        for write in writes {
            let mut other = request.clone();
            write(&mut other);
            assert!(seen.insert(submit_digest(&other)));
        }
    }

    #[test]
    fn a_publish_digest_changes_with_the_write_and_not_with_the_attempt() {
        let request = proto::PublishRequest {
            target: Some(proto::PublicationTarget {
                database: "app".into(), bound: Some(proto::publication_target::Bound::WriterEpoch(2)), database_id: Bytes::from_static(&[1; 16]), incarnation: Some(proto::publication_target::Incarnation::of(None)), ..Default::default()
            }),
            manifest: Bytes::from_static(&[2; 32]), within: Some(proto::HistoryWindow::open()), ..Default::default()
        };
        let digest = publish_digest(&request);
        let attempts: [fn(&mut proto::PublishRequest); 6] = [
            |request| request.target.as_mut().unwrap().database = "renamed".into(),
            |request| request.target.as_mut().unwrap().bound = Some(proto::publication_target::Bound::WriterEpoch(3)),
            |request| request.dedicated_turn = Some(Default::default()),
            |request| request.reserve_dedicated_turn_before_micros = Some(4),
            |request| request.require_keeper_quorum = true,
            |request| request.generation_lease = Bytes::from_static(b"lease"),
        ];
        for attempt in attempts {
            let mut retried = request.clone();
            attempt(&mut retried);
            assert_eq!(publish_digest(&retried), digest);
        }
        let writes: [fn(&mut proto::PublishRequest); 9] = [
            |request| request.target.as_mut().unwrap().database_id = Bytes::from_static(&[2; 16]),
            |request| request.target.as_mut().unwrap().incarnation = Some(proto::publication_target::Incarnation::of(Some(Bytes::from_static(&[5; 16])))),
            |request| request.target.as_mut().unwrap().publication_identity = Some(Default::default()),
            |request| request.manifest = Bytes::from_static(&[3; 32]),
            |request| request.within = Some(Default::default()),
            |request| request.terminal = Some(Default::default()),
            |request| request.expect_global.push(Default::default()),
            |request| request.custody_edep = Some(1),
            |request| request.client_admission_tag = Some(Default::default()),
        ];
        let mut seen = std::collections::BTreeSet::from([digest]);
        for write in writes {
            let mut other = request.clone();
            write(&mut other);
            assert!(seen.insert(publish_digest(&other)));
        }
        assert_ne!(submit_digest(&Default::default()), publish_digest(&Default::default()));
    }
}

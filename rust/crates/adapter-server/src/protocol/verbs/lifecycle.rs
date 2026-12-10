//! The checks of the lifecycle verbs: create, drop, fork, attach, restore, the terminal seal, bound sources and
//! suspension, and the receipts they answer with.

use rtdb_adapter_api::status::invalid_request_status;
use std::collections::BTreeSet;

use logkeeper_contract::Lsn;
use prost::Message;
use rtdb_log::writer_seal::VerifiedSeal;
use tonic::Status;

use crate::protocol::{
    APPEND_ENVELOPE, RefusalEffect, proto, seal_evidence,
    status::{internal_status, limit_exceeded_status},
};
use super::fields::*;

pub(crate) fn create(request: &proto::CreateRequest) -> Result<(), Status> {
    reserved_uuid(&request.database_id)?;
    require_limit(
        request.feed_key.len() <= rtdb_log::feed_key::MAX_FEED_KEY,
        proto::refusal::LimitKind::FeedKeyBytes,
        rtdb_log::feed_key::MAX_FEED_KEY as u64,
        "adapter feed key is too long",
    )?;
    crate::cell::lifecycle::census_register(request.census_register.as_ref())
        .map_err(|error| invalid_request_status(error.to_string()))?;
    require(proto::DatabaseClass::try_from(request.class).is_ok(), "adapter create names a known database class")?;
    require(!request.name.is_empty(), "adapter create requires a name")?;
    rtdb_cell::pool_envelope::PoolClass::parse(&request.pool_class)
        .map_err(|error| invalid_request_status(error.to_string()))?;
    require(
        request.source.as_ref().is_none_or(|source| !source.kind.is_empty() && !source.credential.is_empty()),
        "adapter create's source names a kind and its credential",
    )?;
    retry_key(&request.retry_key)
}

pub(crate) fn created(created: &proto::Created, request: &proto::CreateRequest) -> Result<(), Status> {
    if created.database_id != request.database_id {
        return Err(internal("adapter create answered another database"));
    }
    let scope_ref = serving_scope_reply(created.scope.as_ref(), &request.database_id)?;
    let scope = created.scope.as_ref().expect("validated scope");
    let Some(proto::BirthEvidence { birth: Some(proto::birth_evidence::Birth::Created(evidence)) }) = &created.birth else {
        return Err(internal("adapter create omitted the sealed birth evidence"));
    };
    let ((database, writer_epoch), genesis) = seal_evidence::verify_created_birth(evidence)
        .map_err(|_| internal("adapter create has invalid birth evidence"))?;
    let expected_feed_key = rtdb_log::feed_key::at_birth(&request.feed_key, database.into());
    if database.0.as_slice() != request.database_id.as_ref()
        || writer_epoch.0 == 0
        || writer_epoch.0 > scope_ref.writer_epoch
        || genesis.db.cell.as_str() != scope.cell.as_str()
        || genesis.db.pool.as_str() != scope.pool.as_str()
        || genesis.feed_key.as_bytes() != expected_feed_key.as_slice()
    {
        return Err(internal("adapter create birth evidence names another decision"));
    }
    Ok(())
}

pub(crate) fn drop_database(request: &proto::DropRequest) -> Result<(), Status> {
    scope(request.scope.as_ref())?;
    require_limit(
        request.caller_label.len() <= rtdb_cell::records::MAX_DROP_CALLER_LABEL_BYTES,
        proto::refusal::LimitKind::CallerLabelBytes,
        rtdb_cell::records::MAX_DROP_CALLER_LABEL_BYTES as u64,
        "drop caller label exceeds 256 bytes",
    )?;
    retry_key(&request.retry_key)
}

#[cfg(test)]
#[test]
fn legacy_drop_without_a_scope_is_refused() {
    use prost::Message as _;

    let mut legacy = vec![0x0a, 16];
    legacy.extend_from_slice(&[1; 16]);
    legacy.extend_from_slice(&[0x12, 16]);
    legacy.extend_from_slice(&[2; 16]);
    let request = proto::DropRequest::decode(legacy.as_slice()).unwrap();
    assert_eq!(drop_database(&request).unwrap_err().code(), tonic::Code::InvalidArgument);
}

pub(crate) fn seal_terminal(request: &proto::SealTerminalRequest) -> Result<(), Status> {
    use proto::seal_terminal_request::Cause;
    database(&request.database_id)?;
    retry_key(&request.retry_key)?;
    require(request.capture_digest.len() == 32, "adapter seal_terminal requires a 32-byte capture digest")?;
    require(request.retain_for.is_some(), "adapter seal_terminal requires a retention duration in seconds")?;
    let cut = request.expected_head.as_ref().filter(|cut| cut.database_id == request.database_id)
        .ok_or_else(|| invalid_request_status("adapter seal_terminal requires the expected head of the same database"))?;
    match &request.cause {
        Some(Cause::SuccessorDatabaseId(successor)) => {
            database(successor)?;
            require(&request.database_id != successor, "adapter seal_terminal names the database as its own successor")
        }
        Some(Cause::Split(split)) => {
            require(cut.position > 0 && cut.time_micros.is_some(), "adapter split requires a positive cut and its recorded time")?;
            if let Some(source) = &split.source {
                reserved_uuid(&source.database_id)?;
                require(source.position > 0 && source.time_micros.is_some(), "adapter split source requires a positive cut and its recorded time")?;
            }
            let min_children = if split.source.is_some() { 1 } else { 2 };
            require(split.children.len() >= min_children, "adapter split has an invalid number of children")?;
            require_limit(
                split.children.len() <= logkeeper_contract::MAX_SPLIT_SUCCESSORS,
                proto::refusal::LimitKind::SplitChildren,
                logkeeper_contract::MAX_SPLIT_SUCCESSORS as u64,
                "adapter split has an invalid number of children",
            )?;
            let mut ids = std::collections::BTreeSet::new();
            for child in &split.children {
                reserved_uuid(&child.database_id)?;
                require(child.database_id != request.database_id && ids.insert(&child.database_id),
                    "adapter split requires distinct child databases")?;
                require(child.filter_digest.len() == 32, "adapter split child requires a 32-byte filter digest")?;
            }
            Ok(())
        }
        None => Err(invalid_request_status("adapter seal_terminal requires a cause")),
    }
}

/// A seal answers the decision asked for, with Exact or FenceBacked evidence at a positive cut.
pub(crate) fn terminal_sealed(sealed: &proto::TerminalSealed, asked: &proto::SealTerminalRequest) -> Result<(), Status> {
    if sealed.database_id != asked.database_id || sealed.cause != asked.cause.as_ref().map(proto::terminal_sealed::Cause::from)
        || sealed.capture_digest != asked.capture_digest || sealed.r#final != asked.expected_head
        || sealed.retain_for.is_none() || sealed.retain_for != asked.retain_for
    {
        return Err(internal("adapter seal_terminal answered another decision"));
    }
    use proto::terminal_sealed::Evidence;
    let at = sealed.r#final.as_ref().ok_or_else(|| internal("adapter terminal decision has no cut"))?.position;
    let fence_context = sealed.writer_epoch.is_some() || !sealed.fenced_chain.is_empty();
    match &sealed.evidence {
        Some(Evidence::Exact(evidence)) if !fence_context => {
            if matches!(asked.cause, Some(proto::seal_terminal_request::Cause::Split(_))) {
                let (genesis, _) = crate::protocol::seal_evidence::decode(evidence, None)
                    .map_err(|_| internal("adapter split receipt has invalid Exact evidence"))?;
                if sealed.database_id.as_ref() != genesis.db.db.0.to_be_bytes() {
                    return Err(internal("adapter split receipt carries evidence of another database"));
                }
            }
            custody_seal(Some(evidence), at)
        }
        Some(Evidence::FenceBacked(_)) => crate::protocol::seal_evidence::terminal_fence(sealed).map(|_| ())
            .map_err(|_| internal("adapter terminal decision has mismatched fence evidence")),
        None if at == 0 && !fence_context => Ok(()),
        _ => Err(internal("adapter terminal decision has inconsistent cut evidence")),
    }
}

pub(crate) fn custody_seal(sealed: Option<&proto::SealEvidence>, at: u64) -> Result<(), Status> {
    let Some(sealed) = sealed else { return Ok(()) };
    seal_kind(Some(sealed), proto::SealKind::Exact)?;
    let invalid = || internal("adapter receipt seal is not an exact seal of its cut");
    let (genesis, seal) = crate::protocol::seal_evidence::decode(sealed, None).map_err(|_| invalid())?;
    let seal = seal.ok_or_else(invalid)?;
    let verified = VerifiedSeal::verify(&genesis, &seal).map_err(|_| invalid())?;
    if !verified.holds(Lsn(at)) {
        return Err(invalid());
    }
    Ok(())
}

pub(crate) fn reserved_uuid(bytes: &[u8]) -> Result<(), Status> {
    database(bytes)?;
    require(bytes.iter().any(|byte| *byte != 0), "adapter provisioning requires nonzero UUIDs")
}

pub(crate) fn fork(request: &proto::ForkRequest) -> Result<(), Status> {
    reserved_uuid(&request.child_database_id)?;
    require_limit(
        request.feed_key.len() <= rtdb_log::feed_key::MAX_FEED_KEY,
        proto::refusal::LimitKind::FeedKeyBytes,
        rtdb_log::feed_key::MAX_FEED_KEY as u64,
        "adapter feed key is too long",
    )?;
    retry_key(&request.retry_key)?;
    let cut = request.parent_cut.as_ref().ok_or_else(|| invalid_request_status("adapter fork requires a parent cut"))?;
    database(&cut.database_id)?;
    require(cut.database_id != request.child_database_id, "adapter fork requires a distinct child")?;
    require(request.parent_seal.is_some() && cut.time_micros.is_some(), "adapter fork requires an exact cut and its writer seal")?;
    if !request.filter.is_empty() {
        require(
            request.filter.len() <= rtdb_history::fork_filter::MAX_FORK_FILTER_ENTRIES,
            "adapter fork filter admits at most 64 entries",
        )?;
        crate::cell::lifecycle::fork_filter(&request.filter)
            .and_then(|filter| rtdb_history::fork_filter::admit_fork_filter(&filter))
            .map_err(|error| invalid_request_status(error.message.unwrap_or_default()))?;
    }
    custody_seal(request.parent_seal.as_ref(), cut.position)
        .map_err(|_| invalid_request_status("adapter fork requires an Exact seal with inline genesis"))
}

pub(crate) fn forked(forked: &proto::Forked, request: &proto::ForkRequest) -> Result<(), Status> {
    serving_scope_reply(forked.scope.as_ref(), &request.child_database_id)?;
    if forked.database_id != request.child_database_id || forked.at != request.parent_cut || forked.sealed.is_none()
    {
        return Err(internal("adapter fork answered another decision or omitted its seal"));
    }
    let cut = request.parent_cut.as_ref().ok_or_else(|| internal("adapter fork omitted the parent cut"))?;
    custody_seal(forked.sealed.as_ref(), cut.position)?;
    let evidence = forked.birth.as_ref().ok_or_else(|| internal("adapter fork omitted the sealed child birth"))?;
    let birth = seal_evidence::verify_fork_birth(evidence).map_err(|_| internal("adapter fork has invalid birth evidence"))?;
    let point = birth.branch().ok_or_else(|| internal("adapter fork birth evidence has no branch point"))?;
    if birth.child().0.as_slice() != request.child_database_id.as_ref()
        || point.cut.basis.database.0.as_slice() != cut.database_id.as_ref() || point.cut.basis.version.0 != cut.position
        || point.time_micros() != cut.time_micros || point.filter.is_some() != !request.filter.is_empty()
    {
        return Err(internal("adapter fork birth evidence names another decision"));
    }
    Ok(())
}

pub(crate) fn attach(request: &proto::AttachRequest) -> Result<(), Status> {
    reserved_uuid(&request.child_database_id)?;
    retry_key(&request.fork_retry_key)?;
    require(request.name.as_deref().is_none_or(|name| !name.is_empty()), "an explicit route name is not empty")
}

pub(crate) fn attached(attached: &proto::Created, request: &proto::AttachRequest) -> Result<(), Status> {
    if attached.database_id != request.child_database_id {
        return Err(internal("adapter attach answered another child"));
    }
    serving_scope_reply(attached.scope.as_ref(), &request.child_database_id)?;
    let scope = attached.scope.as_ref().expect("validated scope");
    let Some(proto::BirthEvidence { birth: Some(proto::birth_evidence::Birth::Forked(evidence)) }) = &attached.birth else {
        return Err(internal("adapter attach omitted the sealed child birth"));
    };
    let (birth, genesis) = seal_evidence::verify_fork_birth_with_genesis(evidence)
        .map_err(|_| internal("adapter attach has invalid birth evidence"))?;
    if birth.child().0.as_slice() != request.child_database_id.as_ref() || birth.branch().is_none()
        || genesis.db.cell.as_str() != scope.cell.as_str()
    {
        return Err(internal("adapter attach birth evidence names another decision"));
    }
    Ok(())
}

pub(crate) fn matching_scope(answer: Option<&proto::ServingScope>, asked: Option<&proto::ScopeRef>) -> Result<(), Status> {
    let asked = asked.ok_or_else(|| internal("adapter request omitted its scope reference"))?;
    let actual = serving_scope_reply(answer, &asked.database_id)?;
    if actual != asked { return Err(internal("adapter reply names another scope reference")); }
    Ok(())
}

pub(crate) fn restore(request: &proto::RestoreRequest) -> Result<(), Status> {
    let scope = scope(request.scope.as_ref())?;
    let cut = request.to.as_ref().ok_or_else(|| invalid_request_status("adapter restore requires an exact cut"))?;
    require(cut.database_id == scope.database_id, "adapter restore's cut must name the scoped database")?;
    retry_key(&request.retry_key)?;
    require(
        request.keep_undone.as_ref().is_none_or(|keep| !keep.keep_as.is_empty()),
        "adapter restore keeps the undone head under a name",
    )
}

pub(crate) fn suspend(request: &proto::SuspendRequest) -> Result<(), Status> {
    scope(request.scope.as_ref())?;
    retry_key(&request.retry_key)
}

pub(crate) fn read_suspension(request: &proto::ReadSuspensionRequest) -> Result<(), Status> {
    scope(request.scope.as_ref()).map(drop)
}

pub(crate) fn resume(request: &proto::ResumeRequest) -> Result<(), Status> {
    let scope = scope(request.scope.as_ref())?;
    retry_key(&request.retry_key)?;
    require(
        request.expected_head.as_ref().is_some_and(|cut| cut.database_id == scope.database_id),
        "adapter resume requires the expected head of the same database",
    )
}

/// A receipt answers the scope asked, under the retry key asked when one was, and fixes its fence cut in the scope's
/// database with an exact seal that verifies with nothing else: its genesis inlined, signed under that genesis's segment
/// key, of the batch holding the cut. Only a fence at position zero, which no batch holds, carries none.
pub(crate) fn suspension_receipt(
    receipt: &proto::SuspensionReceipt, asked: Option<&proto::ScopeRef>, retry_key: Option<&[u8]>,
) -> Result<(), Status> {
    matching_scope(receipt.scope.as_ref(), asked)?;
    if retry_key.is_some_and(|key| key != &receipt.retry_key[..]) {
        return Err(internal("adapter suspend answered another scope or retry key"));
    }
    let database: &[u8] = asked.map_or(&[], |scope| &scope.database_id[..]);
    outcome_cut(receipt.fence_cut.as_ref(), database)?;
    if receipt.fence_head_version == 0 || asked.is_some_and(|scope| receipt.fence_head_version < scope.writer_epoch) {
        return Err(internal("adapter suspension receipt has no matching fence head version"));
    }
    let fence = receipt.fence_cut.as_ref().map_or(0, |cut| cut.position);
    standalone_seal(receipt.sealed.as_ref(), fence)
}

/// A resumption answers the suspension of the scope asked, under the retry key asked, with a successor epoch above the
/// suspended one at a head at or after the fence cut, sealed exactly as the fence is.
pub(crate) fn resumption_receipt(receipt: &proto::ResumptionReceipt, asked: &proto::ResumeRequest) -> Result<(), Status> {
    let suspension = receipt.suspension.as_ref().ok_or_else(|| internal("adapter resume names no suspension"))?;
    suspension_receipt(suspension, asked.scope.as_ref(), None)?;
    let scope = scope(asked.scope.as_ref())?;
    let successor = serving_scope_reply(receipt.successor.as_ref(), &scope.database_id)?;
    let fence = suspension.fence_cut.as_ref().map_or(0, |cut| cut.position);
    let expected = asked.expected_head.as_ref().ok_or_else(|| internal("adapter resume names no expected head"))?;
    if receipt.retry_key != asked.retry_key || successor.writer_epoch <= scope.writer_epoch
        || receipt.resumed_cut.as_ref().is_none_or(|cut| cut.position < fence || cut != expected)
    {
        return Err(internal("adapter resume answered another scope, key or cut"));
    }
    outcome_cut(receipt.resumed_cut.as_ref(), &scope.database_id)?;
    standalone_seal(receipt.sealed.as_ref(), receipt.resumed_cut.as_ref().map_or(0, |cut| cut.position))
}

/// An exact seal of the batch holding `at` that verifies on its own: present above position zero, its genesis inlined,
/// its signature checked under that genesis.
pub(crate) fn standalone_seal(sealed: Option<&proto::SealEvidence>, at: u64) -> Result<(), Status> {
    if at != 0 && sealed.is_none() {
        return Err(internal("adapter receipt seal is not an exact seal of its cut"));
    }
    custody_seal(sealed, at)
}

pub(crate) fn bind_source(request: &proto::BindSourceRequest) -> Result<(), Status> {
    database(&request.database_id)?;
    retry_key(&request.retry_key)?;
    require(
        request.source.as_ref().is_some_and(|source| !source.kind.is_empty() && !source.credential.is_empty()),
        "adapter bind_source names a source kind and its credential",
    )?;
    require(
        request.cursor.as_ref().is_none_or(|cursor| cursor.upstream.is_some()),
        "adapter bind_source cursor names a position",
    )
}

pub(crate) fn unbind_source(request: &proto::UnbindSourceRequest) -> Result<(), Status> {
    database(&request.database_id)?;
    retry_key(&request.retry_key)
}

pub(crate) fn restore_done(done: &proto::RestoreDone, scope: &proto::ScopeRef, to: &proto::Cut, keeps: bool) -> Result<(), Status> {
    let database_id = scope.database_id.as_ref();
    let predecessor = serving_scope_reply(done.predecessor.as_ref(), database_id)?;
    let successor = serving_scope_reply(done.successor.as_ref(), database_id)?;
    let placement = done.predecessor.as_ref().zip(done.successor.as_ref())
        .is_some_and(|(predecessor, successor)| predecessor.pool == successor.pool && predecessor.cell == successor.cell);
    let marked = match (&done.restored, &done.cut_evidence, &done.marker_evidence) {
        (None, None, None) => predecessor == successor,
        (Some(marker), Some(evidence), Some(marker_evidence)) => {
            outcome_cut(evidence.surviving_cut.as_ref(), database_id)?;
            let cut = evidence.surviving_cut.as_ref().ok_or_else(|| internal("adapter restore omitted its surviving cut"))?;
            use proto::restore_cut_evidence::Proof;
            match evidence.proof.as_ref() {
                Some(Proof::Exact(exact)) => {
                    read_provenance(cut, Some(exact), true)?;
                    standalone_seal(exact.sealed.as_ref(), cut.position)?;
                    if let Some(sealed) = &exact.sealed {
                        let (genesis, _) = crate::protocol::seal_evidence::decode(sealed, None)
                            .map_err(|_| internal("adapter restore's Exact seal is invalid"))?;
                        if rtdb_log::log_address::database(&genesis.db).as_bytes() != database_id {
                            return Err(internal("adapter restore's Exact seal names another database"));
                        }
                    }
                }
                Some(Proof::ForkBirth(birth)) if fork_birth_proves(cut, birth) => {}
                Some(Proof::DeclaredLossBirth(_)) => {}
                _ => return Err(internal("adapter restore omitted valid evidence for its surviving cut")),
            }
            let invalid = || internal("adapter restore's marker evidence is invalid");
            let marker_cut = marker_evidence.cut.as_ref().ok_or_else(invalid)?;
            outcome_cut(Some(marker_cut), database_id)?;
            read_provenance(marker_cut, marker_evidence.exact.as_ref(), true)?;
            let marker_seal = marker_evidence.exact.as_ref().and_then(|exact| exact.sealed.as_ref()).ok_or_else(invalid)?;
            standalone_seal(Some(marker_seal), marker_cut.position)?;
            let (genesis, batch) = crate::protocol::seal_evidence::decode(marker_seal, None).map_err(|_| invalid())?;
            if genesis.base.0 != marker_cut.position || rtdb_log::log_address::database(&genesis.db).as_bytes() != database_id
                || !done.successor.as_ref().is_some_and(|scope| scope.pool == genesis.db.pool.as_str() && scope.cell == genesis.db.cell.as_str())
                || !batch.is_some_and(|batch| batch.last == genesis.base && batch.previous_last.0.checked_add(1) == Some(batch.last.0))
            {
                return Err(invalid());
            }
            predecessor.writer_epoch < successor.writer_epoch
                && cut.position == to.position && to.time_micros.is_none_or(|time| cut.time_micros == Some(time))
                && marker.cap == Some(cut.position) && marker.cap_time_micros == cut.time_micros
                && marker.at == Some(marker_cut.position) && marker_cut.time_micros == cut.time_micros
                && evidence.source_through.checked_add(1) == marker.at
                && evidence.source_through >= cut.position && evidence.source_root.len() == 32
        }
        _ => false,
    };
    let kept = match (keeps, &done.kept_database_id) {
        (true, Some(kept)) => kept.len() == 16 && kept.as_ref() != database_id,
        (false, None) => true,
        _ => false,
    };
    if predecessor == scope && placement && marked && kept {
        Ok(())
    } else {
        Err(internal("adapter restore returned invalid scopes or cut evidence"))
    }
}

#[cfg(test)]
mod restore_tests {
    use super::*;

    #[test]
    fn legacy_restore_by_time_without_a_scope_is_refused() {
        use prost::Message as _;

        let mut legacy = vec![0x0a, 16];
        legacy.extend_from_slice(&[1; 16]);
        legacy.extend_from_slice(&[0x12, 16]);
        legacy.extend_from_slice(&[2; 16]);
        legacy.extend_from_slice(&[0x18, 20]);
        let request = proto::RestoreRequest::decode(legacy.as_slice()).unwrap();
        assert_eq!(restore(&request).unwrap_err().code(), tonic::Code::InvalidArgument);
    }

    #[test]
    fn a_rewind_advances_the_epoch_and_proves_the_requested_cut() {
        let database_id: bytes::Bytes = vec![1; 16].into();
        let reference = proto::ScopeRef { database_id: database_id.clone(), writer_epoch: 7 };
        let to = proto::Cut { database_id, position: 0, time_micros: None };
        let scope = proto::ServingScope::placed(reference.clone(), "p", "c");
        let mut done = proto::RestoreDone { predecessor: Some(scope.clone()), successor: Some(scope), ..Default::default() };
        assert!(restore_done(&done, &reference, &to, false).is_ok());
        assert!(restore_done(&done, &reference, &to, true).is_err());
        done.successor.as_mut().unwrap().r#ref.as_mut().unwrap().writer_epoch += 1;
        assert!(restore_done(&done, &reference, &to, false).is_err());
        done.restored = Some(proto::ChangesRestored { cap: Some(0), at: Some(9), cap_time_micros: None });
        done.cut_evidence = Some(proto::RestoreCutEvidence {
            surviving_cut: Some(to.clone()), source_through: 8, source_root: vec![2; 32].into(), proof: None,
        });
        assert!(restore_done(&done, &reference, &to, false).is_err());
        done.cut_evidence.as_mut().unwrap().proof = Some(proto::restore_cut_evidence::Proof::Exact(proto::ReadCutEvidence {
            anchor: Some(proto::read_cut_evidence::Anchor::Genesis(proto::Empty {})), sealed: None, certificate: None,
        }));
        assert!(restore_done(&done, &reference, &to, false).is_err());
        use crate::protocol::seal_evidence::{seal_evidence, tests::{genesis, seal}};
        use logkeeper_contract::{CellId, DbId, Lsn, PoolId, Predecessor, Signer, chain_base, chain_link};
        let signer = Signer::generate();
        let mut segment = genesis(&signer, 9, Predecessor::Empty);
        segment.db.db = DbId(u128::from_be_bytes([1; 16]));
        segment.db.pool = PoolId::new("p").unwrap();
        segment.db.cell = CellId::new("c").unwrap();
        let previous = chain_base(segment.id());
        let signed = seal(&signer, &segment, 8, 9, previous, chain_link(&previous, &[3; 32]), 8);
        assert_eq!(signed.last, Lsn(9));
        done.marker_evidence = Some(proto::RestoreMarkerEvidence {
            cut: Some(proto::Cut { position: 9, ..to.clone() }),
            exact: Some(proto::ReadCutEvidence {
                anchor: Some(proto::read_cut_evidence::Anchor::Record(proto::read_cut_evidence::Record { frame_digest: vec![3; 32].into() })),
                sealed: Some(seal_evidence(&segment, Some(&signed), proto::SealKind::Exact)),
                certificate: None,
            }),
        });
        assert!(restore_done(&done, &reference, &to, false).is_ok());
        let other_cut = proto::Cut { position: 1, ..to.clone() };
        assert!(restore_done(&done, &reference, &other_cut, false).is_err());
        let other_epoch = proto::ScopeRef { writer_epoch: 6, ..reference.clone() };
        assert!(restore_done(&done, &other_epoch, &to, false).is_err());
        done.cut_evidence.as_mut().unwrap().source_through = 9;
        assert!(restore_done(&done, &reference, &to, false).is_err());
    }
}

#[cfg(test)]
mod seal_terminal_tests {
    use super::*;
    use proto::terminal_sealed::Evidence;

    fn request() -> proto::SealTerminalRequest {
        proto::SealTerminalRequest {
            database_id: vec![1; 16].into(),
            cause: Some(proto::seal_terminal_request::Cause::SuccessorDatabaseId(vec![2; 16].into())),
            expected_head: Some(proto::Cut { database_id: vec![1; 16].into(), position: 4, time_micros: Some(40) }),
            capture_digest: vec![7; 32].into(),
            retry_key: vec![9; 16].into(),
            mode: proto::LifecycleMode::Order as i32,
            retain_for: Some(0),
        }
    }

    #[test]
    fn a_seal_terminal_names_two_databases_a_digest_and_the_head_it_expects() {
        assert!(seal_terminal(&request()).is_ok());
        assert!(seal_terminal(&proto::SealTerminalRequest { capture_digest: vec![7; 31].into(), ..request() }).is_err());
        assert!(seal_terminal(&proto::SealTerminalRequest { expected_head: None, ..request() }).is_err());
        assert!(seal_terminal(&proto::SealTerminalRequest { cause: Some(proto::seal_terminal_request::Cause::SuccessorDatabaseId(vec![1; 16].into())), ..request() }).is_err());
        assert!(seal_terminal(&proto::SealTerminalRequest { retry_key: vec![9; 8].into(), ..request() }).is_err());
    }

    #[test]
    fn a_single_split_child_requires_a_positive_timed_source() {
        let ask = |source| proto::SealTerminalRequest {
            cause: Some(proto::seal_terminal_request::Cause::Split(proto::TerminalSplit {
                children: vec![proto::SplitChild { database_id: vec![2; 16].into(), filter_digest: vec![8; 32].into() }],
                source,
            })),
            ..request()
        };
        let source = proto::Cut { database_id: vec![3; 16].into(), position: 2, time_micros: Some(20) };
        assert!(seal_terminal(&ask(Some(source.clone()))).is_ok());
        assert!(seal_terminal(&ask(None)).is_err());
        for invalid in [
            proto::Cut { position: 0, ..source.clone() },
            proto::Cut { time_micros: None, ..source.clone() },
            proto::Cut { database_id: vec![0; 16].into(), ..source },
        ] {
            assert!(seal_terminal(&ask(Some(invalid))).is_err());
        }
    }

    #[test]
    fn a_terminal_wire_message_requires_explicit_retention() {
        let legacy = proto::SealTerminalRequest { retain_for: None, ..request() };
        let decoded = proto::SealTerminalRequest::decode(legacy.encode_to_vec().as_slice()).unwrap();
        assert_eq!(seal_terminal(&decoded).unwrap_err().code(), tonic::Code::InvalidArgument);
    }

    #[test]
    fn a_seal_answers_only_the_decision_asked_for() {
        let mut asked = request();
        asked.expected_head.as_mut().unwrap().position = 0;
        let sealed = proto::TerminalSealed {
            database_id: asked.database_id.clone(),
            cause: asked.cause.as_ref().map(proto::terminal_sealed::Cause::from),
            r#final: asked.expected_head.clone(),
            capture_digest: asked.capture_digest.clone(),
            retain_for: asked.retain_for,
            ..Default::default()
        };
        assert!(terminal_sealed(&sealed, &asked).is_ok());
        assert!(terminal_sealed(&proto::TerminalSealed { retain_for: None, ..sealed.clone() }, &asked).is_err());
        assert!(terminal_sealed(&proto::TerminalSealed { retain_for: Some(1), ..sealed.clone() }, &asked).is_err());
        assert!(terminal_sealed(&proto::TerminalSealed { cause: Some(proto::terminal_sealed::Cause::SuccessorDatabaseId(vec![3; 16].into())), ..sealed.clone() }, &asked).is_err());
        let moved = Some(proto::Cut { position: 5, ..asked.expected_head.clone().unwrap() });
        assert!(terminal_sealed(&proto::TerminalSealed { r#final: moved, ..sealed }, &asked).is_err());
    }

    #[test]
    fn a_terminal_seal_and_a_fork_carry_an_exact_seal_of_the_batch_holding_their_cut_that_verifies_alone() {
        use crate::protocol::seal_evidence::{self, tests::{genesis, seal}};
        use logkeeper_contract::{Predecessor, Signer, chain_base, chain_link};

        let writer = Signer::generate();
        let segment = genesis(&writer, 1, Predecessor::Empty);
        let two = chain_link(&chain_base(segment.id()), &[2; 32]);
        let five = chain_link(&two, &[5; 32]);
        let batch = seal(&writer, &segment, 2, 5, two, five, 5);
        let exact = seal_evidence::seal_evidence(&segment, Some(&batch), proto::SealKind::Exact);

        let asked = request();
        let sealed = proto::TerminalSealed {
            database_id: asked.database_id.clone(),
            cause: asked.cause.as_ref().map(proto::terminal_sealed::Cause::from),
            r#final: asked.expected_head.clone(),
            capture_digest: asked.capture_digest.clone(),
            evidence: Some(Evidence::Exact(exact.clone())),
            retain_for: asked.retain_for,
            ..Default::default()
        };
        assert!(terminal_sealed(&sealed, &asked).is_ok(), "the head at 4 lies inside the batch (2, 5]");
        let (held, alone) = seal_evidence::decode(&exact, None).unwrap();
        let verified = VerifiedSeal::verify(&held, &alone.unwrap()).unwrap();
        assert!(verified.holds(Lsn(4)) && !verified.holds(Lsn(2)), "the receipt alone proves which batch held the cut");
        let covering = seal_evidence::seal_evidence(&segment, Some(&batch), proto::SealKind::Covering);
        assert!(terminal_sealed(&proto::TerminalSealed { evidence: Some(Evidence::Exact(covering)), ..sealed.clone() }, &asked).is_err());
        let mut stripped = exact.clone();
        stripped.genesis = Default::default();
        assert!(terminal_sealed(&proto::TerminalSealed { evidence: Some(Evidence::Exact(stripped)), ..sealed.clone() }, &asked).is_err());
        let earlier = seal(&writer, &segment, 0, 2, chain_base(segment.id()), two, 2);
        let other_batch = seal_evidence::seal_evidence(&segment, Some(&earlier), proto::SealKind::Exact);
        assert!(terminal_sealed(&proto::TerminalSealed { evidence: Some(Evidence::Exact(other_batch.clone())), ..sealed }, &asked).is_err());

        let fork = |position| proto::ForkRequest {
            child_database_id: vec![3; 16].into(),
            parent_cut: Some(proto::Cut { database_id: asked.database_id.clone(), position, time_micros: None }),
            filter: vec![proto::ForkFilterEntry {
                table: Some(proto::Table { schema: "app".into(), name: "rows".into() }),
                selector: Some(proto::Selector { kind: Some(proto::selector::Kind::Family(vec![0xff].into())) }),
                ids: None,
            }],
            ..Default::default()
        };
        let reply = |fork: &proto::ForkRequest, sealed| proto::Forked {
            database_id: fork.child_database_id.clone(),
            at: fork.parent_cut.clone(),
            sealed: Some(sealed),
            scope: Some(proto::ServingScope::placed(proto::ScopeRef { database_id: fork.child_database_id.clone(), writer_epoch: 1 }, "p", "c")),
            birth: Some(seal_evidence::tests::birth_evidence(
                [3; 16], fork.parent_cut.as_ref().unwrap().database_id.as_ref().try_into().unwrap(),
                fork.parent_cut.as_ref().unwrap().position, None,
                Some(rtdb_history::fork_filter::ForkFilter::family(rtdb_value::id::TableRef::new("app", "rows"), &[0xff]).unwrap()),
            )),
        };
        let requested = fork(3);
        let receipt = reply(&requested, exact.clone());
        assert!(forked(&receipt, &requested).is_ok());
        assert!(forked(&receipt, &proto::ForkRequest { filter: Vec::new(), ..requested.clone() }).is_err());
        assert!(forked(&reply(&requested, other_batch), &requested).is_err(), "the seal is of the batch holding the fork's cut");
        let requested = fork(5);
        assert!(forked(&reply(&requested, exact), &requested).is_ok(), "a cut at the batch's end is held by it");
    }

    #[test]
    fn a_terminal_receipt_refuses_a_bad_seal_signature() {
        use crate::protocol::seal_evidence::{self, tests::{genesis, seal}};
        use logkeeper_contract::{Predecessor, Signer, chain_base, chain_link};

        let writer = Signer::generate();
        let segment = genesis(&writer, 1, Predecessor::Empty);
        let previous = chain_base(segment.id());
        let mut batch = seal(&writer, &segment, 0, 4, previous, chain_link(&previous, &[4; 32]), 4);
        let asked = request();
        let reply = |batch: &logkeeper_contract::BatchSeal| proto::TerminalSealed {
            database_id: asked.database_id.clone(),
            cause: asked.cause.as_ref().map(proto::terminal_sealed::Cause::from),
            r#final: asked.expected_head.clone(),
            capture_digest: asked.capture_digest.clone(),
            evidence: Some(Evidence::Exact(seal_evidence::seal_evidence(&segment, Some(batch), proto::SealKind::Exact))),
            retain_for: asked.retain_for,
            ..Default::default()
        };
        assert!(terminal_sealed(&reply(&batch), &asked).is_ok());
        batch.signature.0[0] ^= 1;
        assert!(terminal_sealed(&reply(&batch), &asked).is_err());
    }

    #[test]
    fn a_terminal_fence_receipt_verifies_offline_and_cannot_anchor_an_erase() {
        use crate::protocol::seal_evidence::{self, tests::genesis};
        use logkeeper_contract::{
            Checkpoint, CheckpointEvidence, ED25519, FenceCertificate, IdentitySignature, IdentityVerifier,
            KeeperId, Predecessor, SignKind, SignedFenced, Signer, chain_base, verify_signature,
        };
        use prost::Message as _;

        struct TrustedKeepers([[u8; 32]; 2]);

        impl IdentityVerifier for TrustedKeepers {
            fn verify_identity(&self, keeper: KeeperId, _: u64, kind: SignKind, message: &[u8], signature: &IdentitySignature) -> bool {
                let key = match keeper.0 {
                    1 => &self.0[0],
                    2 => &self.0[1],
                    _ => return false,
                };
                let Ok(bytes) = signature.signature.as_slice().try_into() else { return false };
                signature.scheme == ED25519 && verify_signature(key, kind, message, &bytes)
            }
        }

        let first = Signer::generate();
        let second = Signer::generate();
        let verifier = TrustedKeepers([first.public_key(), second.public_key()]);
        let mut asked = request();
        let mut segment = genesis(&Signer::generate(), 5, Predecessor::Empty);
        segment.db.db = logkeeper_contract::DbId(u128::from_be_bytes(asked.database_id.as_ref().try_into().unwrap()));
        let at = Lsn(4);
        let chain = chain_base(segment.id());
        let reply = |keeper, signer: &Signer| SignedFenced {
            keeper, accepted: at, chain, at_ms: 100,
            signature: IdentitySignature {
                chain: vec![signer.public_key().to_vec()], scheme: ED25519,
                signature: signer.sign(SignKind::Fenced, &SignedFenced::message(segment.id(), keeper, at, &chain, 100)).to_vec(),
            },
        };
        let checkpoint = Checkpoint {
            db: segment.db.clone(), through: at, chain, root: [0; 32], last_masking: Lsn(0),
            evidence: CheckpointEvidence::Sealed {
                genesis: segment.header(), fence_certificate: FenceCertificate { replies: vec![reply(KeeperId(1), &first), reply(KeeperId(2), &second)] },
            },
        };
        let fence = |checkpoint: &Checkpoint| proto::FenceBacked { writer_epoch: 7, checkpoint: checkpoint.bytes().into() };
        let receipt = proto::TerminalSealed {
            database_id: asked.database_id.clone(), cause: asked.cause.as_ref().map(proto::terminal_sealed::Cause::from),
            r#final: asked.expected_head.clone(), capture_digest: asked.capture_digest.clone(),
            evidence: Some(Evidence::FenceBacked(fence(&checkpoint))), writer_epoch: Some(7), fenced_chain: chain.to_vec().into(),
            retain_for: asked.retain_for,
        };
        let receipt = proto::TerminalSealed::decode(receipt.encode_to_vec().as_slice()).unwrap();
        assert!(terminal_sealed(&receipt, &asked).is_ok());
        assert_eq!(seal_evidence::verify_terminal_fence(&receipt, &verifier), Ok(checkpoint.clone()));
        assert!(seal_evidence::verify_terminal_fence(&proto::TerminalSealed { writer_epoch: Some(8), ..receipt.clone() }, &verifier).is_err());
        assert!(terminal_sealed(&proto::TerminalSealed { evidence: None, ..receipt.clone() }, &asked).is_err());
        let mut damaged = checkpoint.clone();
        let CheckpointEvidence::Sealed { fence_certificate, .. } = &mut damaged.evidence else { unreachable!() };
        fence_certificate.replies[0].signature.signature[0] ^= 1;
        assert!(seal_evidence::verify_terminal_fence(&proto::TerminalSealed {
            evidence: Some(Evidence::FenceBacked(fence(&damaged))), ..receipt.clone()
        }, &verifier).is_err());

    }
}

#[cfg(test)]
mod suspension_tests {
    use logkeeper_contract::{Predecessor, Signer, chain_base, chain_link};

    use super::*;
    use crate::protocol::seal_evidence::{seal_evidence, tests::{genesis, seal}};

    const DATABASE: [u8; 16] = [1; 16];

    fn scope(writer_epoch: u64) -> proto::ScopeRef {
        proto::ScopeRef { database_id: DATABASE.to_vec().into(), writer_epoch }
    }

    fn placed(writer_epoch: u64) -> proto::ServingScope {
        proto::ServingScope::placed(scope(writer_epoch), "p", "c")
    }

    fn cut(position: u64) -> proto::Cut {
        proto::Cut { database_id: DATABASE.to_vec().into(), position, time_micros: (position > 0).then_some(position as i64 * 100) }
    }

    /// The exact seal a park's committed checkpoint carries: the batch `(previous_last, last]`, genesis inlined.
    fn exact(writer: &Signer, previous_last: u64, last: u64) -> proto::SealEvidence {
        let segment = genesis(writer, 1, Predecessor::Empty);
        let start = chain_base(segment.id());
        let before = (1..=previous_last).fold(start, |chain, leaf| chain_link(&chain, &[leaf as u8; 32]));
        let after = (previous_last + 1..=last).fold(before, |chain, leaf| chain_link(&chain, &[leaf as u8; 32]));
        seal_evidence(&segment, Some(&seal(writer, &segment, previous_last, last, before, after, last)), proto::SealKind::Exact)
    }

    fn receipt(fence: u64, sealed: Option<proto::SealEvidence>) -> proto::SuspensionReceipt {
        proto::SuspensionReceipt {
            scope: Some(placed(4)), retry_key: vec![9; 16].into(), fence_cut: Some(cut(fence)), cut_evidence: None, sealed,
            fence_head_version: 6,
        }
    }

    #[test]
    fn a_suspension_receipts_exact_seal_verifies_standalone() {
        let writer = Signer::generate();
        let key = vec![9; 16];
        assert!(suspension_receipt(&receipt(7, Some(exact(&writer, 3, 7))), Some(&scope(4)), Some(key.as_slice())).is_ok());
        assert!(suspension_receipt(&receipt(5, Some(exact(&writer, 3, 7))), Some(&scope(4)), Some(key.as_slice())).is_ok(),
            "a fence inside the batch is held by its seal");
        assert!(suspension_receipt(&receipt(8, Some(exact(&writer, 3, 7))), Some(&scope(4)), Some(key.as_slice())).is_err(),
            "a seal of a batch below the fence does not fix it");
        let mut forged = exact(&writer, 3, 7);
        forged.genesis = seal_evidence(&genesis(&Signer::generate(), 1, Predecessor::Empty), None, proto::SealKind::Exact).genesis;
        assert!(suspension_receipt(&receipt(7, Some(forged)), Some(&scope(4)), Some(key.as_slice())).is_err(),
            "a seal under another segment key does not verify");
        let mut covering = exact(&writer, 3, 7);
        covering.kind = proto::SealKind::Covering as i32;
        assert!(suspension_receipt(&receipt(7, Some(covering)), Some(&scope(4)), Some(key.as_slice())).is_err());
        let mut bare = exact(&writer, 3, 7);
        bare.genesis = bytes::Bytes::new();
        assert!(suspension_receipt(&receipt(7, Some(bare)), Some(&scope(4)), Some(key.as_slice())).is_err(), "an exact seal inlines its genesis");
        assert!(suspension_receipt(&receipt(7, None), Some(&scope(4)), Some(key.as_slice())).is_err(), "a fence above zero is sealed");
        assert!(suspension_receipt(&receipt(0, None), Some(&scope(4)), Some(key.as_slice())).is_ok(), "no batch holds position zero");
        assert!(suspension_receipt(&receipt(7, Some(exact(&writer, 3, 7))), Some(&scope(5)), Some(key.as_slice())).is_err());
        assert!(suspension_receipt(&receipt(7, Some(exact(&writer, 3, 7))), Some(&scope(4)), Some([8; 16].as_slice())).is_err());
    }

    #[test]
    fn a_resumption_names_a_later_epoch_at_or_past_the_fence_with_its_own_exact_seal() {
        let writer = Signer::generate();
        let asked_at = |at: u64| proto::ResumeRequest {
            scope: Some(scope(4)), retry_key: vec![8; 16].into(), expected_head: Some(cut(at)),
        };
        let asked = asked_at(7);
        let resumed = |successor: u64, at: u64, sealed| proto::ResumptionReceipt {
            suspension: Some(receipt(7, Some(exact(&writer, 3, 7)))),
            successor: Some(placed(successor)), retry_key: asked.retry_key.clone(), resumed_cut: Some(cut(at)), sealed,
        };
        assert!(resumption_receipt(&resumed(6, 7, Some(exact(&writer, 3, 7))), &asked).is_ok());
        assert!(resumption_receipt(&resumed(6, 9, Some(exact(&writer, 7, 9))), &asked_at(9)).is_ok(), "erases moved the head past the fence");
        assert!(resumption_receipt(&resumed(6, 9, Some(exact(&writer, 7, 9))), &asked).is_err(), "resumed cut must match expected_head");
        assert!(resumption_receipt(&resumed(4, 7, Some(exact(&writer, 3, 7))), &asked).is_err(), "the suspended epoch is retired");
        assert!(resumption_receipt(&resumed(6, 6, Some(exact(&writer, 3, 7))), &asked).is_err(), "a head below the fence");
        assert!(resumption_receipt(&resumed(6, 9, None), &asked_at(9)).is_err(), "the resumed head is sealed exactly");
        assert!(resumption_receipt(&resumed(6, 9, Some(exact(&writer, 3, 7))), &asked_at(9)).is_err(), "a seal of the fence is not one of the resumed head");
    }

    #[test]
    fn suspension_requests_name_a_scope_and_a_retry_key() {
        assert!(suspend(&proto::SuspendRequest { scope: Some(scope(4)), retry_key: vec![9; 16].into() }).is_ok());
        assert!(suspend(&proto::SuspendRequest { scope: None, retry_key: vec![9; 16].into() }).is_err());
        assert!(suspend(&proto::SuspendRequest { scope: Some(scope(4)), retry_key: vec![9; 4].into() }).is_err());
        assert!(read_suspension(&proto::ReadSuspensionRequest { scope: Some(proto::ScopeRef { database_id: vec![1; 3].into(), writer_epoch: 4 }) }).is_err());
        assert!(resume(&proto::ResumeRequest { scope: Some(scope(4)), retry_key: vec![9; 16].into(), expected_head: Some(cut(7)) }).is_ok());
        assert!(resume(&proto::ResumeRequest { scope: Some(scope(4)), retry_key: vec![9; 16].into(), expected_head: None }).is_err());
        assert!(resume(&proto::ResumeRequest {
            scope: Some(scope(4)), retry_key: vec![9; 16].into(),
            expected_head: Some(proto::Cut { database_id: vec![9; 16].into(), position: 7, time_micros: Some(700) }),
        }).is_err());
    }

    #[test]
    fn suspension_matching_uses_the_reference_and_requires_placement_in_replies() {
        let reference = scope(4);
        let placed_elsewhere = proto::ServingScope::placed(reference.clone(), "other-pool", "other-cell");
        assert!(matching_scope(Some(&placed_elsewhere), Some(&reference)).is_ok());
        assert!(matching_scope(Some(&placed_elsewhere), Some(&scope(5))).is_err());
        let empty = proto::ServingScope::placed(reference.clone(), "", "");
        assert!(matching_scope(Some(&empty), Some(&reference)).is_err());
    }

    #[test]
    fn fork_request_validation_enforces_typed_disjoint_entries_and_the_entry_cap() {
        let writer = Signer::generate();
        let parent_seal = exact(&writer, 0, 4);
        let base = |filter| proto::ForkRequest {
            retry_key: vec![0, 0, 0, 0, 0, 0, 0, 1, 9, 9, 9, 9, 9, 9, 9, 9].into(),
            mode: proto::LifecycleMode::Order.into(),
            parent_cut: Some(proto::Cut {
                database_id: 1_u128.to_be_bytes().to_vec().into(),
                position: 3,
                time_micros: Some(10),
            }),
            parent_seal: Some(parent_seal.clone()),
            child_database_id: vec![3; 16].into(),
            feed_key: Default::default(),
            filter,
        };
        let table = || Some(proto::Table { schema: "app".into(), name: "rows".into() });
        let family = |bytes: &[u8]| Some(proto::Selector { kind: Some(proto::selector::Kind::Family(bytes.to_vec().into())) });
        let places = |places: &[&[u8]]| Some(proto::Selector { kind: Some(proto::selector::Kind::Places(proto::selector::Places {
            places: places.iter().map(|place| place.to_vec().into()).collect(),
        })) });
        let ids = |start: &[u8], end: Option<&[u8]>| Some(proto::ByteRange {
            start: start.to_vec().into(),
            end: end.map(|bytes| bytes.to_vec().into()),
        });
        let entry = |selector, ids| proto::ForkFilterEntry { table: table(), selector, ids };

        assert!(fork(&base(Vec::new())).is_ok(), "an empty filter selects the whole database");
        assert!(fork(&base(vec![
            entry(family(b"acct"), None),
            entry(places(&[b"home"]), ids(b"a", Some(b"b"))),
            entry(places(&[b"home"]), ids(b"c", None)),
        ])).is_ok());

        let max_entries: Vec<_> = (0..rtdb_history::fork_filter::MAX_FORK_FILTER_ENTRIES)
            .map(|i| entry(family(&[b'f', i as u8 + 1]), None))
            .collect();
        assert!(fork(&base(max_entries.clone())).is_ok());
        let mut too_many = max_entries;
        too_many.push(entry(family(b"last"), None));
        assert_eq!(fork(&base(too_many)).unwrap_err().code(), tonic::Code::InvalidArgument);

        for invalid in [
            vec![entry(family(b"a"), None), entry(places(&[b"a\0x"]), None)],
            vec![entry(family(b"a"), None), entry(family(b"a"), None)],
            vec![entry(places(&[b"p"]), ids(b"a", Some(b"c"))), entry(places(&[b"p"]), ids(b"b", None))],
            vec![entry(places(&[b"p"]), ids(b"a", Some(b"b"))), entry(places(&[b"p"]), ids(b"b", None))],
            vec![entry(places(&[b"p"]), ids(b"b", Some(b"b")))],
            vec![entry(places(&[b"p", b"p"]), None)],
            vec![entry(places(&[]), None)],
            vec![entry(family(b"a\0"), None)],
            vec![entry(None, None)],
            vec![proto::ForkFilterEntry { table: None, ..entry(family(b"a"), None) }],
        ] {
            assert_eq!(fork(&base(invalid)).unwrap_err().code(), tonic::Code::InvalidArgument);
        }
    }
}

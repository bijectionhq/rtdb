#![allow(unexpected_cfgs)]

use prost::Message;
use rtdb_value::schema::{Schema, SchemaId};
use rtdb_value::{
    coord::{DatabaseId, Lsn, Version},
    error::{Anomaly, Result},
};
use serde::{Deserialize, Serialize};
#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

use super::restore_fields::{self, RestoredFields, RestoredRow, ScopeFields, ScopeRow};
use crate::{
    proto,
    schemas::{RESTORED_ID, RESTORED_NAME},
};

#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod restore_step;
use restore_step::Stated;

/// The fork a `Restored` section keeps the undone head in, and the name the control plane binds it to.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct KeptFork {
    pub child: DatabaseId,
    pub name: String,
}

/// The scope and surviving cut authenticated by a scoped restore section.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct RestoreScopeChange {
    pub database: [u8; 16],
    pub retry_digest: [u8; 32],
    pub predecessor_epoch: u64,
    pub successor_epoch: u64,
    pub pool: String,
    pub cell: String,
    pub cut_time_micros: Option<i64>,
    pub proof: Option<RestoreCutProof>,
    pub kept_database: Option<[u8; 16]>,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct RestoredCutSeal {
    pub frame_digest: [u8; 32],
    pub sealed: Vec<u8>,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct ExactRestoreCut {
    pub seal: RestoredCutSeal,
    pub frame: Vec<u8>,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub enum RestoreCutProof {
    Genesis,
    Exact(ExactRestoreCut),
    ForkBirth(Vec<u8>),
    DeclaredLoss,
}

/// The cut time a restore marker reports in `Heads` and binds in its restore opening:
/// the scoped restore's recorded cut time when present, otherwise the awake restore's cap time if set.
pub fn restore_cap_time_micros(cap_micros: i64, scope_change: Option<&RestoreScopeChange>) -> Option<i64> {
    crate::basis::restored_at::cap_time(cap_micros, scope_change.map(|scope| scope.cut_time_micros))
}

/// Restores a database in place, at its head at position `at` whose root's top-page digest is `root`,
/// to its batch at `position` at system time `cap` (microseconds).
/// `previous_marker` names the immediately preceding `Restored` section's marker version, or `None`
/// for the first restore after birth.
///
/// `position` and the whole of `scope_change` must stay in the record. Where the writer stopped after the append, whoever
/// finishes the restore has its target and its scope from here alone.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Restored {
    pub cap: i64,
    pub marker_commit_micros: i64,
    pub position: Version,
    pub at: Lsn,
    pub root: [u8; 32],
    pub kept: Option<KeptFork>,
    pub scope_change: Option<RestoreScopeChange>,
    pub previous_marker: Option<Version>,
}

impl Schema for Restored {
    const NAME: &'static str = RESTORED_NAME;
    const ID: SchemaId = RESTORED_ID;

    fn encode(&self) -> Result<Vec<u8>> {
        if !crate::frame_header::commitment::nonzero_predecessor_marker(self.previous_marker.map(|m| m.0)) {
            return Err(invalid("A restore predecessor marker must be nonzero"));
        }
        let scope_change = self.scope_change.as_ref().map(encode_scope).transpose()?;
        check_marker_time(self.cap, self.marker_commit_micros)?;
        Ok(restore_fields::restored_message(RestoredRow {
            cap: self.cap,
            marker_commit_micros: self.marker_commit_micros,
            position: self.position,
            at: self.at,
            root: self.root.to_vec(),
            kept: self.kept.as_ref().map(|kept| proto::KeptFork {
                child: Some(kept.child.0.to_vec()),
                name: Some(kept.name.clone()),
            }),
            scope_change,
            previous_marker: self.previous_marker,
        }).encode_to_vec())
    }

    fn try_decode(bytes: &[u8]) -> Result<Self> {
        proto::Restored::decode(bytes).map_err(|error| invalid(error.to_string()))?.try_into()
    }
}

impl TryFrom<proto::Restored> for Restored {
    type Error = Anomaly;

    fn try_from(restored: proto::Restored) -> Result<Self> {
        let RestoredFields { cap, marker_commit_micros, position, at, root, kept, scope_change, previous_marker } = restore_fields::restored(restored);
        if !crate::frame_header::commitment::nonzero_predecessor_marker(previous_marker.map(|m| m.0)) {
            return Err(invalid("A restore predecessor marker must be nonzero"));
        }
        let (cap, marker_commit_micros) = both_stated(
            cap, marker_commit_micros,
            ["A restore section requires its cap time", "A restore section requires its commit instant"],
        )?;
        check_marker_time(cap, marker_commit_micros)?;
        let (position, at) = both_stated(
            position, at,
            ["A restore section requires its target version", "A restore section requires its root position"],
        )?;
        let root = root.and_then(exact_bytes)
            .ok_or_else(|| invalid("A restore section requires a 32-byte root digest"))?;
        let kept = kept.map(decode_kept).transpose()?;
        let scope_change = scope_change.map(decode_scope).transpose()?;
        Ok(Self {
            cap,
            marker_commit_micros,
            position,
            at,
            root,
            kept,
            scope_change,
            previous_marker,
        })
    }
}

/// Both fields of a pair, or the refusal of the first of them that is absent.
fn both_stated<A, B>(first: Option<A>, second: Option<B>, absent: [&'static str; 2]) -> Result<(A, B)> {
    let [without_first, without_second] = absent;
    match restore_step::both(first, second) {
        Stated::Both(first, second) => Ok((first, second)),
        Stated::FirstAbsent => Err(invalid(without_first)),
        Stated::SecondAbsent => Err(invalid(without_second)),
    }
}

fn exact_bytes<const N: usize>(bytes: Vec<u8>) -> Option<[u8; N]> { bytes.try_into().ok() }

fn decode_kept(kept: proto::KeptFork) -> Result<KeptFork> {
    let (child, name) = both_stated(
        kept.child.and_then(exact_bytes), kept.name.filter(|name| restore_step::names_fork(name.len())),
        ["A kept fork requires a 16-byte child database id", "A kept fork requires a non-empty name"],
    )?;
    Ok(KeptFork { child: DatabaseId(child), name })
}

impl RestoreScopeChange {
    /// This scope change as its own `rtdb.history.RestoreScopeChange` message, for a register snapshot that keeps it
    /// beside the restore it scoped.
    pub fn encode_message(&self) -> Result<Vec<u8>> { Ok(encode_scope(self)?.encode_to_vec()) }

    /// Decodes [`RestoreScopeChange::encode_message`], refusing a malformed scope as a `Restored` section does.
    pub fn decode_message(bytes: &[u8]) -> Result<Self> {
        decode_scope(proto::RestoreScopeChange::decode(bytes).map_err(|error| invalid(error.to_string()))?)
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out.raised_by(crate::errors::INVALID_RESTORE)))]
fn malformed_scope() -> Anomaly { invalid("A restore scope change is malformed") }

/// What a recorded scope states of its epochs and its place, asked before it is written and after it is read.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    // The writer's epoch moves on from one that exists, and the scope names its place whole.
    out is Ok <==> 0 < predecessor_epoch < successor_epoch && pool@.len() > 0 && cell@.len() > 0,
    out matches Err(refusal) ==> refusal.raised_by(crate::errors::INVALID_RESTORE),
))]
fn check_scope(predecessor_epoch: u64, successor_epoch: u64, pool: &str, cell: &str) -> Result<()> {
    if predecessor_epoch == 0 || successor_epoch <= predecessor_epoch || pool.is_empty() || cell.is_empty() {
        return Err(malformed_scope());
    }
    Ok(())
}

/// Refuses every scope that [`decode_scope`] refuses, so that no record is written that nobody can open.
fn encode_scope(scope: &RestoreScopeChange) -> Result<proto::RestoreScopeChange> {
    use proto::restore_scope_change::Proof as RestoreProof;
    check_scope(scope.predecessor_epoch, scope.successor_epoch, &scope.pool, &scope.cell)?;
    let proof = match scope.proof.as_ref().ok_or_else(|| invalid("A recorded restore scope requires the proof of its cut"))? {
        RestoreCutProof::Genesis => RestoreProof::Genesis(proto::RestoreGenesis {}),
        RestoreCutProof::Exact(exact) if !restore_step::records_frame(exact.frame.len()) => return Err(malformed_scope()),
        RestoreCutProof::Exact(exact) => RestoreProof::Exact(proto::RestoredCutSeal {
            frame_digest: Some(exact.seal.frame_digest.to_vec()),
            sealed: Some(exact.seal.sealed.clone()),
            frame: Some(exact.frame.clone()),
        }),
        RestoreCutProof::ForkBirth(birth) => RestoreProof::ForkBirth(birth.clone()),
        RestoreCutProof::DeclaredLoss => RestoreProof::DeclaredLoss(proto::RestoreLoss {}),
    };
    Ok(restore_fields::scope_message(ScopeRow {
        database: scope.database.to_vec(),
        retry_digest: scope.retry_digest.to_vec(),
        predecessor_epoch: scope.predecessor_epoch,
        successor_epoch: scope.successor_epoch,
        pool: scope.pool.clone(),
        cell: scope.cell.clone(),
        cut_time_micros: scope.cut_time_micros,
        proof,
        kept_database: scope.kept_database.map(|database| database.to_vec()),
    }))
}

fn decode_exact(exact: proto::RestoredCutSeal) -> Option<ExactRestoreCut> {
    let (frame_digest, sealed, frame) = restore_step::exact_cut(
        exact.frame_digest.and_then(exact_bytes), exact.sealed, restore_step::read_frame(exact.frame),
    )?;
    Some(ExactRestoreCut { seal: RestoredCutSeal { frame_digest, sealed }, frame })
}

fn decode_proof(proof: proto::restore_scope_change::Proof) -> Result<RestoreCutProof> {
    use proto::restore_scope_change::Proof as RestoreProof;
    Ok(match proof {
        RestoreProof::Genesis(_) => RestoreCutProof::Genesis,
        RestoreProof::Exact(exact) => RestoreCutProof::Exact(decode_exact(exact).ok_or_else(malformed_scope)?),
        RestoreProof::ForkBirth(birth) => RestoreCutProof::ForkBirth(birth),
        RestoreProof::DeclaredLoss(_) => RestoreCutProof::DeclaredLoss,
    })
}

fn decode_scope(scope: proto::RestoreScopeChange) -> Result<RestoreScopeChange> {
    let malformed = malformed_scope;
    let ScopeFields {
        database, retry_digest, predecessor_epoch, successor_epoch, pool, cell, cut_time_micros, proof, kept_database,
    } = restore_fields::scope(scope);
    let (predecessor_epoch, successor_epoch, pool, cell) =
        restore_step::whole_scope(predecessor_epoch, successor_epoch, pool, cell).ok_or_else(malformed)?;
    check_scope(predecessor_epoch, successor_epoch, &pool, &cell)?;
    let proof = decode_proof(proof.ok_or_else(malformed)?)?;
    let (database, retry_digest) = restore_step::whole_identity(
        database.and_then(exact_bytes), retry_digest.and_then(exact_bytes),
    ).ok_or_else(malformed)?;
    let kept_database = restore_step::kept_database(
        kept_database.is_some(), kept_database.and_then(exact_bytes),
    ).ok_or_else(malformed)?;
    Ok(RestoreScopeChange {
        database,
        retry_digest,
        predecessor_epoch,
        successor_epoch,
        pool,
        cell,
        cut_time_micros,
        proof: Some(proof),
        kept_database,
    })
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out.raised_by(crate::errors::INVALID_RESTORE)))]
fn invalid(message: impl rtdb_value::error::Wording) -> Anomaly {
    Anomaly::from_code(crate::errors::INVALID_RESTORE, message)
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out is Ok <==> cap < marker_commit_micros < i64::MAX,
    out matches Err(refusal) ==> refusal.raised_by(crate::errors::INVALID_RESTORE),
))]
fn check_marker_time(cap: i64, marker_commit_micros: i64) -> Result<()> {
    if marker_commit_micros <= cap || marker_commit_micros == i64::MAX {
        return Err(invalid("A restore's commit instant must be addressable and later than its cap"));
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn restored_section_round_trips_and_refuses_zero_predecessor_or_absent_fields() {
        let base = Restored {
            cap: 150,
            marker_commit_micros: 300,
            position: Version(3),
            at: Lsn(9),
            root: [9; 32],
            kept: Some(KeptFork { child: DatabaseId([10; 16]), name: "orders-before".into() }),
            scope_change: Some(RestoreScopeChange {
                database: [1; 16],
                retry_digest: [2; 32],
                predecessor_epoch: 4,
                successor_epoch: 5,
                pool: "p".into(),
                cell: "c".into(),
                cut_time_micros: Some(150),
                proof: Some(RestoreCutProof::Exact(ExactRestoreCut {
                    seal: RestoredCutSeal { frame_digest: [3; 32], sealed: vec![4, 5] },
                    frame: vec![6, 7],
                })),
                kept_database: Some([6; 16]),
            }),
            previous_marker: Some(Version(6)),
        };
        assert_eq!(Restored::try_decode(&base.encode().unwrap()).unwrap(), base);
        let zero_prev = Restored { previous_marker: Some(Version(0)), ..base.clone() };
        assert!(zero_prev.encode().is_err());

        for proof in [
            RestoreCutProof::Genesis,
            RestoreCutProof::ForkBirth(vec![1, 2, 3]),
            RestoreCutProof::DeclaredLoss,
        ] {
            let mut scope = base.scope_change.clone().unwrap();
            scope.proof = Some(proof);
            let record = Restored { scope_change: Some(scope), ..base.clone() };
            assert_eq!(Restored::try_decode(&record.encode().unwrap()).unwrap(), record);
        }

        assert!(Restored::try_decode(&proto::Restored {
            cap: None, position: Some(3), at: Some(9), root: Some(vec![9; 32]),
            kept: None, scope_change: None, previous_marker: None, marker_commit_micros: Some(300),
        }.encode_to_vec()).is_err());
        let mut missing_commit = proto::Restored::decode(base.encode().unwrap().as_slice()).unwrap();
        missing_commit.marker_commit_micros = None;
        assert!(Restored::try_decode(&missing_commit.encode_to_vec()).is_err());
        assert!(Restored { marker_commit_micros: base.cap, ..base }.encode().is_err());
    }

    #[test]
    fn a_scope_that_nobody_can_open_is_not_written() {
        let whole = RestoreScopeChange {
            database: [1; 16], retry_digest: [2; 32], predecessor_epoch: 4, successor_epoch: 5, pool: "p".into(), cell: "c".into(),
            cut_time_micros: None, proof: Some(RestoreCutProof::Genesis), kept_database: None,
        };
        assert_eq!(RestoreScopeChange::decode_message(&whole.encode_message().unwrap()).unwrap(), whole);
        let frameless = ExactRestoreCut { seal: RestoredCutSeal { frame_digest: [3; 32], sealed: vec![4] }, frame: Vec::new() };
        for broken in [
            RestoreScopeChange { proof: None, ..whole.clone() },
            RestoreScopeChange { proof: Some(RestoreCutProof::Exact(frameless)), ..whole.clone() },
            RestoreScopeChange { predecessor_epoch: 0, ..whole.clone() },
            RestoreScopeChange { successor_epoch: 4, ..whole.clone() },
            RestoreScopeChange { pool: String::new(), ..whole.clone() },
            RestoreScopeChange { cell: String::new(), ..whole.clone() },
        ] {
            assert_eq!(broken.encode_message().unwrap_err().code, crate::errors::INVALID_RESTORE);
            let record = Restored {
                cap: 150, marker_commit_micros: 300, position: Version(3), at: Lsn(9), root: [9; 32], kept: None,
                scope_change: Some(broken), previous_marker: None,
            };
            assert!(record.encode().is_err());
        }
    }
}

use prost::Message;
use rtdb_value::schema::{Schema, SchemaId};
use rtdb_value::{
    coord::{DatabaseId, Lsn, Version},
    error::{Anomaly, Result},
    id::Iid,
};
use serde::{Deserialize, Serialize};

use crate::{
    proto,
    schemas::{RESTORED_ID, RESTORED_NAME},
};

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
    if let Some(scope) = scope_change {
        scope.cut_time_micros
    } else {
        (cap_micros != i64::MIN).then_some(cap_micros)
    }
}

/// Restores a database in place, at its head at position `at` whose root's top-page digest is `root`,
/// to its batch at `position` at system time `cap` (microseconds).
/// `previous_marker` names the immediately preceding `Restored` section's marker version, or `None`
/// for the first restore after birth.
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
    /// The `rtdb$receipts` rows whose recording the restore undid, by iid, ascending and distinct: the durable evidence that
    /// each such key was used before the marker. It names no key, namespace or body, only the lineage-keyed row identity.
    pub undone_receipts: Vec<Iid>,
}

impl Schema for Restored {
    const NAME: &'static str = RESTORED_NAME;
    const ID: SchemaId = RESTORED_ID;

    fn encode(&self) -> Result<Vec<u8>> {
        if self.previous_marker.is_some_and(|marker| marker.0 == 0) {
            return Err(invalid("A restore predecessor marker must be nonzero"));
        }
        let scope_change = self.scope_change.as_ref().map(encode_scope).transpose()?;
        check_marker_time(self.cap, self.marker_commit_micros)?;
        check_undone_receipts(&self.undone_receipts)?;
        Ok(proto::Restored {
            cap: Some(self.cap),
            marker_commit_micros: Some(self.marker_commit_micros),
            position: Some(self.position.0),
            at: Some(self.at.0),
            root: Some(self.root.to_vec()),
            kept: self.kept.as_ref().map(|kept| proto::KeptFork {
                child: Some(kept.child.0.to_vec()),
                name: Some(kept.name.clone()),
            }),
            scope_change,
            previous_marker: self.previous_marker.map(|marker| marker.0),
            undone_receipts: self.undone_receipts.iter().map(|iid| iid.as_bytes().to_vec()).collect(),
        }.encode_to_vec())
    }

    fn try_decode(bytes: &[u8]) -> Result<Self> {
        proto::Restored::decode(bytes).map_err(|error| invalid(error.to_string()))?.try_into()
    }
}

impl TryFrom<proto::Restored> for Restored {
    type Error = Anomaly;

    fn try_from(restored: proto::Restored) -> Result<Self> {
        if restored.previous_marker == Some(0) {
            return Err(invalid("A restore predecessor marker must be nonzero"));
        }
        let cap = restored.cap.ok_or_else(|| invalid("A restore section requires its cap time"))?;
        let marker_commit_micros = restored.marker_commit_micros.ok_or_else(|| invalid("A restore section requires its commit instant"))?;
        check_marker_time(cap, marker_commit_micros)?;
        let position = restored.position.ok_or_else(|| invalid("A restore section requires its target version"))?;
        let at = restored.at.ok_or_else(|| invalid("A restore section requires its root position"))?;
        let root = restored.root.and_then(|bytes| bytes.try_into().ok())
            .ok_or_else(|| invalid("A restore section requires a 32-byte root digest"))?;
        let kept = restored.kept.map(|kept| {
            let child = kept.child.and_then(|bytes| bytes.try_into().ok())
                .map(DatabaseId)
                .ok_or_else(|| invalid("A kept fork requires a 16-byte child database id"))?;
            let name = kept.name.filter(|name| !name.is_empty())
                .ok_or_else(|| invalid("A kept fork requires a non-empty name"))?;
            Ok::<_, Anomaly>(KeptFork { child, name })
        }).transpose()?;
        let scope_change = restored.scope_change.map(decode_scope).transpose()?;
        let undone_receipts = restored.undone_receipts.into_iter().map(|bytes| {
            <[u8; 16]>::try_from(bytes.as_slice()).map(Iid).map_err(|_| invalid("An undone receipt requires a 16-byte iid"))
        }).collect::<Result<Vec<_>>>()?;
        check_undone_receipts(&undone_receipts)?;
        Ok(Self {
            cap,
            marker_commit_micros,
            position: Version(position),
            at: Lsn(at),
            root,
            kept,
            scope_change,
            previous_marker: restored.previous_marker.map(Version),
            undone_receipts,
        })
    }
}

/// The undone receipts of one restore are canonical: ascending and distinct, so one set has one encoding.
fn check_undone_receipts(undone: &[Iid]) -> Result<()> {
    if !undone.is_sorted_by(|left, right| left < right) {
        return Err(invalid("A restore's undone receipts must be ascending and distinct"));
    }
    Ok(())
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

fn encode_scope(scope: &RestoreScopeChange) -> Result<proto::RestoreScopeChange> {
    use proto::restore_scope_change::Proof as RestoreProof;
    let proof = scope.proof.as_ref().map(|proof| match proof {
        RestoreCutProof::Genesis => RestoreProof::Genesis(proto::RestoreGenesis {}),
        RestoreCutProof::Exact(exact) => RestoreProof::Exact(proto::RestoredCutSeal {
            frame_digest: Some(exact.seal.frame_digest.to_vec()),
            sealed: Some(exact.seal.sealed.clone()),
            frame: Some(exact.frame.clone()),
        }),
        RestoreCutProof::ForkBirth(birth) => RestoreProof::ForkBirth(birth.clone()),
        RestoreCutProof::DeclaredLoss => RestoreProof::DeclaredLoss(proto::RestoreLoss {}),
    });
    Ok(proto::RestoreScopeChange {
        database: Some(scope.database.to_vec()),
        retry_digest: Some(scope.retry_digest.to_vec()),
        predecessor_epoch: Some(scope.predecessor_epoch),
        successor_epoch: Some(scope.successor_epoch),
        pool: Some(scope.pool.clone()),
        cell: Some(scope.cell.clone()),
        cut_time_micros: scope.cut_time_micros,
        proof,
        kept_database: scope.kept_database.map(|database| database.to_vec()),
    })
}

fn decode_scope(scope: proto::RestoreScopeChange) -> Result<RestoreScopeChange> {
    use proto::restore_scope_change::Proof as RestoreProof;
    let malformed = || invalid("A restore scope change is malformed");
    let predecessor_epoch = scope.predecessor_epoch.ok_or_else(malformed)?;
    let successor_epoch = scope.successor_epoch.ok_or_else(malformed)?;
    let pool = scope.pool.ok_or_else(malformed)?;
    let cell = scope.cell.ok_or_else(malformed)?;
    if predecessor_epoch == 0 || successor_epoch <= predecessor_epoch || pool.is_empty() || cell.is_empty() {
        return Err(malformed());
    }
    let proof = match scope.proof.ok_or_else(malformed)? {
        RestoreProof::Genesis(_) => RestoreCutProof::Genesis,
        RestoreProof::Exact(exact) => RestoreCutProof::Exact(ExactRestoreCut {
            seal: RestoredCutSeal {
                frame_digest: exact.frame_digest.and_then(|bytes| bytes.try_into().ok()).ok_or_else(malformed)?,
                sealed: exact.sealed.ok_or_else(malformed)?,
            },
            frame: exact.frame.filter(|bytes| !bytes.is_empty()).ok_or_else(malformed)?,
        }),
        RestoreProof::ForkBirth(birth) => RestoreCutProof::ForkBirth(birth),
        RestoreProof::DeclaredLoss(_) => RestoreCutProof::DeclaredLoss,
    };
    Ok(RestoreScopeChange {
        database: scope.database.and_then(|bytes| bytes.try_into().ok()).ok_or_else(malformed)?,
        retry_digest: scope.retry_digest.and_then(|bytes| bytes.try_into().ok()).ok_or_else(malformed)?,
        predecessor_epoch,
        successor_epoch,
        pool,
        cell,
        cut_time_micros: scope.cut_time_micros,
        proof: Some(proof),
        kept_database: scope.kept_database
            .map(|bytes| bytes.try_into().map_err(|_| malformed()))
            .transpose()?,
    })
}

fn invalid(message: impl Into<String>) -> Anomaly {
    Anomaly::from_code(crate::errors::INVALID_RESTORE, message)
}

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
            undone_receipts: vec![Iid([1; 16]), Iid([2; 16])],
        };
        assert_eq!(Restored::try_decode(&base.encode().unwrap()).unwrap(), base);
        assert!(Restored { undone_receipts: vec![Iid([2; 16]), Iid([1; 16])], ..base.clone() }.encode().is_err());
        assert!(Restored { undone_receipts: vec![Iid([1; 16]), Iid([1; 16])], ..base.clone() }.encode().is_err());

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
            kept: None, scope_change: None, previous_marker: None, marker_commit_micros: Some(300), undone_receipts: Vec::new(),
        }.encode_to_vec()).is_err());
        let mut missing_commit = proto::Restored::decode(base.encode().unwrap().as_slice()).unwrap();
        missing_commit.marker_commit_micros = None;
        assert!(Restored::try_decode(&missing_commit.encode_to_vec()).is_err());
        assert!(Restored { marker_commit_micros: base.cap, ..base }.encode().is_err());
    }
}

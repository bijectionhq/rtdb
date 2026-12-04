use logkeeper_contract::{BatchSeal, Head, Lsn, Predecessor, SegmentGenesis, SegmentRef};
use rtdb_store::directory::{Db, Put, registers::quarantine::{QuarantineBound, QuarantineStatus, quarantined}};
use rtdb_log::{log_error, write_error};
use rtdb_types::{Anomaly, Result};

use super::CellLifecycle;
use crate::decide::Outcome;

impl CellLifecycle {
    /// Accept the bounded history if the log can install an exact successor of that chain.
    pub async fn accept_quarantine(&self, name: &str, db: Db, seal: &[u8]) -> Result<Outcome> {
        let (bound, _) = match self.bound(name).await? {
            Ok(bound) => bound,
            Err(outcome) => return Ok(outcome),
        };
        if bound != db {
            return Ok(Outcome::Gone);
        }
        let turn = self.turn(db);
        let _turn = turn.lock().await;
        let quarantines = self.registers.quarantines();
        let current = quarantines.observe(&self.options.cell, db).await?.ok_or_else(|| {
            Anomaly::incorrect("rtdb.multi/no-quarantine", format!("{db} has no writer quarantine"))
        })?;
        if let QuarantineStatus::Accepted { bound, .. } = &current.value.status {
            return if bound.seal.as_slice() == seal { Ok(Outcome::Done) } else { Err(quarantined(db)) };
        }
        if current.value.held.as_deref() != Some(seal) {
            return Err(quarantined(db));
        }
        let Some(head) = self.head(db).await? else { return Ok(Outcome::Gone) };
        if matches!(head.value, Head::End { .. }) { return Ok(Outcome::Gone); }

        let corrupt = || Anomaly::fault("rtdb.multi/quarantine-evidence", "The quarantine evidence is malformed");
        let segment = SegmentRef::new(SegmentGenesis::decode(&current.value.genesis).ok_or_else(corrupt)?);
        let held = BatchSeal::decode(seal).ok_or_else(corrupt)?;
        let log = self.db_log(db);
        if segment.db() != &log.db {
            return Err(corrupt());
        }
        let verified = self.own.reads.recovery_bound(&segment, &held).await.map_err(log_error)?;
        let mut bytes = Vec::new();
        verified.seal.put(&mut bytes);
        let bound = QuarantineBound { through: verified.through.0, seal: bytes };
        if verified.through != held.last || !verified.seal.reseals(&held) {
            return Err(corrupt());
        }
        let current = if current.value.status == QuarantineStatus::Pending {
            let status = QuarantineStatus::Verified(bound.clone());
            let Put::Applied(tag) = quarantines.advance(&self.options.cell, db, &current, status.clone()).await? else {
                return Err(quarantined(db));
            };
            rtdb_store::directory::Tagged { value: rtdb_store::directory::registers::quarantine::QuarantineRecord { status, ..current.value }, tag }
        } else {
            current
        };

        let mut installed = None;
        let successor = if head.value.segment().is_some_and(|hot| hot.id == segment.id) {
            let fence = self.own.maintenance.fence(&segment).await.map_err(write_error)?;
            if fence.admits(&segment, verified.through, &held.chain, false, self.own.verifier.as_ref()).is_err() {
                return Err(outside_bound(db, verified.through));
            }
            let admission = self.admission(db).await?;
            let sealed = self.seal_me(db, &head).await?.map_err(log_error)?;
            let successor = sealed.head().value.segment().filter(|next| continues(next, &segment, &held, self.own.verifier.as_ref()))
                .ok_or_else(|| outside_bound(db, verified.through))?;
            installed = Some((sealed, head.value, admission));
            successor
        } else {
            // A prior accept may have sealed the exact successor before its quarantine CAS was recorded.
            head.value.segment().filter(|next| continues(next, &segment, &held, self.own.verifier.as_ref()))
                .ok_or_else(|| outside_bound(db, verified.through))?
        };

        let accepted = QuarantineStatus::Accepted { bound, successor: successor.id.0.to_be_bytes() };
        if let Put::Conflict = quarantines.advance(&self.options.cell, db, &current, accepted).await? {
            return Err(quarantined(db));
        }
        self.drop_writer(db).await;
        if let Some((sealed, previous, admission)) = installed {
            self.install(db, sealed, previous, admission).await?;
        }
        Ok(Outcome::Done)
    }
}

fn continues(next: &SegmentRef, source: &SegmentRef, held: &BatchSeal, verifier: &dyn logkeeper_contract::IdentityVerifier) -> bool {
    next.db() == source.db() && matches!(&next.genesis.predecessor, Predecessor::Segment { id, end, chain, fence, .. }
        if *id == source.id && *end == held.last && *chain == held.chain
            && fence.admits(source, *end, chain, false, verifier).is_ok())
}

fn outside_bound(db: Db, through: Lsn) -> Anomaly {
    Anomaly::fault("rtdb.multi/quarantine-head-outside-bound",
        format!("Logkeeper cannot install an exact successor of {db} at the verified bound {}", through.0))
        .with_context("through", through.0.into())
}

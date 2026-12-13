use rtdb_tx::founder_authority::EscrowIssuerSuccessor;
use sha2::{Digest as _, Sha256};

use super::*;
use crate::records::RetryId;

#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct IssuerRotation {
    pub database: Db,
    pub expected_writer_epoch: NonZeroU64,
    pub expected_issuer_revision: NonZeroU64,
    pub expected_entry_revision: NonZeroU64,
    pub principal: Digest,
    pub retry: RetryId,
}

#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub(super) enum RotationSlot {
    Pending(IssuerRotation),
    Complete {
        order: IssuerRotation,
        writer_epoch: NonZeroU64,
        issuer_revision: NonZeroU64,
    },
}

pub(crate) enum RotationProgress {
    Pending,
    Complete { writer_epoch: NonZeroU64, issuer_revision: NonZeroU64 },
}

impl RotationSlot {
    fn order(&self) -> &IssuerRotation {
        match self {
            Self::Pending(order) | Self::Complete { order, .. } => order,
        }
    }

    fn retry(&self, order: &IssuerRotation) -> Result<Option<RotationProgress>> {
        if self.order().retry != order.retry { return Ok(None); }
        if self.order() != order {
            return Err(Anomaly::from_code(crate::errors::RETRY_CONFLICT, "The rotation retry key names another request"));
        }
        Ok(Some(match self {
            Self::Pending(_) => RotationProgress::Pending,
            Self::Complete { writer_epoch, issuer_revision, .. } => RotationProgress::Complete {
                writer_epoch: *writer_epoch, issuer_revision: *issuer_revision,
            },
        }))
    }
}

impl ControlRecords {
    pub(crate) async fn issuer_founder(&self, cell: &Cell, database: Db) -> Result<Db> {
        let mut founder = database;
        let mut visited = std::collections::BTreeSet::new();
        loop {
            if !visited.insert(founder) { return Err(unavailable("The declared-loss lineage has a cycle")); }
            match self.named(cell, founder).await?.and_then(|birth| birth.value.succeeds) {
                Some(lost) => founder = lost,
                None => return Ok(founder),
            }
        }
    }

    pub(crate) async fn issuer_needs_rebind(&self, cell: &Cell, database: Db, epoch: NonZeroU64) -> Result<bool> {
        let founder = self.issuer_founder(cell, database).await?;
        let register = self.founders();
        let key = register.key(cell.as_str(), &[&founder.to_string()])?;
        let Some(record) = register.read(&key).await? else { return Ok(false); };
        Ok(record.value.verify(cell, founder)?.term().is_some_and(|term| {
            term.database == *database.0.as_bytes() && term.writer_epoch < epoch
        }))
    }

    pub(crate) async fn issuer_rotation_pending(&self, cell: &Cell, database: Db, epoch: u64) -> Result<bool> {
        let founder = self.issuer_founder(cell, database).await?;
        let register = self.founders();
        let key = register.key(cell.as_str(), &[&founder.to_string()])?;
        let Some(record) = register.read(&key).await? else { return Ok(false); };
        let authority = record.value.verify(cell, founder)?;
        Ok(matches!(&record.value.issuer_rotation, Some(RotationSlot::Pending(order))
            if order.database == database && order.expected_writer_epoch.get() == epoch
                && authority.term().is_some_and(|term| {
                    term.database == *database.0.as_bytes() && term.writer_epoch.get() == epoch && term.revision == order.expected_issuer_revision
                })))
    }

    fn issuer_rotation_receipts(&self) -> Register<RotationSlot> {
        self.store().family(ControlFamily::FounderAuthority.declaration())
    }

    fn issuer_rotation_key(&self, cell: &Cell, founder: Db, retry: &RetryId) -> Result<super::super::RegisterKey> {
        let digest = Sha256::new().chain_update(retry.principal.as_bytes()).chain_update(retry.key.as_bytes()).finalize();
        let digest = rtdb_value::ordered_hex::hex_bytes(&digest);
        self.issuer_rotation_receipts().key(cell.as_str(), &[&founder.to_string(), "issuer-rotation", &digest])
    }

    pub(crate) async fn issuer_rotation_progress(
        &self, cell: &Cell, founder: Db, order: &IssuerRotation,
    ) -> Result<Option<RotationProgress>> {
        let register = self.founders();
        let key = register.key(cell.as_str(), &[&founder.to_string()])?;
        // Read the live slot first. A CAS may displace a completed slot only after archiving it.
        if let Some(record) = register.read(&key).await? {
            record.value.verify(cell, founder)?;
            if let Some(slot) = &record.value.issuer_rotation
                && let Some(progress) = slot.retry(order)?
            {
                return Ok(Some(progress));
            }
        }
        let key = self.issuer_rotation_key(cell, founder, &order.retry)?;
        match self.issuer_rotation_receipts().read(&key).await? {
            None => Ok(None),
            Some(record) if matches!(record.value, RotationSlot::Complete { .. }) => {
                record.value.retry(order)?.map(Some).ok_or_else(|| unavailable("An archived rotation has another retry identity"))
            }
            Some(_) => Err(unavailable("An archived rotation is pending")),
        }
    }

    pub(crate) async fn reserve_issuer_rotation(
        &self, cell: &Cell, founder: Db, order: &IssuerRotation,
    ) -> Result<RotationProgress> {
        let register = self.founders();
        let key = register.key(cell.as_str(), &[&founder.to_string()])?;
        let mut observed: Option<FounderAuthority> = None;
        for _ in 0..DEFAULT_CAS_BUDGET {
            let record = register.read(&key).await?.ok_or_else(|| unavailable("The founder entry is unavailable"))?;
            if let Some(progress) = self.issuer_rotation_progress(cell, founder, order).await? {
                return Ok(progress);
            }
            let authority = record.value.verify(cell, founder)?;
            match &observed {
                None if authority.entry_revision() != order.expected_entry_revision => {
                    return Err(Anomaly::from_code(Kind::Conflict(ConflictKind::OptimisticConflict).code(),
                        "The founder entry no longer has the expected revision"));
                }
                Some(prior) => { authority.revision_floor().advances(prior.revision_floor())?; }
                None => {}
            }
            if !authority.term().is_some_and(|term| {
                term.database == *order.database.0.as_bytes() && term.writer_epoch == order.expected_writer_epoch
                    && term.revision == order.expected_issuer_revision
            }) {
                return Err(Anomaly::from_code(Kind::Conflict(ConflictKind::WriterEpochStale).code(),
                    "The requested database, writer epoch and issuer revision must own the founder term"));
            }
            if authority.entry_revision().get() == u64::MAX || order.expected_issuer_revision.get() == u64::MAX {
                return Err(unavailable("The founder entry or issuer revision is exhausted"));
            }
            if let Some(slot) = &record.value.issuer_rotation {
                let RotationSlot::Complete { order: previous, .. } = slot else {
                    return Err(Anomaly::from_code(crate::errors::RETRY_CONFLICT, "Another issuer rotation owns this handoff"));
                };
                let key = self.issuer_rotation_key(cell, founder, &previous.retry)?;
                let receipts = self.issuer_rotation_receipts();
                if matches!(receipts.create(&key, slot).await?, CasOutcome::Conflict)
                    && receipts.read(&key).await?.as_ref().map(|kept| &kept.value) != Some(slot)
                {
                    return Err(unavailable("The completed rotation has a conflicting archived receipt"));
                }
            }
            let next = SignedFounder { issuer_rotation: Some(RotationSlot::Pending(order.clone())), ..record.value };
            observed = Some(authority);
            if matches!(register.cas(&key, Some(&record.tag), &next).await?, CasOutcome::Applied(_)) {
                return Ok(RotationProgress::Pending);
            }
        }
        Err(unavailable("Unable to reserve the issuer rotation"))
    }

    /// Applies a logical Hot opening admitted by Control from the authenticated head register.
    pub(crate) async fn bind_issuer_epoch(
        &self, cell: &Cell, founder: Db, database: Db, writer_epoch: NonZeroU64,
        predecessor_end: Digest, control: &NodeIdentity,
    ) -> Result<()> {
        let register = self.founders();
        let key = register.key(cell.as_str(), &[&founder.to_string()])?;
        let mut observed: Option<FounderAuthority> = None;
        let outcome = register.cas_update(&key, DEFAULT_CAS_BUDGET, |signed| {
            let Some(signed) = signed else { return Ok(None); };
            let authority = signed.verify(cell, founder)?;
            if observed.as_ref().is_some_and(|prior| {
                authority.entry_revision() < prior.entry_revision()
                    || (authority.entry_revision() == prior.entry_revision() && authority != *prior)
            }) {
                return Err(unavailable("The founder entry regressed or equivocated during the handoff"));
            }
            let Some(departing) = authority.term().filter(|term| term.database == *database.0.as_bytes()) else { return Ok(None); };
            if departing.writer_epoch >= writer_epoch { return Ok(None); }

            let rotation = match &signed.issuer_rotation {
                Some(RotationSlot::Pending(order)) if order.database == database && order.expected_writer_epoch == departing.writer_epoch
                    && order.expected_issuer_revision == departing.revision => Some(order),
                Some(RotationSlot::Pending(_)) => return Err(unavailable("The pending rotation does not match the departing issuer")),
                Some(RotationSlot::Complete { .. }) | None => None,
            };
            let successor = match rotation {
                Some(order) => EscrowIssuerSuccessor::Rotate { writer_epoch, principal: order.principal },
                None => EscrowIssuerSuccessor::Rebind { writer_epoch },
            };
            let next = FounderEdit::BindEscrowIssuer { departing, successor, predecessor_end }.apply(&authority)?
                .ok_or_else(|| unavailable("The issuer handoff did not produce a successor term"))?;
            let mut replacement = signed.resign(&next, control)?;
            if let Some(order) = rotation {
                let bound = next.term().ok_or_else(|| unavailable("The rotated issuer term is absent"))?;
                replacement.issuer_rotation = Some(RotationSlot::Complete {
                    order: order.clone(), writer_epoch: bound.writer_epoch, issuer_revision: bound.revision,
                });
            }
            observed = Some(authority);
            Ok(Some(replacement))
        }).await?;
        match outcome {
            UpdateOutcome::Applied(_) | UpdateOutcome::Unchanged(_) => Ok(()),
            UpdateOutcome::Contended => Err(unavailable("Unable to settle the issuer handoff")),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use uuid::Uuid;

    async fn control() -> NodeIdentity {
        use rtdb_identity::{NodeSubject, PoolAddress, PoolRole, local::LocalAuthority};
        let authority = LocalAuthority::new(rtdb_effects::system::wall(), std::time::Duration::from_secs(60),
            rtdb_identity::UrnSubjectCodec::rtdb()).unwrap();
        let subject = NodeSubject {
            node: rtdb_value::names::NodeId::new(Uuid::new_v4()).unwrap(),
            scope: PoolAddress::new("cell-one", "control").unwrap(),
            role: PoolRole::Member,
        };
        NodeIdentity::obtain(&authority.caller(subject), authority.trust(), std::time::SystemTime::now()).await.unwrap()
    }

    #[tokio::test]
    async fn issuer_rotation_retries_survive_a_raise_rebind_and_later_rotation() {
        let records = ControlRecords::on(rtdb_store::register::RegisterStore::in_memory());
        let control = control().await;
        let cell = Cell::new("cell-one");
        let database = Db(Uuid::from_u128(17));
        let one = NonZeroU64::MIN;
        let two = NonZeroU64::new(2).unwrap();
        let three = NonZeroU64::new(3).unwrap();
        let four = NonZeroU64::new(4).unwrap();
        let five = NonZeroU64::new(5).unwrap();
        records.create_founder_authority(&cell, database, Some([1; 32]), &control).await.unwrap();
        let order = IssuerRotation {
            database, expected_writer_epoch: one, expected_issuer_revision: one, expected_entry_revision: one,
            principal: [2; 32], retry: RetryId::new("control", b"p9-rotation-one"),
        };
        let wrong = IssuerRotation { expected_entry_revision: two, ..order.clone() };
        assert!(records.reserve_issuer_rotation(&cell, database, &wrong).await.is_err());
        let wrong = IssuerRotation { expected_issuer_revision: two, ..order.clone() };
        assert!(records.reserve_issuer_rotation(&cell, database, &wrong).await.is_err());
        let wrong = IssuerRotation { expected_writer_epoch: two, ..order.clone() };
        assert!(records.reserve_issuer_rotation(&cell, database, &wrong).await.is_err());
        assert!(matches!(records.reserve_issuer_rotation(&cell, database, &order).await.unwrap(), RotationProgress::Pending));
        assert!(records.issuer_rotation_pending(&cell, database, one.get()).await.unwrap());
        records.edit_founder_authority(&cell, database, one, FounderEdit::RaiseStaleWorkBound(99), &control).await.unwrap();

        records.bind_issuer_epoch(&cell, database, database, one, [8; 32], &control).await.unwrap();
        let before = records.founder_authority(&cell, database).await.unwrap();
        assert_eq!(before.authority().term().unwrap().principal, [1; 32]);
        assert_eq!(before.authority().entry_revision(), two);

        let (first, retry) = tokio::join!(
            records.bind_issuer_epoch(&cell, database, database, three, [7; 32], &control),
            records.bind_issuer_epoch(&cell, database, database, three, [7; 32], &control),
        );
        first.unwrap();
        retry.unwrap();
        let rotated = records.founder_authority(&cell, database).await.unwrap();
        let term = rotated.authority().term().unwrap();
        assert_eq!(rotated.authority().stale_work_bound_micros(), Some(99));
        assert_eq!(rotated.authority().entry_revision(), three);
        assert_eq!((term.principal, term.writer_epoch, term.revision, term.predecessor_end), ([2; 32], three, two, Some([7; 32])));

        records.bind_issuer_epoch(&cell, database, database, four, [6; 32], &control).await.unwrap();
        let rebound = records.founder_authority(&cell, database).await.unwrap();
        assert_eq!(rebound.authority().term().unwrap().principal, [2; 32]);
        assert_eq!(rebound.authority().entry_revision(), four);
        let next = IssuerRotation {
            expected_writer_epoch: four, expected_issuer_revision: three, expected_entry_revision: four,
            principal: [3; 32], retry: RetryId::new("control", b"p9-rotation-two"), ..order.clone()
        };
        records.reserve_issuer_rotation(&cell, database, &next).await.unwrap();
        records.bind_issuer_epoch(&cell, database, database, five, [5; 32], &control).await.unwrap();
        let progress = records.issuer_rotation_progress(&cell, database, &order).await.unwrap().unwrap();
        assert!(matches!(progress, RotationProgress::Complete { writer_epoch, issuer_revision } if writer_epoch == three && issuer_revision == two));
        let changed = IssuerRotation { principal: [4; 32], ..order };
        assert!(records.issuer_rotation_progress(&cell, database, &changed).await.is_err());
    }
}

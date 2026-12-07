use rtdb_fold_persisted::meta::FoldMetaView;
use super::*;

#[derive(Clone)]
pub struct ManagedAppointment {
    point: Point,
    scope: FundedAppointmentScope,
    namespace: [u8; 32],
    expires_at: Timestamp,
}

impl ManagedAppointment {
    pub fn new(point: Point, scope: FundedAppointmentScope, namespace: [u8; 32], expires_at: Timestamp) -> Result<Self> {
        if point.table == scope.receipt.table || namespace == [0; 32] { return Err(denied()); }
        Ok(Self { point, scope, namespace, expires_at })
    }

    pub fn fence(&self) -> &Fence { &self.scope.fence }

    pub fn namespace(&self) -> [u8; 32] { self.namespace }

    pub fn expires_at(&self) -> Timestamp { self.expires_at }

    pub fn claim_binding(&self) -> Result<[u8; 32]> {
        self.scope.read_authority().assignment_binding()?.ok_or_else(denied)
    }

    /// The keys [`Self::check_current`] reads: the point row and the fence and writer receipts.
    pub fn read_keys(&self, lineage_keys: &rtdb_keys::lineage::LineageKeys) -> BTreeSet<ReadKey> {
        let mut keys = BTreeSet::from([db_writer::point(lineage_keys, &self.point.table, &self.point.id)]);
        for applied in [&self.scope.fence.applied, &self.scope.writer] {
            keys.insert(db_writer::ReceiptRow::read_key(Some(applied.namespace), &applied.key));
            if let Ok(basis) = Basis::from_bytes(&applied.basis) {
                keys.insert(ReadKey::BatchTime { pos: basis.position() });
            }
        }
        keys
    }

    pub fn check_current(&self, state: &TransactState, set: &ReadSet, now: Timestamp) -> Result<Lookup<()>> {
        if now >= self.expires_at || state.head().meta.has_visibility_history() { return Err(denied()); }
        at_head(state, set, |view| Assignment(&self.point).check_current(view, now, &self.scope.read_authority()))
    }

    pub fn check_key(&self, key: &[u8]) -> Result<()> {
        if key != self.scope.key.as_slice() { return Err(denied()); }
        Ok(())
    }

    pub fn check_request(&self, state: &TransactState, tx: &Transact, command: AppointmentCommand) -> Result<()> {
        self.check_key(&tx.key)?;
        tx.check_appointment_shape(command)?;
        let receipt = &self.scope.receipt;
        tx.check_appointment_address(receipt)?;
        match command {
            AppointmentCommand::Prepare { intent, .. } | AppointmentCommand::Consume { intent, .. }
                if intent != self.scope.intent_sha256 => return Err(denied()),
            _ => {}
        }
        if !matches!(command, AppointmentCommand::Prepare { .. }) {
            let head = state.head();
            Assignment(&self.point)
                .check_write(&head.meta, &head.snapshot.addresses(), tx, false)?;
        }
        for op in tx.ops.iter().chain(&tx.otherwise) {
            let within_receipt_scope = match op {
                Op::Put { table, rows, .. } if *table == receipt.table => rows.iter().all(|row| row.id == receipt.id),
                Op::Delete { table, .. } | Op::DeletePlaced { table, .. } if *table == receipt.table => false,
                _ => true,
            };
            if !within_receipt_scope { return Err(denied()); }
        }
        Ok(())
    }

    pub fn status(&self, state: &TransactState, set: &ReadSet, key: &[u8]) -> Result<Lookup<Receipt>> {
        self.check_key(key)?;
        let Lookup::Found(receipt) = state.tx_status(set, key, Some(self.namespace))? else {
            return Ok(Lookup::NeedReads(BTreeSet::from([TransactState::receipt_read_key(key, Some(self.namespace))])));
        };
        let offer = receipt.decision_clock.filter(|offer| offer.is_appointment() && offer.belongs_to(self.namespace))
            .ok_or_else(unknown_receipt)?;
        offer.check_managed_appointment(&self.scope)?;
        Ok(Lookup::Found(receipt))
    }
}

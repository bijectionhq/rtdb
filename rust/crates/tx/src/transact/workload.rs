use rtdb_fold_persisted::meta::FoldMetaView;
use super::*;
use super::state::View;
use rtdb_fold_persisted::meta::Addresses;
use crate::transaction_api::workload::{Applied, Authority, Evidence, Family, Fence, FundedAppointmentScope, Placement, Point, Predecessor, PredecessorEvidence, Previous, Writer, denied};
#[cfg(test)]
use crate::transaction_api::workload::LineProvision;

mod appointment;
pub use appointment::ManagedAppointment;

#[derive(Clone, Copy)]
struct Commitment {
    family: Family,
    digest: [u8; 32],
}

#[derive(Clone, Serialize, Deserialize)]
pub struct Request {
    pub point: Point,
    pub namespace: [u8; 32],
    pub expires_at: Timestamp,
    pub operation: Operation,
}

#[derive(Clone, Serialize, Deserialize)]
pub enum Operation {
    Submit {
        key: Vec<u8>,
        authority: Authority,
        transaction: Option<Transact>,
        digest: [u8; 32],
    },
    Settle {
        key: Vec<u8>,
        family: Family,
        digest: [u8; 32],
    },
    Status {
        key: Vec<u8>,
        family: Family,
    },
    Observe(Fence),
    ReadRoot {
        fence: Fence,
        writer: Applied,
    },
    ReadCustody {
        fence: Fence,
        writer: Applied,
        groups: Vec<[u8; 16]>,
    },
    Predecessor(Predecessor),
}

#[derive(Clone, Serialize, Deserialize)]
pub enum Reply {
    Receipt(Receipt),
    Placement(Evidence),
    Predecessor(Box<PredecessorEvidence>),
    ReadCut(Cut),
}

pub struct Admission {
    pub namespace: [u8; 32],
    ordering: Ordering,
    commitment: Commitment,
}

enum Ordering {
    Timed(Timestamp),
    Settle,
}

pub enum Prepared {
    Answer(Reply),
    Append {
        transaction: Transact,
        admission: Admission,
    },
}

/// Runs `check` at the durable head through `set`, or names what `set` lacks.
fn at_head<T>(state: &TransactState, set: &ReadSet, check: impl FnOnce(&View<'_>) -> Result<T>) -> Result<Lookup<T>> {
    let reads = db_writer::Reads::new(set, state.head());
    let view = View { head: state.head(), cut: state.cut(), reads: &reads, settlement: state.settlement() };
    let result = check(&view);
    let misses = reads.misses();
    if !misses.is_empty() { return Ok(Lookup::NeedReads(misses)); }
    result.map(Lookup::Found)
}

impl Request {
    /// The first-round reads of [`Self::prepare`]: the point's row and the receipts its evidence names.
    pub fn read_keys(&self, lineage_keys: &rtdb_keys::lineage::LineageKeys) -> BTreeSet<ReadKey> {
        let mut keys = BTreeSet::from([db_writer::point(lineage_keys, &self.point.table, &self.point.id), placement_marker_key()]);
        let mut evidence = Vec::new();
        match &self.operation {
            Operation::Status { key, .. } | Operation::Settle { key, .. } | Operation::Submit { key, .. } => {
                keys.insert(db_writer::ReceiptRow::read_key(Some(self.namespace), key));
            }
            Operation::Observe(fence) => evidence.push(&fence.applied),
            Operation::ReadRoot { fence, writer } | Operation::ReadCustody { fence, writer, .. } => {
                evidence.extend([&fence.applied, writer]);
            }
            Operation::Predecessor(predecessor) => {
                evidence.extend([&predecessor.fence.applied, &predecessor.writer, &predecessor.close]);
            }
        }
        for applied in evidence {
            keys.insert(db_writer::ReceiptRow::read_key(Some(applied.namespace), &applied.key));
            if let Ok(basis) = Basis::from_bytes(&applied.basis) {
                keys.insert(ReadKey::BatchTime { pos: basis.position() });
            }
        }
        keys
    }

    pub fn prepare(&self, state: &TransactState, set: &ReadSet, now: Timestamp) -> Result<Lookup<Prepared>> {
        at_head(state, set, |view| self.prepare_at(view, now))
    }

    fn prepare_at(&self, state: &View<'_>, now: Timestamp) -> Result<Prepared> {
        self.check_expiry(now)?;
        match &self.operation {
            Operation::Status { key, family } => {
                let stored = workload_receipt(state, self.namespace, key)?;
                if stored.workload != Some(*family) {
                    return Err(super::unknown_receipt());
                }
                Ok(Prepared::Answer(Reply::Receipt(replay(&stored.receipt))))
            }
            Operation::ReadRoot { fence, writer } => {
                let authority = Authority::ReadRoot {
                    fence: fence.clone(),
                    writer: writer.clone(),
                };
                if !authority.valid(state.cut.basis.database_id()) {
                    return Err(denied());
                }
                Assignment(&self.point).check_current(state, now, &authority)?;
                Ok(Prepared::Answer(Reply::ReadCut(state.cut)))
            }
            Operation::ReadCustody {
                fence,
                writer,
                groups,
            } => {
                let authority = Authority::ReadCustody {
                    fence: fence.clone(),
                    writer: writer.clone(),
                    groups: groups.clone(),
                };
                if !authority.valid(state.cut.basis.database_id()) {
                    return Err(denied());
                }
                Assignment(&self.point).check_current(state, now, &authority)?;
                for group in groups {
                    if !state.meta().custody_group_live(*group)? {
                        return Err(stale());
                    }
                }
                Ok(Prepared::Answer(Reply::ReadCut(state.cut)))
            }
            Operation::Observe(fence) => {
                let evidence = Assignment(&self.point).fence(state, fence, now)?;
                Ok(Prepared::Answer(Reply::Placement(evidence)))
            }
            Operation::Predecessor(predecessor) => {
                let evidence = Assignment(&self.point).predecessor(state, predecessor, now)?;
                Ok(Prepared::Answer(Reply::Predecessor(Box::new(evidence))))
            }
            Operation::Settle {
                key,
                family,
                digest,
            } => self.prepare_settlement(state, key, *family, *digest),
            Operation::Submit {
                key,
                authority,
                transaction,
                digest,
            } => {
                if matches!(authority, Authority::ProvisionBranch { .. } | Authority::OriginalFamilyWrite { .. }) {
                    return Err(branches_retired());
                }
                if !authority.valid(state.cut.basis.database_id())
                    || matches!(authority, Authority::CloseWriter { closure, .. } | Authority::CloseWriterGuarded { closure, .. }
                        | Authority::CloseEmptyAssignment { closure, .. }
                        if key.as_slice() != closure.as_slice())
                {
                    return Err(denied());
                }
                if matches!(authority, Authority::CustodyWrite { request_digest, .. }
                    | Authority::OriginalFamilyWrite { request_digest, .. }
                    | Authority::ProvisionBranch { request_digest, .. }
                    | Authority::CloseWriterGuarded { request_digest, .. } if request_digest != digest)
                {
                    return Err(denied());
                }
                let commitment = Commitment {
                    family: authority.family().ok_or_else(denied)?,
                    digest: *digest,
                };
                if let Some(receipt) = recover_workload(state, self.namespace, key, commitment)? {
                    return Ok(Prepared::Answer(Reply::Receipt(receipt)));
                }
                let transaction =
                    Assignment(&self.point)
                        .transaction(state, now, key, authority, transaction.as_ref())?;
                let cutoff = transaction
                    .window
                    .before
                    .map_or(self.expires_at, |before| before.min(self.expires_at));
                Ok(Prepared::Append {
                    transaction,
                    admission: Admission {
                        namespace: self.namespace,
                        ordering: Ordering::Timed(cutoff),
                        commitment,
                    },
                })
            }
        }
    }

    fn prepare_settlement(
        &self,
        state: &View<'_>,
        key: &[u8],
        family: Family,
        digest: [u8; 32],
    ) -> Result<Prepared> {
        if family == Family::OriginalFamilyWrite {
            return Err(denied());
        }
        let commitment = Commitment { family, digest };
        if let Some(receipt) = recover_workload(state, self.namespace, key, commitment)? {
            return Ok(Prepared::Answer(Reply::Receipt(receipt)));
        }
        Ok(Prepared::Append {
            transaction: empty_transaction(key.to_vec()),
            admission: Admission {
                namespace: self.namespace,
                ordering: Ordering::Settle,
                commitment,
            },
        })
    }

    pub fn check_expiry(&self, now: Timestamp) -> Result<()> {
        if now >= self.expires_at {
            return Err(denied());
        }
        Ok(())
    }

    /// Before the terminal record: the effect is still current, and a guarded close's guards hold.
    pub fn check_terminal(
        &self, state: &TransactState, set: &ReadSet, now: Timestamp, claims: &dyn ClaimVerifier,
    ) -> Result<Lookup<()>> {
        at_head(state, set, |view| {
            self.check_effect_at(view, now)?;
            if let Operation::Submit {
                authority: Authority::CloseWriterGuarded { .. },
                transaction: Some(transaction),
                ..
            } = &self.operation
            {
                for guard in &transaction.requires {
                    if !guard.evaluate(view, now.max(view.cut.system_time), claims)? {
                        return Err(stale());
                    }
                }
            }
            Ok(())
        })
    }

    pub fn check_effect(&self, state: &TransactState, set: &ReadSet, now: Timestamp) -> Result<Lookup<()>> {
        at_head(state, set, |view| self.check_effect_at(view, now))
    }

    fn check_effect_at(&self, view: &View<'_>, now: Timestamp) -> Result<()> {
        self.check_expiry(now)?;
        let Operation::Submit { authority, .. } = &self.operation else {
            return Err(denied());
        };
        if matches!(authority, Authority::ProvisionBranch { .. } | Authority::OriginalFamilyWrite { .. }) {
            return Err(branches_retired());
        }
        Assignment(&self.point).check_current(view, now, authority)
    }
}

struct Assignment<'a>(&'a Point);

impl Assignment<'_> {
    fn transaction(
        &self,
        state: &View<'_>,
        now: Timestamp,
        key: &[u8],
        authority: &Authority,
        transaction: Option<&Transact>,
    ) -> Result<Transact> {
        self.check_current(state, now, authority)?;
        let mut control = match (authority, transaction) {
            (Authority::CloseWriterGuarded { .. }, Some(guarded)) => {
                if guarded.key != key
                    || guarded.requires.is_empty()
                    || !guarded.guards.is_empty()
                    || !guarded.ops.is_empty()
                    || !guarded.otherwise.is_empty()
                    || guarded.custody_request_digest.is_some()
                    || guarded.requires.iter().any(|guard| {
                        guard.after()
                            || match guard {
                                Guard::Version { .. } | Guard::CountAtMost { .. } => false,
                                Guard::Unwritten { .. } | Guard::RetainedStoreBasis { .. }
                                | Guard::StoreWriter { .. } | Guard::SetStoreWriter { .. } | Guard::HandoffStoreWriter { .. } | Guard::ClaimStoreWriter { .. }
                                | Guard::StoreWriterGeneration { .. } => true,
                                Guard::Unchanged(_) => false,
                            }
                    })
                {
                    return Err(denied());
                }
                guarded.clone()
            }
            (Authority::CloseWriterGuarded { .. }, None) => return Err(denied()),
            _ => empty_transaction(key.to_vec()),
        };
        let (placement, fence_basis, writer, retirement) = match authority {
            Authority::AdvancePlacement { previous, next, .. } => {
                let retirement = match previous {
                    Previous::Closed { predecessor } => {
                        Some(Basis::from_bytes(&predecessor.close.basis)?)
                    }
                    Previous::Vacant { fence } => {
                        self.fence(state, fence, now)?.predecessor_retirement_basis
                    }
                    Previous::Empty => None,
                };
                (next.clone(), Cell::TxBasis, String::new(), retirement)
            }
            Authority::ClaimWriter { fence } => {
                let evidence = self.fence(state, fence, now)?;
                (
                    fence.placement.clone(),
                    binary_cell(fence.applied.basis),
                    hex(key),
                    evidence.predecessor_retirement_basis,
                )
            }
            Authority::CloseWriter { fence, closure, .. }
            | Authority::CloseWriterGuarded { fence, closure, .. } => {
                let evidence = self.fence(state, fence, now)?;
                (
                    fence.placement.clone(),
                    binary_cell(fence.applied.basis),
                    format!("closed:{}", hex(closure)),
                    evidence.predecessor_retirement_basis,
                )
            }
            Authority::CloseEmptyAssignment {
                fence,
                vacant_epoch,
                ..
            } => {
                let retirement = self.fence(state, fence, now)?.predecessor_retirement_basis;
                (
                    Placement {
                        epoch: *vacant_epoch,
                        assignment: None,
                    },
                    Cell::TxBasis,
                    String::new(),
                    retirement,
                )
            }
            Authority::Write { .. } | Authority::CustodyWrite { .. } => {
                let transaction = transaction.filter(|tx| tx.key == key).ok_or_else(denied)?;
                self.check_write(
                    state.meta(),
                    &state.head.snapshot.addresses(),
                    transaction,
                    matches!(authority, Authority::CustodyWrite { .. }),
                )?;
                return Ok(transaction.clone());
            }
            Authority::ProvisionBranch { .. } | Authority::OriginalFamilyWrite { .. } => return Err(branches_retired()),
            _ => return Err(denied()),
        };
        if transaction.is_some() && !matches!(authority, Authority::CloseWriterGuarded { .. }) {
            return Err(denied());
        }
        self.write_placement(&mut control, state.cut.basis.database_id(), &placement, fence_basis, writer, retirement)?;
        Ok(control)
    }

    fn write_placement(&self, control: &mut Transact, database_id: [u8; 16], placement: &Placement,
        fence_basis: Cell, writer: String, retirement: Option<Basis>,
    ) -> Result<()> {
        let mut cells = StructFields::from_iter([
            ("database_id".into(), binary_cell(database_id)),
            ("kind".into(), text_cell("hosted".into())),
            (
                "placement_epoch".into(),
                text_cell(format!("{:020}", placement.epoch)),
            ),
            (
                "placement_assignment".into(),
                Cell::Value(Value::Binary(
                    placement
                        .assignment
                        .as_ref()
                        .map_or_else(Vec::new, |a| a.assignment_id.to_vec()),
                )),
            ),
            (
                "placement_writer".into(),
                text_cell(
                    placement
                        .assignment
                        .as_ref()
                        .map_or_else(String::new, |a| a.db_writer.clone()),
                ),
            ),
            ("placement_fence_basis".into(), fence_basis),
            ("writer".into(), text_cell(writer)),
        ]);
        if let Some(retirement) = retirement {
            cells.insert(
                "predecessor_retirement_basis".into(),
                binary_cell(retirement.to_bytes()),
            );
        }
        let valid = ValidTime::new(
            ValidTimeBound::Instant(self.0.valid_at),
            ValidTimeBound::Instant(Timestamp::MAX),
        )?;
        let row = Row {
            id: self.0.id.clone(),
            valid: Some(valid),
            cells,
            custody_group: None,
            protected_columns: Vec::new(),
            custody_payload: None,
        };
        control.ops.push(Op::Put {
            table: self.0.table.clone(),
            rows: vec![row],
            if_absent: false,
        });
        Ok(())
    }

    fn check_write(&self, index: &FoldMeta, addresses: &Addresses<'_>, request: &Transact, custody: bool) -> Result<()> {
        if request.ops.is_empty() && request.otherwise.is_empty()
            || request.uses_custody() != custody
            || request.custody_request_digest.is_some()
            || index.has_visibility_history()
        {
            return Err(denied());
        }
        if request
            .guards
            .iter()
            .chain(&request.requires)
            .any(|guard| match guard {
                Guard::Version { table, id, .. } => !custody && index.has_custody_address(table, id, addresses),
                Guard::CountAtMost { range, .. } => !custody && index.has_custody_relation(&range.table, addresses),
                Guard::Unwritten { .. } | Guard::RetainedStoreBasis { .. }
                | Guard::StoreWriter { .. } | Guard::SetStoreWriter { .. } | Guard::HandoffStoreWriter { .. } | Guard::ClaimStoreWriter { .. }
                | Guard::StoreWriterGeneration { .. } => true,
                Guard::Unchanged(_) => false,
            })
        {
            return Err(denied());
        }
        let mut placements = BTreeMap::<&TableRef, BTreeSet<&EntityId>>::new();
        for op in request.ops.iter().chain(&request.otherwise) {
            if let Op::PlaceCustodyRow { table, row, .. } = op {
                placements.entry(table).or_default().insert(&row.id);
            }
        }
        let protected = |table: &TableRef, id: &EntityId| {
            index.has_custody_address(table, id, addresses)
                || placements.get(table).is_some_and(|ids| ids.contains(id))
        };
        for op in request.ops.iter().chain(&request.otherwise) {
            match op {
                Op::Put { table, rows, .. }
                    if *table != self.0.table
                    && rows.iter().all(|row| {
                        row.custody_group.is_none()
                            && row.custody_payload.is_none()
                            && row.protected_columns.is_empty()
                            && !protected(table, &row.id)
                    }) => {}
                Op::Delete { table, ids, .. }
                    if *table != self.0.table
                    && ids.iter().all(|id| !protected(table, id)) => {}
                Op::DeletePlaced { table, rows, .. }
                    if *table != self.0.table
                    && rows.iter().all(|row| !protected(table, &row.id)) => {}
                Op::CreateCustodyGroup { group } if custody && *group != [0; 16] => {}
                Op::ReserveCustodyPlacement { group, reservation }
                    if custody
                        && *group != [0; 16]
                        && reservation.target.table != self.0.table => {}
                Op::PlaceCustodyRow { table, row, placement }
                    if custody
                    && *table != self.0.table
                    && row.custody_group.is_some_and(|group| group != [0; 16])
                    && !row.protected_columns.is_empty()
                    && row.custody_payload.is_none()
                    && placement.commitments.is_none() => {}
                Op::Declare { table, change }
                    if *table != self.0.table
                        && !matches!(
                            change,
                            Declaration::Drop
                                | Declaration::Visibility(_)
                                | Declaration::SingleLabelPerTx
                        )
                        && (!matches!(change, Declaration::Ttl(_))
                            || !index.has_custody_relation(table, addresses)) => {}
                _ => return Err(denied()),
            }
        }
        Ok(())
    }

    fn check_current(
        &self,
        state: &View<'_>,
        now: Timestamp,
        authority: &Authority,
    ) -> Result<()> {
        let now = now.max(state.cut.system_time);
        if now < self.0.valid_at {
            return Err(stale());
        }
        let expected = match authority {
            Authority::AdvancePlacement { previous, .. } => match previous {
                Previous::Empty => {
                    if state.reads.history(&self.0.table, &self.0.id)?.is_empty()
                        && state.meta().definition(&self.0.table, state.cut.basis).is_none_or(|table| {
                            table.ttl_micros.is_none()
                                && table.visibility.is_none()
                                && !table.dropped
                        })
                        && !has_applied_workload_placement(state)?
                    {
                        return Ok(());
                    }
                    return Err(stale());
                }
                Previous::Vacant { fence } => self.fence(state, fence, now)?.applied,
                Previous::Closed { predecessor } => {
                    self.predecessor(state, predecessor, now)?.close.applied
                }
            },
            Authority::ClaimWriter { fence } | Authority::CloseEmptyAssignment { fence, .. } => {
                self.fence(state, fence, now)?.applied
            }
            Authority::ReadRoot { fence, writer }
            | Authority::ReadCustody { fence, writer, .. }
            | Authority::Write { fence, writer }
            | Authority::CustodyWrite { fence, writer, .. }
            | Authority::CloseWriter { fence, writer, .. }
            | Authority::CloseWriterGuarded { fence, writer, .. } => {
                self.fence(state, fence, now)?;
                self.writer(state, fence, writer, now)?.applied
            }
            _ => return Err(denied()),
        };
        let fence = CustodyWriterFence {
            table: self.0.table.clone(),
            id: self.0.id.clone(),
            valid_at: self.0.valid_at,
            written: Basis::from_bytes(&expected.basis)?,
        };
        if super::custody_release::check_writer_fence(&fence, state, now)? {
            Ok(())
        } else {
            Err(stale())
        }
    }

    fn fence(&self, state: &View<'_>, fence: &Fence, now: Timestamp) -> Result<Evidence> {
        self.evidence(
            state,
            &fence.applied,
            fence,
            Family::AdvancePlacement,
            String::new(),
            now,
        )
    }

    fn writer(
        &self,
        state: &View<'_>,
        fence: &Fence,
        writer: &Applied,
        now: Timestamp,
    ) -> Result<Evidence> {
        if Basis::from_bytes(&writer.basis)? <= Basis::from_bytes(&fence.applied.basis)? {
            return Err(stale());
        }
        self.evidence(
            state,
            writer,
            fence,
            Family::ClaimWriter,
            hex(&writer.key),
            now,
        )
    }

    fn predecessor(
        &self,
        state: &View<'_>,
        predecessor: &Predecessor,
        now: Timestamp,
    ) -> Result<PredecessorEvidence> {
        let Predecessor {
            fence,
            writer,
            close,
            closure,
        } = predecessor;
        if close.key.as_slice() != closure.as_slice()
            || Basis::from_bytes(&close.basis)? <= Basis::from_bytes(&writer.basis)?
        {
            return Err(stale());
        }
        let fence_evidence = self.fence(state, fence, now)?;
        let writer_evidence = self.writer(state, fence, writer, now)?;
        let close_evidence = self.evidence(
            state,
            close,
            fence,
            Family::CloseWriter,
            format!("closed:{}", hex(closure)),
            now,
        )?;
        Ok(PredecessorEvidence {
            fence: fence_evidence,
            writer: writer_evidence,
            close: close_evidence,
        })
    }

    fn evidence(
        &self,
        state: &View<'_>,
        applied: &Applied,
        fence: &Fence,
        family: Family,
        writer: String,
        now: Timestamp,
    ) -> Result<Evidence> {
        let stored = workload_receipt(state, applied.namespace, &applied.key)?;
        let receipt = &stored.receipt;
        let basis = Basis::from_bytes(&applied.basis)?;
        let expected_family = stored.workload == Some(family)
            || family == Family::AdvancePlacement
                && fence.placement.assignment.is_none()
                && stored.workload == Some(Family::CloseEmptyAssignment);
        if !expected_family
            || receipt.basis != basis
            || receipt.system_time != Timestamp(applied.system_time_micros)
            || !matches!(receipt.outcome, Outcome::Then)
        {
            return Err(stale());
        }
        let cut = state.exact(basis)?;
        if cut.system_time != receipt.system_time {
            return Err(stale());
        }
        let history = state.reads.history(&self.0.table, &self.0.id)?.into_iter()
            .filter(|version| version.system_from <= cut.system_time).collect::<Vec<_>>();
        let row_at = |valid_at| {
            db_writer::visible(&history, valid_at)
                .filter(|version| version.written() == Some(basis) && version.system_from == receipt.system_time)
                .and_then(|version| version.cells.clone())
                .ok_or_else(stale)
        };
        let row = row_at(self.0.valid_at)?;
        if row_at(receipt.system_time)? != row {
            return Err(stale());
        }
        let text = |column| match row.get(column) {
            Some(Value::Utf8(value)) => Some(value.as_str()),
            _ => None,
        };
        let binary = |column| match row.get(column) {
            Some(Value::Binary(value)) => Some(value.as_slice()),
            _ => None,
        };
        let assignment = fence.placement.assignment.as_ref();
        if text("kind") != Some("hosted")
            || text("placement_epoch") != Some(format!("{:020}", fence.placement.epoch).as_str())
            || text("placement_writer") != Some(assignment.map_or("", |a| a.db_writer.as_str()))
            || text("writer") != Some(writer.as_str())
            || binary("database_id") != Some(basis.database_id().as_slice())
            || binary("placement_assignment")
                != Some(assignment.map_or(&[][..], |a| a.assignment_id.as_slice()))
            || binary("placement_fence_basis") != Some(fence.applied.basis.as_slice())
        {
            return Err(stale());
        }
        let predecessor_retirement_basis = binary("predecessor_retirement_basis")
            .map(Basis::from_bytes)
            .transpose()?;
        Ok(Evidence {
            applied: applied.clone(),
            placement: fence.placement.clone(),
            writer,
            predecessor_retirement_basis,
        })
    }
}

fn workload_receipt(view: &View<'_>, namespace: [u8; 32], key: &[u8]) -> Result<StoredReceipt> {
    receipts::find_receipt(view.reads, key, Some(namespace))?.ok_or_else(unknown_receipt)
}

fn recover_workload(view: &View<'_>, namespace: [u8; 32], key: &[u8], commitment: Commitment) -> Result<Option<Receipt>> {
    let Some(stored) = receipts::find_receipt(view.reads, key, Some(namespace))? else {
        return Ok(None);
    };
    stored.require_comparable_body()?;
    if stored.workload != Some(commitment.family) || !stored.matches_workload_digest(commitment.digest) {
        return Err(conflicting_key());
    }
    Ok(Some(replay(&stored.receipt)))
}

/// The `rtdb$receipts` marker an applied placement advance writes: the database has had a
/// managed placement, so an `Empty` predecessor no longer describes it.
const PLACEMENT_MARKER_NAMESPACE: [u8; 32] = *b"rtdb/v1/workload-placement\0\0\0\0\0\0";
const PLACEMENT_MARKER_KEY: &[u8] = b"applied-placement";

fn placement_marker_key() -> ReadKey {
    db_writer::ReceiptRow::read_key(Some(PLACEMENT_MARKER_NAMESPACE), PLACEMENT_MARKER_KEY)
}

pub(super) fn placement_marker() -> Effect {
    let row = db_writer::ReceiptRow {
        namespace: Some(PLACEMENT_MARKER_NAMESPACE), key: PLACEMENT_MARKER_KEY.to_vec(), encoded: Vec::new(), anchor: rtdb_value::id::Place::Home,
    };
    Effect::Put { table: receipts_table(), valid: Interval::ALL, cells: row.cells() }
}

fn has_applied_workload_placement(view: &View<'_>) -> Result<bool> {
    Ok(view.reads.receipt(Some(PLACEMENT_MARKER_NAMESPACE), PLACEMENT_MARKER_KEY)?.is_some())
}

impl Admission {
    pub fn cutoff(&self) -> Option<Timestamp> {
        match self.ordering {
            Ordering::Timed(until) => Some(until),
            Ordering::Settle => None,
        }
    }

    pub fn family(&self) -> Family {
        self.commitment.family
    }

    pub(super) fn authorization_digest(&self) -> [u8; 32] {
        self.commitment.digest
    }

    pub(super) fn settlement(&self) -> Option<Outcome> {
        matches!(self.ordering, Ordering::Settle).then(|| Outcome::Refused {
            error: Anomaly::new(
                AnomalyCategory::Conflict,
                "rtdb/managed-workload-attempt-settled",
                "Settlement closed the original attempt before it applied",
            ),
        })
    }
}

fn empty_transaction(key: Vec<u8>) -> Transact {
    Transact {
        key,
        require: Vec::new(),
        window: Window::default(),
        guards: Vec::new(),
        ops: Vec::new(),
        otherwise: Vec::new(),
        requires: Vec::new(),
        custody_request_digest: None,
        request_memory: None, anchor: Default::default(),
    }
}

fn binary_cell<const N: usize>(value: [u8; N]) -> Cell {
    Cell::Value(Value::Binary(value.to_vec()))
}
fn text_cell(value: String) -> Cell {
    Cell::Value(Value::Utf8(value))
}

fn hex(bytes: &[u8]) -> String {
    use std::fmt::Write;
    let mut result = String::with_capacity(bytes.len() * 2);
    for byte in bytes {
        write!(result, "{byte:02x}").expect("writing a String cannot fail");
    }
    result
}

fn stale() -> Anomaly {
    Anomaly::new(
        AnomalyCategory::Conflict,
        "rtdb/managed-workload-fence",
        "The exact managed placement or writer evidence does not match the Original",
    )
}

#[cfg(test)]
mod tests;

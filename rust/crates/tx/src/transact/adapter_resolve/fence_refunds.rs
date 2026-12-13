//! Fold the exact external blocks that permanent fence edits end into the same selected writes.

use super::*;
use rtdb_fold_persisted::history::FenceEdits;
use rtdb_typed::{bound, escrow, fence::{FenceRegister, FenceUpper, FenceWrite}};
use rtdb_value::index_key::{prefix_range, successor};

type EndedBlocks = BTreeMap<[u8; 32], BTreeMap<escrow::BlockKey, Vec<u8>>>;

/// Opens the exact charge from an already authorized, committed predecessor.
pub async fn recover_charge(
    head: &rtdb_fold_persisted::head::HeadState, buffers: &std::sync::Arc<rtdb_unit_store::cache::BufferPool>,
    request: &escrow::ChargeRecovery, retention: std::time::Duration,
) -> Result<std::result::Result<escrow::RecoveredCharge, escrow::Refusal>> {
    use rtdb_fold_persisted::persisted::{prefetch, read_admission};
    use rtdb_format::log_record::shard::ShardId;

    let cut = head.cut();
    let incarnation = head.meta.fence_incarnation();
    let unknown = || Ok(Err(escrow::Refusal::ReceiptUnknown));
    if request.fence_end.basis.database_id() != cut.basis.database_id()
        || request.fence_end.basis.position() > cut.basis.position()
        || request.charge.original_incarnation.database != incarnation.database
        || request.charge.original_claim.fence.namespace.0 != request.account.issuer
    {
        return unknown();
    }
    let key = request.bound.bound_key();
    let table = bound::bounds_table();
    let table_ref = table.table.table_ref();
    let parent_key = key.parent_key();
    let cell = crate::typed::placer::declared_cell(head, &table_ref, &parent_key);
    if head.meta.shard_placement().owner(cell).shard != ShardId::HOME
        || head.catalog().pending_merges().values().any(|moved| moved.holds(cell))
    {
        return unknown();
    }
    let index = head.snapshot();
    let read = typed_point(index.lineage_keys(), index.placement(&table_ref), &table_ref, &parent_key);
    let mut admission = read_admission(1 << 20)?;
    let fence_end = request.fence_end.basis.position();
    let keys = BTreeSet::from([read, ReadKey::CutTime { pos: fence_end }]);
    let held = prefetch(head, buffers, &keys, cut, &mut admission).await?;
    if held.cut_time(fence_end)? != Some(request.fence_end.system_time) {
        return unknown();
    }
    let reads = super::super::db_writer::Reads::new(&held, head);
    let view = View { head, cut, reads: &reads };
    let row = entity_rows(&view, &Defined::fresh(table), &parent_key)?.into_iter()
        .find(|row| row.valid.contains(cut.system_time.0));
    let accounts = match row {
        Some(row) if bound::read_parent_key(&row).as_ref() == Some(&key) => {
            bound::read_parent(&row).ok_or_else(invalid_record)?.external
        }
        None => Default::default(),
        Some(_) => return Err(invalid_record()),
    };
    let retention = i64::try_from(retention.as_micros()).unwrap_or(i64::MAX);
    let retry_floor = head.meta.witnessed_lo()
        .map_or(Timestamp::MAX, |lo| Timestamp(lo.0.saturating_sub(retention)));
    let reader = escrow::ChargeStateRead { accounts: &accounts, fences: head.meta.fence_floors(), incarnation, cut, retry_floor };
    Ok(reader.recover(&request.block(), request.charge.reservation, request.fence_end, request.possible_since))
}

pub(super) fn redeem_is_terminal(
    view: &View<'_>, submit: &adapter::Submit, premises: &super::super::FencePremises,
) -> Result<bool> {
    let Some(order) = submit.external_escrow() else { return Ok(false); };
    let movement = order.movement();
    let escrow::Action::Redeem { fence, .. } = movement.request.action else { return Ok(false); };
    let Some(owner) = movement.selected_owner(&premises.claims, premises.expected_incarnation) else { return Ok(false); };
    let register = view.meta().fence_floors();
    if register.enrollment(fence.namespace, fence.key.lineage.ledger).is_none_or(|tag| tag.lineage == fence.key.lineage) {
        return Ok(false);
    }
    let key = bound::fence_block_key(&movement.key_for_owner(owner));
    let defined = Defined::fresh(bound::fence_blocks_table());
    let rows = entity_rows(view, &defined, &key)?;
    Ok(!rows.iter().any(|row| row.valid.contains(view.cut.system_time.0)))
}

fn affected_ranges(edits: &FenceEdits, before: &FenceRegister, after: &FenceRegister) -> BTreeSet<KeyRange> {
    let namespace = edits.namespace();
    let prefix = |suffix: &[u8]| bound::fence_block_prefix(namespace, suffix);
    let mut ranges: BTreeSet<_> = edits.operations().iter().filter_map(|operation| match operation {
        FenceWrite::Raise { key, .. } => Some(prefix_range(prefix(&key.bytes()))),
        FenceWrite::Seal { span, .. } => Some((prefix(&span.from().bytes()), match span.upper() {
            FenceUpper::To(to) => prefix(&to.bytes()),
            FenceUpper::IdEnd => successor(&prefix(&span.from().ledger.0)),
        })),
        FenceWrite::OperatorSeal { .. } => Some(prefix_range(prefix(&[]))),
        FenceWrite::Confirm { .. } | FenceWrite::Stamp { .. } => None,
    }).collect();
    for (known, ledger, issuer) in before.ledgers() {
        if known == namespace && let Some(issuer) = issuer
            && after.enrollment(namespace, ledger).is_none_or(|tag| tag.lineage != issuer.lineage)
        {
            ranges.insert(prefix_range(prefix(&issuer.lineage.bytes())));
        }
    }
    ranges
}

fn ended_blocks(view: &View<'_>, edits: &FenceEdits, after: &FenceRegister) -> Result<EndedBlocks> {
    let before = view.meta().fence_floors();
    let incarnation = edits.incarnation();
    let index = bound::fence_blocks_table();
    let index_name = index.table.table_ref();
    let defined = Defined::fresh(index.clone());
    let mut ended = EndedBlocks::new();
    for (key, events) in seeks(view, &index_name, affected_ranges(edits, before, after))?.into_iter().flatten() {
        for row in cells::visible_rows(&defined, key, unmasked(view, &index_name, events).iter())? {
            if !row.valid.contains(view.cut.system_time.0) { continue; }
            let (block, parent) = bound::read_fence_block(&row).ok_or_else(invalid_record)?;
            if !escrow::fence_ended(block.owner, before, incarnation) && escrow::fence_ended(block.owner, after, incarnation) {
                ended.entry(parent).or_default().insert(block, key.clone());
            }
        }
    }
    Ok(ended)
}

pub(super) fn refund(
    view: &View<'_>, edits: &FenceEdits, after: &FenceRegister, writes: &mut Vec<adapter::Write>,
) -> Result<()> {
    let mut ended = ended_blocks(view, edits, after)?;
    let index = bound::fence_blocks_table();
    let parents = bound::bounds_table();
    let parent_name = parents.table.table_ref();
    let defined = Defined::fresh(parents.clone());
    let old_parents = all_read(ended.keys().map(|id| {
        let key = bound::parent_key_of(id);
        let rows = entity_rows(view, &defined, &key)?;
        let row = rows.into_iter().find(|row| row.valid.contains(view.cut.system_time.0)).ok_or_else(invalid_record)?;
        Ok((*id, row))
    }))?;
    for (id, row) in old_parents {
        let blocks = ended.remove(&id).ok_or_else(invalid_record)?;
        let key = bound::read_parent_key(&row).filter(|key| key.id() == id).ok_or_else(invalid_record)?;
        let old_account = bound::read_parent(&row).ok_or_else(invalid_record)?;
        if blocks.keys().any(|block| block.bound != key.canonical_bytes() || old_account.external.block(block).is_none()) {
            return Err(invalid_record());
        }
        let mut selected = writes.iter_mut().filter_map(|write| match write {
            adapter::Write::Put { table, row } if *table == parents.table && row.key() == key.parent_key() => Some(row),
            _ => None,
        });
        let updated = selected.next();
        if selected.next().is_some() { return Err(invalid_record()); }
        let mut account = match updated.as_deref() {
            Some(row) => bound::read_parent(row).ok_or_else(invalid_record)?,
            None => old_account,
        };
        if blocks.keys().any(|block| account.external.block(block).is_none()) { return Err(invalid_record()); }
        account.end_external_blocks(blocks.keys()).map_err(|_| invalid_record())?;
        let refunded = bound::parent_row(&key, &account);
        if let Some(row) = updated {
            *row = refunded;
        } else {
            writes.push(adapter::Write::Put { table: parents.table.clone(), row: refunded });
        }
        writes.extend(blocks.into_values().map(|key| adapter::Write::Delete {
            table: index.table.clone(), key, valid: adapter::DeleteValidTime::FromCommit,
        }));
    }
    Ok(())
}

fn home_keeps_fence_index(tx: &ResolvedTransact) -> bool {
    tx.kept_owner.is_none_or(|owner| owner == rtdb_format::log_record::shard::ShardId::HOME)
}

pub(in crate::transact) fn replay_reads(head: &rtdb_fold_persisted::history::DbHead, tx: &ResolvedTransact) -> Result<BTreeSet<ReadKey>> {
    let Some(edits) = tx.metadata.fence_edits().filter(|_| home_keeps_fence_index(tx)) else { return Ok(BTreeSet::new()); };
    let before = head.fence_floors();
    let after = edits.fold(before, tx.receipt.basis.version())?.register;
    let table = bound::fence_blocks_table().table.table_ref();
    Ok(affected_ranges(edits, before, &after).into_iter().map(|(lo, hi)| ReadKey::Seek { table: table.clone(), lo, hi }).collect())
}

pub(in crate::transact) fn check_predecessor(view: &View<'_>, tx: &ResolvedTransact) -> Result<()> {
    let Some(edits) = tx.metadata.fence_edits().filter(|_| home_keeps_fence_index(tx)) else { return Ok(()); };
    let after = edits.fold(view.meta().fence_floors(), tx.receipt.basis.version())?.register;
    let ended = ended_blocks(view, edits, &after)?;
    let frame = tx.adapter_frame().ok_or_else(invalid_record).and_then(SubmitFrame::decode)?;
    let BatchOutcome::Writes { writes, .. } = frame.outcome() else { return Err(invalid_record()); };
    let removed = writes.iter().filter_map(|write| match write {
        adapter::Write::Delete { table, key, .. } if bound::is_fence_blocks_table(table) => Some(key),
        _ => None,
    }).collect::<BTreeSet<_>>();
    let expected = ended.values().flat_map(|blocks| blocks.values()).collect::<BTreeSet<_>>();
    if removed != expected { return Err(invalid_record()); }
    let request = tx.request.as_ref().ok_or_else(invalid_record)?.decode().map_err(|_| invalid_record())?;
    let (_, submit) = request.adapter_submit().ok_or_else(invalid_record)?;
    let parents = bound::bounds_table();
    let defined = Defined::fresh(parents.clone());
    for (id, blocks) in ended {
        let parent_key = bound::parent_key_of(&id);
        let before = entity_rows(view, &defined, &parent_key)?.into_iter()
            .find(|row| row.valid.contains(view.cut.system_time.0)).ok_or_else(invalid_record)?;
        let mut refunded = bound::read_parent(&before).ok_or_else(invalid_record)?;
        if blocks.keys().any(|block| refunded.external.block(block).is_none()) { return Err(invalid_record()); }
        let credit = refunded.end_external_blocks(blocks.keys()).map_err(|_| invalid_record())?;
        let after = writes.iter().find_map(|write| match write {
            adapter::Write::Put { table, row } if *table == parents.table && row.key() == parent_key => bound::read_parent(row),
            _ => None,
        }).ok_or_else(invalid_record)?;
        if after.external != refunded.external || (submit.fence_only() && after != refunded) {
            return Err(invalid_record());
        }
        if credit > 0 && after.asked.is_empty() && after.debt == 0 && after.free > after.max / 8
            && after.mode != rtdb_budget::escrow::bound::Mode::Lending
        {
            return Err(invalid_record());
        }
    }
    Ok(())
}

/// A retained Release must preserve the predecessor ledger and credit only its exact Held charge.
pub(in crate::transact) fn check_release(view: &View<'_>, tx: &ResolvedTransact) -> Result<()> {
    let Some(frame) = tx.adapter_frame().map(SubmitFrame::decode).transpose()? else { return Ok(()); };
    let Some(escrow::Receipt::Released { reservation, returned }) = frame.escrow() else { return Ok(()); };
    let request = tx.request.as_ref().ok_or_else(invalid_record)?.decode().map_err(|_| invalid_record())?;
    let (principal, submit) = request.adapter_submit().ok_or_else(invalid_record)?;
    let order = submit.external_escrow().ok_or_else(invalid_record)?;
    let movement = order.movement();
    let escrow::Action::Release(reference) = movement.request.action else { return Err(invalid_record()); };
    if reference.reservation != reservation { return Err(invalid_record()); }
    let key = movement.bound.bound_key();
    let block = movement.key_for_owner(reference.owner());
    let table = bound::bounds_table();
    let at = tx.receipt.system_time;
    let BatchOutcome::Writes { writes, .. } = frame.outcome() else { return Err(invalid_record()); };
    let Some(adapter::Write::Put { table: put, row }) = writes.last() else { return Err(invalid_record()); };
    if *put != table.table || row.key() != key.parent_key() { return Err(invalid_record()); }
    let after = bound::read_parent(row).ok_or_else(invalid_record)?;
    let placed_at = |table: &TableName, key: &[u8]| {
        let cell = crate::typed::placer::declared_cell(view.head, &table.table_ref(), key);
        view.meta().shard_placement().owner(cell).shard
    };
    let owns_parent = placed_at(&table.table, &key.parent_key()) == tx.kept_owner();
    let settlement = match &order {
        escrow::Order::Standalone(_) => escrow::ReservationEffect::Standalone,
        escrow::Order::Release { table, place, id, .. } => {
            let row_key = rtdb_value::place::row_key(place, id);
            let address = escrow::reservation_address(table, &row_key);
            let exact = after.external.charge(&block, reservation).and_then(|charge| charge.reservation).ok_or_else(invalid_record)?;
            if exact.address != address { return Err(invalid_record()); }
            let stored = if placed_at(table, &row_key) == tx.kept_owner() {
                let binding = reservation_predecessor(view, table, &row_key, address, at)?;
                if !binding.map_or(at.0 >= exact.deadline, |binding| binding == exact) {
                    return Err(invalid_record());
                }
                let deleted = writes.iter().any(|write| matches!(write,
                    adapter::Write::Delete { table: target, key, valid: adapter::DeleteValidTime::FromCommit }
                        if target == *table && *key == row_key));
                if deleted != binding.is_some() {
                    return Err(invalid_record());
                }
                binding
            } else {
                // The linked row's owner verifies this same binding against its local predecessor.
                Some(exact)
            };
            escrow::ReservationEffect::End { address, stored }
        }
        escrow::Order::Reservation { .. } => return Err(invalid_record()),
    };
    if !owns_parent { return Ok(()); }
    let before = entity_rows(view, &Defined::fresh(table), &key.parent_key())?.into_iter()
        .find(|row| row.valid.contains(view.cut.system_time.0)).ok_or_else(invalid_record)?;
    let mut parent = bound::read_parent(&before).ok_or_else(invalid_record)?;
    let definitions = super::definitions(view)?;
    let target = definitions.get(&key.table).ok_or_else(invalid_record)?;
    let (_, total) = bound::bounded(&target.def).find(|(name, _)| *name == key.index.as_str()).ok_or_else(invalid_record)?;
    parent.set_max(total.max);
    if parent.external.charge(&block, reservation).is_none() { return Err(invalid_record()); }
    let authority = if *principal == adapter::SWEEP_PRINCIPAL {
        escrow::ReleaseAuthority::Due { deadline: submit.escrow_due_deadline().ok_or_else(invalid_record)?.0 }
    } else if tx.escrow_issuer.is_some() {
        escrow::ReleaseAuthority::CurrentIssuer
    } else {
        escrow::ReleaseAuthority::Holder(*principal)
    };
    let reply = parent.release_external(&block, reservation, at.0, settlement, authority)
        .map_err(|_| invalid_record())?;
    if reply != (escrow::Receipt::Released { reservation, returned }) || after != parent {
        return Err(invalid_record());
    }
    Ok(())
}

fn reservation_predecessor(
    view: &View<'_>, table: &TableName, key: &[u8], address: [u8; 32], at: Timestamp,
) -> Result<Option<escrow::Reservation>> {
    let definitions = super::definitions(view)?;
    let defined = definitions.get(table).ok_or_else(invalid_record)?;
    let row = entity_rows(view, defined, key)?.into_iter().find(|row| row.valid.contains(at.0));
    row.map(|row| {
        let table = table.table_ref();
        let iid = view.reads.entity_iid(&table, &entity_id(key))?;
        let events = unmasked(view, &table, view.reads.point(&table, iid)?);
        let event = events.iter().find(|event| matches!(event.operation, StoredOperation::Erase) || event.valid_time.contains(at))
            .filter(|event| matches!(event.operation, StoredOperation::Put(_))).ok_or_else(invalid_record)?;
        rtdb_typed::judge::escrow_reservation_binding(&defined.def, &row, address, event.system_from.0)
            .map(|(binding, _)| binding).ok_or_else(invalid_record)
    }).transpose()
}

pub(super) fn open_abandonment(
    view: &View<'_>, movement: &escrow::Movement, reference: escrow::ChargeRef,
    revocations: &rtdb_fold_persisted::history::PrincipalRevocationCheckpoint,
) -> Result<(rtdb_budget::escrow::bound::BoundRow, Vec<rtdb_value::principal_revocation::TerminalPrincipalRevocation>)> {
    let key = movement.bound.bound_key();
    let defined = Defined::fresh(bound::bounds_table());
    let prior = entity_rows(view, &defined, &key.parent_key())?.into_iter()
        .find(|row| row.valid.contains(view.cut.system_time.0)).ok_or_else(invalid_record)?;
    let parent = bound::read_parent(&prior).ok_or_else(invalid_record)?;
    let block = movement.key_for_owner(reference.owner());
    let selected = escrow::StandaloneAbandonment::select(block, reference.reservation, &parent.external, |id| revocations.get(id))
        .map_err(|_| invalid_record())?;
    let rows = selected.revocations().iter().map(|row| (*row).clone()).collect();
    Ok((parent, rows))
}

pub(in crate::transact) fn check_abandonment(view: &View<'_>, tx: &ResolvedTransact) -> Result<()> {
    let Some(frame) = tx.adapter_frame().map(SubmitFrame::decode).transpose()? else { return Ok(()); };
    let Some(receipt @ escrow::Receipt::Abandoned { .. }) = frame.escrow() else { return Ok(()); };
    if !home_keeps_fence_index(tx) { return Ok(()); }
    let request = tx.request.as_ref().ok_or_else(invalid_record)?.decode().map_err(|_| invalid_record())?;
    let (_, submit) = request.adapter_submit().ok_or_else(invalid_record)?;
    let order = submit.external_escrow().ok_or_else(invalid_record)?;
    let movement = order.movement();
    let escrow::Action::AbandonCharge(reference) = movement.request.action else { return Err(invalid_record()); };
    let effective = tx.metadata.trust_revocations()
        .map(|edit| view.meta().with_trust_revocations(edit, tx.receipt.basis.version())).transpose()?;
    let revocations = effective.as_ref().unwrap_or_else(|| view.meta()).principal_revocations();
    let (mut parent, selected) = open_abandonment(view, movement, reference, revocations)?;
    if tx.metadata.operator_revocations().map(|rows| rows.rows()) != Some(selected.as_slice()) {
        return Err(invalid_record());
    }
    let key = movement.bound.bound_key();
    let definitions = super::definitions(view)?;
    let target = definitions.get(&key.table).ok_or_else(invalid_record)?;
    let (_, total) = bound::bounded(&target.def).find(|(name, _)| *name == key.index.as_str()).ok_or_else(invalid_record)?;
    parent.set_max(total.max);
    let home_table = bound::bound_blocks_table();
    let rows = entity_rows(view, &Defined::fresh(home_table.clone()), &key.block_key(0))?;
    let mut home = match rows.into_iter().find(|row| row.valid.contains(view.cut.system_time.0)) {
        Some(row) => bound::read_block(&row).ok_or_else(invalid_record)?,
        None if parent.granted(0) == 0 => Default::default(),
        None => return Err(invalid_record()),
    };
    let expected = parent.abandon_external(&movement.key_for_owner(reference.owner()), reference.reservation, 0,
        &mut home, tx.receipt.system_time.0).map_err(|_| invalid_record())?;
    let BatchOutcome::Writes { writes, .. } = frame.outcome() else { return Err(invalid_record()); };
    if receipt != expected || writes.as_slice() != [
        adapter::Write::Put { table: home_table.table, row: bound::block_row(&key, 0, &home) },
        adapter::Write::Put { table: bound::bounds_table().table, row: bound::parent_row(&key, &parent) },
    ] {
        return Err(invalid_record());
    }
    Ok(())
}

/// Verify that the retained frame's index removals and parent images agree with its fence transition.
pub(super) fn check_writes(
    before: &FenceRegister, after: &FenceRegister, edits: &FenceEdits,
    writes: &[adapter::Write], fence_only: bool,
) -> Result<()> {
    let parents_table = bound::bounds_table().table;
    let mut parents = BTreeMap::new();
    let mut removals = BTreeSet::new();
    let mut affected = BTreeSet::new();
    let ranges = affected_ranges(edits, before, after);
    for write in writes {
        match write {
            adapter::Write::Put { table, row } if *table == parents_table => {
                let key = bound::read_parent_key(row).filter(|key| key.parent_key() == row.key()).ok_or_else(invalid_record)?;
                let account = bound::read_parent(row).filter(|parent| parent.accounts().is_some_and(|sum| sum.conserved()))
                    .ok_or_else(invalid_record)?;
                if parents.insert(key.canonical_bytes(), account).is_some() { return Err(invalid_record()); }
            }
            adapter::Write::Delete { table, key, valid: adapter::DeleteValidTime::FromCommit } if bound::is_fence_blocks_table(table) => {
                let block = bound::fence_block_of_key(key).ok_or_else(invalid_record)?;
                let incarnation = edits.incarnation();
                if !ranges.iter().any(|(lo, hi)| lo <= key && (hi.is_empty() || key < hi))
                    || escrow::fence_ended(block.owner, before, incarnation) || !escrow::fence_ended(block.owner, after, incarnation)
                    || !removals.insert(block)
                {
                    return Err(invalid_record());
                }
            }
            adapter::Write::Put { table, .. } | adapter::Write::Delete { table, .. } if bound::is_fence_blocks_table(table) => {
                return Err(invalid_record());
            }
            _ if fence_only => return Err(invalid_record()),
            _ => {}
        }
    }
    for block in removals {
        let account = parents.get(&block.bound).ok_or_else(invalid_record)?;
        if account.external.block(&block).is_some() { return Err(invalid_record()); }
        affected.insert(block.bound);
    }
    if fence_only && affected.len() != parents.len() { return Err(invalid_record()); }
    Ok(())
}

#[cfg(test)]
mod tests {
    use std::num::NonZeroU64;

    use rtdb_typed::fence::{FenceId, FenceIncarnation, FenceIssuer, FenceKey, FenceLineage, FenceNamespace, FenceValue};
    use rtdb_value::coord::DatabaseId;

    use super::*;

    #[test]
    fn a_fence_refund_removes_only_entries_whose_exact_owner_ended() {
        let namespace = FenceNamespace([5; 32]);
        let database = DatabaseId([6; 16]);
        let incarnation = FenceIncarnation { database, marker: Version(0) };
        let lineage = FenceLineage::first(database);
        let issuer = FenceIssuer { store_epoch: 0, generation: NonZeroU64::MIN, lineage };
        let key = FenceKey { lineage, slot: 2 };
        let fence = FenceId { namespace, key };
        let mut before = FenceRegister::default();
        before.mark_enrolled(namespace, database, issuer).unwrap();
        before.raise(fence, FenceValue::At(NonZeroU64::MIN), Version(1));
        before.clear_claim_enrollments();
        let edits = FenceEdits::new(namespace, incarnation, vec![FenceWrite::Raise { key, value: FenceValue::Sealed, issued_under: None }]).unwrap();
        let after = edits.fold(&before, Version(2)).unwrap().register;

        let bound = bound::BoundKey { table: TableName::new("app", "jobs").unwrap(), index: "count".into(), scope: Vec::new() };
        let block = escrow::BlockKey {
            bound: bound.canonical_bytes(), declaration_generation: NonZeroU64::MIN,
            account: escrow::AccountId { issuer: namespace.0, account: [7; 32] },
            owner: escrow::fence_owner(rtdb_typed::fence::FenceClaim { fence, value: NonZeroU64::MIN }, incarnation),
        };
        let parent = rtdb_budget::escrow::bound::BoundRow::new(10);
        let put = adapter::Write::Put { table: bound::bounds_table().table, row: bound::parent_row(&bound, &parent) };
        let remove = |block| adapter::Write::Delete {
            table: bound::fence_blocks_table().table, key: bound::fence_block_key(block), valid: adapter::DeleteValidTime::FromCommit,
        };
        assert!(check_writes(&before, &after, &edits, &[put.clone(), remove(&block)], true).is_ok());
        assert!(check_writes(&before, &before, &edits, &[put.clone(), remove(&block)], true).is_err());
        assert!(check_writes(&before, &after, &edits, &[remove(&block)], true).is_err());
        assert!(check_writes(&before, &after, &edits, &[put.clone(), remove(&block), remove(&block)], true).is_err());
        let mut adjacent = block;
        adjacent.owner.fence = FenceKey { slot: key.slot + 1, ..key }.bytes();
        assert!(check_writes(&before, &after, &edits, &[put, remove(&adjacent)], true).is_err());
    }
}

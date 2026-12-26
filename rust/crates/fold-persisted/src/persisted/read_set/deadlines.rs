use super::*;

#[path = "deadlines_step.rs"]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod deadlines_step;
use deadlines_step as step;

/// The durable armings a read set's deadline seeks name that it has not yet settled ([`ReadSet::unsettled_armings`]),
/// by row and then by role and arming event.
#[derive(Clone, Debug, Default)]
pub struct UnsettledArmings(pub(super) BTreeMap<RowAddress, BTreeMap<(String, uuid::Uuid), Armed>>);

impl UnsettledArmings {
    pub fn is_empty(&self) -> bool { self.0.is_empty() }
}

/// The storage key of the row whose `events` these are, as its first put names it. The folded deadline table names a row
/// by its iid alone, so this is where a reader takes the key: from the row, which an erase removes. The caller masks
/// `events` by the erases it must respect.
pub fn stored_row_key<'e>(events: impl IntoIterator<Item = &'e StoredEvent>) -> Option<Vec<u8>> {
    events.into_iter().find_map(|event| match &event.operation {
        StoredOperation::Put(cells) => binary_cell(cells.get("_id")).map(<[u8]>::to_vec),
        _ => None,
    })
}

impl ReadSet {
    /// Whether the set still lacks the reaction keys its decision checks: [`ReadSet::settle_reaction_keys`] reads them.
    pub fn needs_reaction_keys(&self) -> bool { step::needs_keys(self.reaction_keys.is_some()) }

    /// Reads the single owner's protected columns from its committed deadline root, `roots`, which the caller read from
    /// the database log's head.
    /// An enrollment edit is a writer barrier, so ordinary speculative writes share that committed registry.
    pub async fn settle_reaction_keys(
        &mut self, deadlines: &RowDeadlineIndex<'_>, roots: RowDeadlineRoots, admission: &mut Admission,
    ) -> Result<()> {
        if !self.needs_reaction_keys() { return Ok(()); }
        let enrollments = deadlines.reaction_enrollments(roots).await?;
        let keys = DeclaredReactionKeys::from_interests(enrollments.iter().map(|entry| &entry.interest));
        let layouts: BTreeMap<_, _> = enrollments.iter().filter_map(|entry| {
            step::layout_entry(entry.interest.id, entry.principal, entry.layout())
        }).collect();
        let layout_bytes = (2 * layouts.len() * std::mem::size_of::<
            (uuid::Uuid, (rtdb_value::hash::Digest, rtdb_typed::changes::lanes::Layout))
        >()) as u64;
        admission.charge(step::retained(keys.retained_bytes(), layout_bytes))?;
        self.reaction_keys = Some(keys);
        self.reaction_layouts = layouts;
        Ok(())
    }

    pub fn reaction_layout(&self, id: uuid::Uuid) -> Option<(rtdb_value::hash::Digest, rtdb_typed::changes::lanes::Layout)> {
        self.reaction_layouts.get(&id).copied()
    }

    pub fn reaction_keys(&self) -> Option<&DeclaredReactionKeys> { self.reaction_keys.as_ref() }

    /// The durable armings the decision's deadline seeks name and the set has not settled: those `durable` covers.
    /// An arming whose row the set has not read is left out: the decision asks for that row before it uses the arming,
    /// and the round that reads it settles the arming.
    /// Speculative armings still take their identity from the write that staged them.
    pub fn unsettled_armings(&self, durable: Cut) -> Result<UnsettledArmings> {
        let folded = row_deadlines_table();
        let mut armings = UnsettledArmings::default();
        for ((table, ..), entries) in &self.seeks {
            if table != &folded { continue; }
            for (_, events) in entries {
                if let Some(event) = events.first() {
                    self.collect_arming(event, &durable, &mut armings)?;
                }
            }
        }
        Ok(armings)
    }

    fn collect_arming(&self, event: &StoredEvent, durable: &Cut, armings: &mut UnsettledArmings) -> Result<()> {
        let at = event.position.and_then(|position| step::transaction(position.transaction.0));
        if !step::durable(at, event.system_from.0, durable.basis.position(), durable.system_time.0) { return Ok(()); }
        let StoredOperation::Put(cells) = &event.operation else { return Ok(()) };
        let Some(Value::Binary(bytes)) = cells.get(ROW_DEADLINE_VALUE_COLUMN) else { return Ok(()) };
        let FoldedRowDeadline::Armed { row, role, armed } = decode_folded_row_deadline(bytes)? else { return Ok(()) };
        let known = self.settled_deadlines.contains_key(&armed.event_id);
        let Some(armed) = step::pending(armed, known) else { return Ok(()) };
        let Some(row_key) = self.arming_key(&row.table, row.iid) else { return Ok(()) };
        armings.0.entry(RowAddress { table: row.table, row_key }).or_default().insert((role, armed.event_id), armed);
        Ok(())
    }

    fn arming_key(&self, table: &TableRef, iid: Iid) -> Option<Vec<u8>> {
        let at = (table.clone(), iid);
        self.points.get(&at).into_iter().chain(self.believed.get(&at).map(|held| &held.events)).find_map(stored_row_key)
    }

    /// Settles each of `armings` against the head's slots under `roots`, which the caller read from the database log's
    /// head: a restore may rekey an arming, and an inherited mask may already have ended it.
    pub async fn settle_deadline_reads(
        &mut self, armings: UnsettledArmings, deadlines: &RowDeadlineIndex<'_>, roots: RowDeadlineRoots, admission: &mut Admission,
    ) -> Result<()> {
        for (row, roles) in armings.0 {
            let slots = deadlines.slots(roots, &row).await?;
            for ((role, id), armed) in roles {
                let effective = slots.rekeyed_event(&role, armed).or_else(|| {
                    step::unchanged(armed, slots.get(&role).map(|slot| slot.schedule() == armed))
                });
                admission.charge((std::mem::size_of::<(uuid::Uuid, Option<Armed>)>() * 2) as u64)?;
                self.settled_deadlines.insert(id, effective);
            }
        }
        Ok(())
    }

    pub fn deadline_identity(&self, armed: Armed) -> Option<Armed> {
        step::identity(armed, self.settled_deadlines.get(&armed.event_id).copied())
    }
}

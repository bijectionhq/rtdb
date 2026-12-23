use super::*;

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
    pub fn needs_reaction_keys(&self) -> bool { self.reaction_keys.is_none() }

    /// Reads the single owner's protected columns from its committed deadline root, `roots`, which the caller read from
    /// the database log's head.
    /// An enrollment edit is a writer barrier, so ordinary speculative writes share that committed registry.
    pub async fn settle_reaction_keys(
        &mut self, deadlines: &RowDeadlineIndex<'_>, roots: RowDeadlineRoots, admission: &mut Admission,
    ) -> Result<()> {
        if self.reaction_keys.is_some() { return Ok(()); }
        let enrollments = deadlines.reaction_enrollments(roots).await?;
        let keys = DeclaredReactionKeys::from_interests(enrollments.iter().map(|entry| &entry.interest));
        let layouts: BTreeMap<_, _> = enrollments.iter().filter_map(|entry| {
            entry.layout().map(|layout| (entry.interest.id, (entry.principal, layout)))
        }).collect();
        let layout_bytes = (2 * layouts.len() * std::mem::size_of::<
            (uuid::Uuid, (rtdb_value::hash::Digest, rtdb_typed::changes::lanes::Layout))
        >()) as u64;
        admission.charge(keys.retained_bytes().saturating_add(layout_bytes))?;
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
        let mut armings = BTreeMap::new();
        for ((table, ..), entries) in &self.seeks {
            if table != &folded { continue; }
            for (_, events) in entries {
                let Some(event) = events.first() else { continue; };
                let settled = event.position.and_then(|position| u64::try_from(position.transaction.0).ok())
                    .map_or(event.system_from <= durable.system_time, |position| position <= durable.basis.position());
                if !settled { continue; }
                let StoredOperation::Put(cells) = &event.operation else { continue; };
                let Some(Value::Binary(bytes)) = cells.get(ROW_DEADLINE_VALUE_COLUMN) else { continue; };
                if let FoldedRowDeadline::Armed { row, role, armed } = decode_folded_row_deadline(bytes)?
                    && !self.settled_deadlines.contains_key(&armed.event_id)
                {
                    let at = (row.table.clone(), row.iid);
                    let mut read = self.points.get(&at).into_iter().chain(self.believed.get(&at).map(|held| &held.events));
                    let Some(row_key) = read.find_map(stored_row_key) else { continue; };
                    armings.entry(RowAddress { table: row.table, row_key }).or_insert_with(BTreeMap::new)
                        .insert((role, armed.event_id), armed);
                }
            }
        }
        Ok(UnsettledArmings(armings))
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
                    slots.get(&role).map(|slot| slot.schedule()).filter(|effective| *effective == armed)
                });
                admission.charge((std::mem::size_of::<(uuid::Uuid, Option<Armed>)>() * 2) as u64)?;
                self.settled_deadlines.insert(id, effective);
            }
        }
        Ok(())
    }

    pub fn deadline_identity(&self, armed: Armed) -> Option<Armed> {
        self.settled_deadlines.get(&armed.event_id).copied().unwrap_or(Some(armed))
    }
}

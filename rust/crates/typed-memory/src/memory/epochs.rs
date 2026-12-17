//! The structural epochs of the embedded engine (spec/writer.allium `StructuralEpochs`).
//!
//! Each retained state carries the epochs in force at its cut, so a read at any retained cut checks an expectation
//! against that cut's own epochs. The values, their check and how a row write advances a domain are the persisted fold's
//! (`rtdb_value::epochs`); this module derives a batch's advance from the writes the judge prepared.

use super::*;
use rtdb_typed::erase::binding;
use rtdb_value::{
    domain::{DomainBucket, DomainDecl, DomainName, DomainShape, MAX_DOMAINS},
    epochs::{DomainAdvance, EpochExpectation, EpochRefusal, ObservedEpochs, StructuralEpochs, StructuralMask},
};

impl State {
    /// The epochs the judged batch advances over this state, from what it writes under its tables' declarations: the
    /// catalog and the whole of a table's domain when it defines or drops the table, erasure when it erases or writes a
    /// row of the database's own tables that gate what an erase reaches, and the domain of every row it puts, deletes or
    /// erases. Refuses a definition that declares a domain in another shape than the database holds it, or one domain
    /// more than it admits.
    pub(super) fn structural_change(&self, request: &Submit, outcome: &BatchOutcome) -> Result<StructuralMask, Refusal> {
        let BatchOutcome::Writes { branch, writes, erasures, .. } = outcome else { return Ok(StructuralMask::default()) };
        let mut mask = if erasures.is_empty() { StructuralMask::default() } else { StructuralMask::ERASURE_ONLY };
        let mut declared = BTreeMap::<&TableName, Option<&DomainDecl>>::new();
        let mut introduced = BTreeMap::<&DomainName, DomainShape>::new();
        for write in writes {
            let held = |table: &TableName| declared.get(table).copied()
                .unwrap_or_else(|| self.tables.get(table).and_then(|table| table.def.def.domain.as_ref()));
            match write {
                Write::Define { def, .. } => {
                    mask = mask.union(&StructuralMask::CATALOG_ONLY);
                    if let Some(domain) = &def.domain {
                        let shape = self.epochs.domain(&domain.name).map(|epoch| epoch.shape())
                            .or_else(|| introduced.get(&domain.name).copied());
                        let admitted = match shape {
                            Some(shape) => shape == domain.shape(),
                            None => self.epochs.domains().count() + introduced.len() < MAX_DOMAINS,
                        };
                        if !admitted {
                            let mutation = request.selected_ops(*branch).expect("a judged branch was submitted").iter()
                                .position(|op| op.definition().is_some_and(|defined| defined.table == def.table))
                                .expect("a new domain declaration was submitted");
                            return Err(Refusal::IncompatibleDefinition { mutation, table: def.table.clone() });
                        }
                        if shape.is_none() { introduced.insert(&domain.name, domain.shape()); }
                        mask.add(&domain.name, DomainAdvance::all(domain.shape()));
                    }
                    declared.insert(&def.table, def.domain.as_ref());
                }
                Write::Drop(table) => {
                    mask = mask.union(&StructuralMask::CATALOG_ONLY);
                    if let Some(domain) = held(table) {
                        mask.add(&domain.name, DomainAdvance::all(domain.shape()));
                    }
                }
                Write::Put { .. } | Write::Delete { .. } | Write::Erase { .. } => {
                    let (table, key) = write.row_key().expect("a row write names its row");
                    if table.is_legal_hold() || binding::is_system_table(table) {
                        mask = mask.union(&StructuralMask::ERASURE_ONLY);
                    }
                    let Some(domain) = held(table) else { continue };
                    mask.add(&domain.name, domain.row_advance(&key, |column| match write {
                        Write::Put { row, .. } => row.partition_value(column).and_then(|value| DomainBucket::of_partition(column, value)),
                        _ => None,
                    }));
                }
                Write::EndExpiries { .. } | Write::FoldExpired { .. } | Write::SetGlobal { .. } => {}
            }
        }
        Ok(mask)
    }
}

impl MemoryDatabase {
    /// The structural epochs in force at the head.
    pub fn structural_epochs(&self) -> &StructuralEpochs { &self.state.epochs }

    /// Checks `expected` against the epochs in force at the retained cut `version`, or at the head when `None`
    /// ([`StructuralEpochs::check`]). A cut this database does not retain is refused as a read at it is. On a fork child
    /// an expectation of erasure is refused Unsupported and a hit observes no erasure epoch, because an ancestor's erase
    /// masks the child without a commit of its own.
    pub fn check_structural_epochs(&self, version: Option<Version>, expected: &EpochExpectation) -> Result<ObservedEpochs, EpochRefusal> {
        let state = self.retained(version.map_or(self.head, |version| version.0)).map_err(EpochRefusal::Refused)?;
        let independent = self.erasures.lock().expect("memory erase ledger").independent(DatabaseId(self.id));
        expected.require_complete_erasure(independent)?;
        state.epochs.check(expected, independent)
    }

    /// Orders the submit as [`MemoryDatabase::submit_ordered_with_erasure`] does, and decides it afresh only while the
    /// epochs of the head it is decided over meet `epochs`. A retained receipt answers an exact retry, or refuses a reused
    /// key, before the expectation is judged at all. A refused expectation applies nothing, records no receipt and leaves
    /// the caller's reservation turn as it was, for the re-planned attempt.
    pub fn submit_ordered_with_epochs(
        &mut self, request: &Submit, principal: Digest, visibility: &DecisionVisibility, time: Timestamp,
        order: &reservation::Order<'_>, cover: Option<u64>, lease: Option<&rtdb_typed::generation_floor::GenerationLease>,
        epochs: &EpochExpectation,
    ) -> Result<SubmitOrder, EpochRefusal> {
        // Exclusive access to the database holds the checked head until the decision. A dropped database has no epochs to
        // check, and its decision refuses.
        if self.member.is_some() && !self.receipts.contains_key(&(principal, request.retry_key.clone())) {
            self.check_structural_epochs(None, epochs)?;
        }
        Ok(self.submit_ordered_with_erasure(request, principal, visibility, time, order, cover, lease))
    }
}

use std::collections::BTreeMap;

use rtdb_format::cow_page::RootRef;
use rtdb_history::row_deadline::{RowAddress, RowRange, Slots, table_prefix};
use rtdb_log::deadline::RowDeadlineRoots;
use rtdb_store::register::{decode_envelope, encode_envelope};
use rtdb_typed::{changes::{KeySelector, lanes::{LaneCount, Layout}}, submit::reaction::{MAX_DATABASE_INTERESTS, ReactionAddress, ReactionInterest, require_stock}};
use rtdb_value::{
    coord::Version,
    error::{Anomaly, ConflictKind, Kind, Result},
    id::TableRef,
};
use uuid::Uuid;

use super::{RowDeadlineIndex, invalid, prefix_keys, strictly_after};

const BY_ID: u8 = 5;
const BY_TABLE: u8 = 6;
const OWNER_STOCK: u8 = 7;
const DATABASE_STOCK: u8 = 8;
const STOCK_FORMAT: u32 = 7;
const ENROLLMENT_FORMAT: u32 = 9;

pub use rtdb_typed::submit::reaction::AdmittedInterest as ReactionEnrollment;

impl RowDeadlineIndex<'_> {
    /// Reads the enrollments of one table without visiting other tables or any duty slots.
    pub async fn reaction_interests(&self, roots: RowDeadlineRoots, table: &TableRef) -> Result<Vec<ReactionEnrollment>> {
        let Some(root) = self.pages.root(roots.slots).await? else { return Ok(Vec::new()); };
        let mut selected = Vec::new();
        rtdb_cow_tree::visit(&self.pages, &root, prefix_keys(table_key(table)), &|_| true, self.memory, |row| {
            let id: Uuid = decode_envelope(ENROLLMENT_FORMAT, &row.value)?;
            if row.key != selection_key(table, id) {
                return Err(invalid("The reaction selection differs from its address"));
            }
            selected.push(id);
            Ok(true)
        }).await?;
        let mut enrollments = Vec::with_capacity(selected.len());
        for id in selected {
            let enrollment = self.enrollment_at(Some(&root), id).await?
                .ok_or_else(|| invalid("The selected reaction enrollment is absent"))?;
            if enrollment.interest.table.table_ref() != *table {
                return Err(invalid("The reaction enrollment differs from its selected table"));
            }
            enrollments.push(enrollment);
        }
        Ok(enrollments)
    }

    /// An active enrollment indexes its selected column across the table from its deciding frame.
    pub async fn covers_declared_key(
        &self, roots: RowDeadlineRoots, table: &TableRef, key: &KeySelector, predecessor: Version,
    ) -> Result<bool> {
        Ok(self.reaction_interests(roots, table).await?.iter().any(|entry| {
            entry.enrolled_at.0.saturating_sub(1) <= predecessor.0
                && entry.interest.keyed().is_some_and(|keyed| keyed.key() == key)
        }))
    }

    /// The bounded active registry, opened once per ordered writer burst.
    pub async fn reaction_enrollments(&self, roots: RowDeadlineRoots) -> Result<Vec<ReactionEnrollment>> {
        let Some(root) = self.pages.root(roots.slots).await? else { return Ok(Vec::new()); };
        let mut enrollments = Vec::new();
        rtdb_cow_tree::visit(&self.pages, &root, prefix_keys(vec![BY_ID]), &|_| true, self.memory, |row| {
            let enrollment: ReactionEnrollment = decode_envelope(ENROLLMENT_FORMAT, &row.value)?;
            if row.key != id_key(enrollment.interest.id) || enrollments.len() >= MAX_DATABASE_INTERESTS as usize {
                return Err(invalid("The reaction registry differs from its admitted stock"));
            }
            enrollment.check()?;
            enrollments.push(enrollment);
            Ok(true)
        }).await?;
        Ok(enrollments)
    }

    pub async fn reaction_enrollment(&self, roots: RowDeadlineRoots, id: Uuid) -> Result<Option<ReactionEnrollment>> {
        let root = self.pages.root(roots.slots).await?;
        self.enrollment_at(root.as_ref(), id).await
    }

    /// The owner's append reserves this root with the enrollment's deciding frame.
    /// The authenticated enroller spends one stock entry until withdrawal.
    pub async fn stage_reaction_enroll(
        &self, roots: RowDeadlineRoots, principal: [u8; 32], interest: ReactionInterest, at: Version,
    ) -> Result<RowDeadlineRoots> {
        self.stage_admitted_reaction(roots, ReactionEnrollment::new(principal, interest, at)).await
    }

    pub(super) async fn stage_admitted_reaction(
        &self, roots: RowDeadlineRoots, enrollment: ReactionEnrollment,
    ) -> Result<RowDeadlineRoots> {
        enrollment.check()?;
        let root = self.pages.root(roots.slots).await?;
        if let Some(prior) = self.enrollment_at(root.as_ref(), enrollment.interest.id).await? {
            prior.check_retry(enrollment.principal, &enrollment.interest)?;
            return Ok(roots);
        }
        let stock = self.reaction_stock(root.as_ref(), enrollment.principal).await?;
        require_stock(stock.owner, stock.database)?;
        self.stage_enrollment(roots, root.as_ref(), &enrollment, true, Stock {
            owner: stock.owner + 1,
            database: stock.database + 1,
        }).await
    }

    /// Layout authority is the by-ID enrollment at this root, even before a place has posted.
    pub async fn reaction_layout(&self, roots: RowDeadlineRoots, id: Uuid, principal: [u8; 32]) -> Result<Layout> {
        let entry = self.reaction_enrollment(roots, id).await?.ok_or_else(absent)?;
        entry.require_principal(principal)?;
        entry.layout().ok_or_else(absent)
    }

    pub async fn require_placed_reaction_layouts(
        &self, roots: RowDeadlineRoots, filter: Option<&rtdb_history::fork_filter::ForkFilter>,
    ) -> Result<()> {
        for entry in self.reaction_enrollments(roots).await? {
            if filter.is_none_or(|filter| entry.interest.intersects(filter)) {
                entry.interest.require_placed_admission()?;
            }
        }
        Ok(())
    }

    /// Replace the by-ID layout without opening any place progress or deadline slot.
    pub async fn stage_repartition(
        &self, roots: RowDeadlineRoots, principal: [u8; 32], id: Uuid, expected: Version, count: LaneCount, at: Version,
    ) -> Result<RowDeadlineRoots> {
        let root = self.pages.root(roots.slots).await?;
        let mut entry = self.enrollment_at(root.as_ref(), id).await?.ok_or_else(absent)?;
        entry.repartition(principal, expected, count, at)?;
        self.write_reaction_layouts(roots, [entry]).await
    }

    pub(super) async fn write_reaction_layouts(
        &self, roots: RowDeadlineRoots, entries: impl IntoIterator<Item = ReactionEnrollment>,
    ) -> Result<RowDeadlineRoots> {
        let mut edits = BTreeMap::new();
        for entry in entries {
            entry.check()?;
            edits.insert(id_key(entry.interest.id), Some(encode_envelope(ENROLLMENT_FORMAT, &entry)?));
        }
        if edits.is_empty() { return Ok(roots); }
        let base = self.pages.root(roots.slots).await?;
        let slots = self.apply(roots.slots, base.as_ref(), edits).await?;
        Ok(RowDeadlineRoots { slots, ..roots })
    }

    /// Returns the enrollment whose custody slots must end in the caller's same append.
    pub async fn stage_reaction_withdraw(
        &self, roots: RowDeadlineRoots, principal: [u8; 32], id: Uuid,
    ) -> Result<(RowDeadlineRoots, Option<ReactionEnrollment>)> {
        let root = self.pages.root(roots.slots).await?;
        let Some(enrollment) = self.enrollment_at(root.as_ref(), id).await? else { return Ok((roots, None)); };
        enrollment.require_principal(principal)?;
        let roots = self.stage_reaction_debt_upgrade(roots).await?;
        let root = self.pages.root(roots.slots).await?;
        let stock = self.reaction_stock(root.as_ref(), principal).await?;
        if stock.owner == 0 || stock.database == 0 {
            return Err(invalid("A reaction enrollment was absent from its quota stock"));
        }
        let next = self.stage_enrollment(roots, root.as_ref(), &enrollment, false, Stock {
            owner: stock.owner - 1,
            database: stock.database - 1,
        }).await?;
        let next = self.withdraw_reaction_lanes(next, id).await?;
        Ok((next, Some(enrollment)))
    }

    /// Reads exactly one enrollment's addresses, including a place whose last row has gone.
    pub async fn reaction_slots(&self, roots: RowDeadlineRoots, enrollment: &ReactionEnrollment) -> Result<BTreeMap<RowAddress, Slots>> {
        let Some(root) = self.pages.root(roots.slots).await? else { return Ok(BTreeMap::new()); };
        let table = enrollment.interest.table.table_ref();
        let mut slots = BTreeMap::new();
        for prefix in [ReactionAddress::prefix(enrollment.interest.id), ReactionAddress::lane_prefix(enrollment.interest.id)] {
            let (start, end) = rtdb_value::index_key::prefix_range(prefix);
            let stop = (!end.is_empty()).then_some(end.as_slice());
            let keys = RowRange { table: Some(&table), start: &start, end: stop }.fired_keys();
            rtdb_cow_tree::visit(&self.pages, &root, keys, &|_| true, self.memory, |row| {
                let (address, state): (RowAddress, Slots) = decode_envelope(super::ROW_DEADLINE_SLOT_FORMAT, &row.value)?;
                if ReactionAddress::parts(&address.row_key).is_none_or(|(_, id)| id != enrollment.interest.id) {
                    return Err(invalid("The reaction slot differs from its enrollment key"));
                }
                slots.insert(address, state);
                Ok(true)
            }).await?;
        }
        Ok(slots)
    }

    pub(super) async fn stage_reaction_registry(&self, roots: RowDeadlineRoots, historical: RowDeadlineRoots) -> Result<RowDeadlineRoots> {
        let base = self.pages.root(roots.slots).await?;
        let at = self.pages.root(historical.slots).await?;
        let stock_range = vec![BY_ID]..vec![DATABASE_STOCK + 1];
        let mut edits = BTreeMap::new();
        if let Some(base) = &base {
            rtdb_cow_tree::visit(&self.pages, base, stock_range.clone(), &|_| true, self.memory, |row| {
                edits.insert(row.key, None);
                Ok(true)
            }).await?;
        }
        if let Some(at) = &at {
            rtdb_cow_tree::visit(&self.pages, at, stock_range, &|_| true, self.memory, |row| {
                edits.insert(row.key, Some(row.value));
                Ok(true)
            }).await?;
        }
        let slots = self.apply(roots.slots, base.as_ref(), edits).await?;
        Ok(RowDeadlineRoots { slots, ..roots })
    }

    pub(super) async fn enrollment_at(&self, root: Option<&RootRef>, id: Uuid) -> Result<Option<ReactionEnrollment>> {
        let enrollment: Option<ReactionEnrollment> = self.reaction_value(root, id_key(id), ENROLLMENT_FORMAT).await?;
        if enrollment.as_ref().is_some_and(|entry| entry.interest.id != id) {
            return Err(invalid("The reaction enrollment differs from its id key"));
        }
        if let Some(entry) = &enrollment { entry.check()?; }
        Ok(enrollment)
    }

    async fn reaction_value<T: serde::de::DeserializeOwned>(&self, root: Option<&RootRef>, key: Vec<u8>, format: u32) -> Result<Option<T>> {
        let Some(root) = root else { return Ok(None); };
        let rows = rtdb_cow_tree::scan(&self.pages, root, key.clone()..strictly_after(key), self.memory).await?;
        rows.first().map(|row| decode_envelope(format, &row.value)).transpose()
    }

    async fn reaction_stock(&self, root: Option<&RootRef>, principal: [u8; 32]) -> Result<Stock> {
        Ok(Stock {
            owner: self.reaction_value(root, owner_key(principal), STOCK_FORMAT).await?.unwrap_or(0),
            database: self.reaction_value(root, vec![DATABASE_STOCK], STOCK_FORMAT).await?.unwrap_or(0),
        })
    }

    async fn stage_enrollment(
        &self, roots: RowDeadlineRoots, root: Option<&RootRef>, old_or_new: &ReactionEnrollment,
        admit: bool, stock: Stock,
    ) -> Result<RowDeadlineRoots> {
        let table = old_or_new.interest.table.table_ref();
        let id = old_or_new.interest.id;
        let value = admit.then(|| encode_envelope(ENROLLMENT_FORMAT, old_or_new)).transpose()?;
        let selected = admit.then(|| encode_envelope(ENROLLMENT_FORMAT, &id)).transpose()?;
        let mut edits = BTreeMap::from([
            (id_key(id), value),
            (selection_key(&table, id), selected),
            (owner_key(old_or_new.principal), stock_value(stock.owner)?),
            (vec![DATABASE_STOCK], stock_value(stock.database)?),
        ]);
        if admit && stock.database == 1 {
            super::reaction_debt::mark_debt_covered(&mut edits);
        }
        let slots = self.apply(roots.slots, root, edits).await?;
        Ok(RowDeadlineRoots { slots, ..roots })
    }
}

fn absent() -> Anomaly {
    Anomaly::from_code(Kind::Conflict(ConflictKind::Conflict).code(), "The keyed reaction enrollment is absent")
}

struct Stock {
    owner: u32,
    database: u32,
}

fn stock_value(count: u32) -> Result<Option<Vec<u8>>> {
    (count != 0).then(|| encode_envelope(STOCK_FORMAT, &count)).transpose()
}

fn id_key(id: Uuid) -> Vec<u8> {
    let mut key = vec![BY_ID];
    key.extend_from_slice(id.as_bytes());
    key
}

fn table_key(table: &TableRef) -> Vec<u8> {
    let mut key = table_prefix(table);
    key[0] = BY_TABLE;
    key
}

fn selection_key(table: &TableRef, id: Uuid) -> Vec<u8> {
    let mut key = table_key(table);
    key.extend_from_slice(id.as_bytes());
    key
}

fn owner_key(principal: [u8; 32]) -> Vec<u8> {
    let mut key = vec![OWNER_STOCK];
    key.extend_from_slice(&principal);
    key
}

#[cfg(test)]
mod tests {
    use super::*;
    use rtdb_budget::memory::MemoryBudget;
    use rtdb_store::register::{Db, Pool, RegisterStore};
    use rtdb_typed::{model::TableName, submit::reaction::MAX_OWNER_INTERESTS};
    use rtdb_value::error::{BusyKind, ForbiddenKind, Kind};

    #[tokio::test]
    async fn a_reaction_enrollment_charges_its_principal_and_releases_stock_on_withdrawal() {
        let objects = RegisterStore::in_memory();
        let memory = MemoryBudget::new(1 << 22);
        let pool = Pool::new("pool");
        let db = Db(Uuid::from_u128(1));
        let index = RowDeadlineIndex::new(&objects, &memory, &pool, db);
        let table = TableName::new("app", "jobs").unwrap();
        let other_table = TableName::new("app", "orders").unwrap();
        let interest = |id, table: &TableName| ReactionInterest::new(Uuid::from_u128(id), table.clone(), None, None).unwrap();
        let mut roots = RowDeadlineRoots::default();
        for n in 1..=MAX_OWNER_INTERESTS {
            roots = index.stage_reaction_enroll(roots, [1; 32], interest(u128::from(n), &table), Version(u64::from(n))).await.unwrap();
        }
        let new_id = u128::from(MAX_OWNER_INTERESTS) + 1;
        let error = index.stage_reaction_enroll(roots, [1; 32], interest(new_id, &other_table), Version(40)).await.unwrap_err();
        assert!(error.is(&Kind::Busy(BusyKind::Busy)));
        let roots = index.stage_reaction_enroll(roots, [2; 32], interest(new_id, &other_table), Version(40)).await.unwrap();

        let reopened = RowDeadlineIndex::new(&objects, &memory, &pool, db);
        assert_eq!(reopened.reaction_interests(roots, &table.table_ref()).await.unwrap().len(), MAX_OWNER_INTERESTS as usize);
        assert_eq!(reopened.reaction_interests(roots, &other_table.table_ref()).await.unwrap()[0].principal, [2; 32]);
        assert_eq!(reopened.stage_reaction_enroll(roots, [1; 32], interest(1, &table), Version(41)).await.unwrap(), roots);
        let error = reopened.stage_reaction_withdraw(roots, [2; 32], Uuid::from_u128(1)).await.unwrap_err();
        assert!(error.is(&Kind::Forbidden(ForbiddenKind::PermissionDenied)));
        let (roots, removed) = reopened.stage_reaction_withdraw(roots, [1; 32], Uuid::from_u128(1)).await.unwrap();
        assert_eq!(removed.unwrap().enrolled_at, Version(1));
        assert!(reopened.reaction_enrollment(roots, Uuid::from_u128(1)).await.unwrap().is_none());
        reopened.stage_reaction_enroll(roots, [1; 32], interest(new_id + 1, &other_table), Version(42)).await.unwrap();
    }
}

use std::collections::BTreeMap;

use rtdb_format::cow_page::RootRef;
use rtdb_history::row_deadline::{RowAddress, RowRange, Slots, table_prefix};
use rtdb_log::deadline::RowDeadlineRoots;
use rtdb_store::register::{decode_envelope, encode_envelope};
use rtdb_typed::{changes::KeySelector, submit::reaction::{MAX_DATABASE_INTERESTS, ReactionAddress, ReactionInterest, require_stock}};
use rtdb_value::{
    coord::Version,
    error::Result,
    id::TableRef,
};
use serde::{Deserialize, Serialize};
use uuid::Uuid;

use super::{RowDeadlineIndex, cow_tree, invalid, prefix_keys, strictly_after};

const BY_ID: u8 = 5;
const BY_TABLE: u8 = 6;
const OWNER_STOCK: u8 = 7;
const DATABASE_STOCK: u8 = 8;
const FORMAT: u32 = 7;

/// The principal and enrollment version persisted in a deadline root.
#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
pub struct ReactionEnrollment {
    pub principal: [u8; 32],
    pub interest: ReactionInterest,
    pub enrolled_at: Version,
}

impl From<ReactionEnrollment> for rtdb_typed::submit::reaction::AdmittedInterest {
    fn from(entry: ReactionEnrollment) -> Self {
        Self { principal: entry.principal, interest: entry.interest, enrolled_at: entry.enrolled_at }
    }
}

impl ReactionEnrollment {
    pub fn require_principal(&self, principal: [u8; 32]) -> Result<()> {
        rtdb_typed::submit::reaction::require_enroller(self.principal, principal)
    }
}

impl RowDeadlineIndex<'_> {
    /// Reads the enrollments of one table without visiting other tables or any duty slots.
    pub async fn reaction_interests(&self, roots: RowDeadlineRoots, table: &TableRef) -> Result<Vec<ReactionEnrollment>> {
        let Some(root) = self.pages.root(roots.slots).await? else { return Ok(Vec::new()); };
        let mut enrollments = Vec::new();
        cow_tree::visit(&self.pages, &root, prefix_keys(table_key(table)), &|_| true, self.memory, |row| {
            let enrollment: ReactionEnrollment = decode_envelope(FORMAT, &row.value)?;
            if enrollment.interest.table.table_ref() != *table
                || row.key != selection_key(table, enrollment.interest.id)
            {
                return Err(invalid("The reaction enrollment differs from its selector key"));
            }
            enrollment.interest.check()?;
            enrollments.push(enrollment);
            Ok(true)
        }).await?;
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
        cow_tree::visit(&self.pages, &root, prefix_keys(vec![BY_ID]), &|_| true, self.memory, |row| {
            let enrollment: ReactionEnrollment = decode_envelope(FORMAT, &row.value)?;
            if row.key != id_key(enrollment.interest.id) || enrollments.len() >= MAX_DATABASE_INTERESTS as usize {
                return Err(invalid("The reaction registry differs from its admitted stock"));
            }
            enrollment.interest.check()?;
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
        interest.check()?;
        let root = self.pages.root(roots.slots).await?;
        if let Some(prior) = self.enrollment_at(root.as_ref(), interest.id).await? {
            prior.require_principal(principal)?;
            if prior.interest != interest { return Err(rtdb_typed::submit::reaction::interest_conflict()); }
            return Ok(roots);
        }
        let stock = self.reaction_stock(root.as_ref(), principal).await?;
        require_stock(stock.owner, stock.database)?;
        let enrollment = ReactionEnrollment { principal, interest, enrolled_at: at };
        self.stage_enrollment(roots, root.as_ref(), &enrollment, Some(&enrollment), Stock {
            owner: stock.owner + 1,
            database: stock.database + 1,
        }).await
    }

    /// Returns the enrollment whose custody slots must end in the caller's same append.
    pub async fn stage_reaction_withdraw(
        &self, roots: RowDeadlineRoots, principal: [u8; 32], id: Uuid,
    ) -> Result<(RowDeadlineRoots, Option<ReactionEnrollment>)> {
        let root = self.pages.root(roots.slots).await?;
        let Some(enrollment) = self.enrollment_at(root.as_ref(), id).await? else { return Ok((roots, None)); };
        enrollment.require_principal(principal)?;
        let stock = self.reaction_stock(root.as_ref(), principal).await?;
        if stock.owner == 0 || stock.database == 0 {
            return Err(invalid("A reaction enrollment was absent from its quota stock"));
        }
        let next = self.stage_enrollment(roots, root.as_ref(), &enrollment, None, Stock {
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
            cow_tree::visit(&self.pages, &root, keys, &|_| true, self.memory, |row| {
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
            cow_tree::visit(&self.pages, base, stock_range.clone(), &|_| true, self.memory, |row| {
                edits.insert(row.key, None);
                Ok(true)
            }).await?;
        }
        if let Some(at) = &at {
            cow_tree::visit(&self.pages, at, stock_range, &|_| true, self.memory, |row| {
                edits.insert(row.key, Some(row.value));
                Ok(true)
            }).await?;
        }
        let slots = self.apply(roots.slots, base.as_ref(), edits).await?;
        self.restore_reaction_lanes(RowDeadlineRoots { slots, ..roots }, historical).await
    }

    async fn enrollment_at(&self, root: Option<&RootRef>, id: Uuid) -> Result<Option<ReactionEnrollment>> {
        let enrollment: Option<ReactionEnrollment> = self.reaction_value(root, id_key(id)).await?;
        if enrollment.as_ref().is_some_and(|entry| entry.interest.id != id) {
            return Err(invalid("The reaction enrollment differs from its id key"));
        }
        if let Some(entry) = &enrollment { entry.interest.check()?; }
        Ok(enrollment)
    }

    async fn reaction_value<T: serde::de::DeserializeOwned>(&self, root: Option<&RootRef>, key: Vec<u8>) -> Result<Option<T>> {
        let Some(root) = root else { return Ok(None); };
        let rows = cow_tree::scan(&self.pages, root, key.clone()..strictly_after(key), self.memory).await?;
        rows.first().map(|row| decode_envelope(FORMAT, &row.value)).transpose()
    }

    async fn reaction_stock(&self, root: Option<&RootRef>, principal: [u8; 32]) -> Result<Stock> {
        Ok(Stock {
            owner: self.reaction_value(root, owner_key(principal)).await?.unwrap_or(0),
            database: self.reaction_value(root, vec![DATABASE_STOCK]).await?.unwrap_or(0),
        })
    }

    async fn stage_enrollment(
        &self, roots: RowDeadlineRoots, root: Option<&RootRef>, old_or_new: &ReactionEnrollment,
        next: Option<&ReactionEnrollment>, stock: Stock,
    ) -> Result<RowDeadlineRoots> {
        let table = old_or_new.interest.table.table_ref();
        let id = old_or_new.interest.id;
        let value = next.map(|entry| encode_envelope(FORMAT, entry)).transpose()?;
        let edits = BTreeMap::from([
            (id_key(id), value.clone()),
            (selection_key(&table, id), value),
            (owner_key(old_or_new.principal), stock_value(stock.owner)?),
            (vec![DATABASE_STOCK], stock_value(stock.database)?),
        ]);
        let slots = self.apply(roots.slots, root, edits).await?;
        Ok(RowDeadlineRoots { slots, ..roots })
    }
}

struct Stock {
    owner: u32,
    database: u32,
}

fn stock_value(count: u32) -> Result<Option<Vec<u8>>> {
    (count != 0).then(|| encode_envelope(FORMAT, &count)).transpose()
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

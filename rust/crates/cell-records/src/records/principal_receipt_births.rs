//! Control resolves a full key in its authenticated actor's namespace before first admission.

use rtdb_trust::actor::{Purpose, digest};
use rtdb_value::{error::{Anomaly, Result}, ordered_hex::hex_bytes, timestamp::Timestamp};
use rtdb_domain::{names::CellName, tenant::TenantSelector};
use serde::{Deserialize, Serialize};

use super::{CasOutcome, Cell, ControlFamily, ControlRecords, Db, Pool, Register, RegisterKey};

#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ReceiptBirth {
    database: Db,
    feed_key: Vec<u8>,
    retry_horizon: RetryHorizon,
    first_claim: u64,
    namespace: [u8; 32],
    anchor: rtdb_value::id::Place,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq, Serialize, Deserialize)]
enum RetryHorizon {
    Unbounded,
    At(Timestamp),
}

impl ReceiptBirth {
    pub fn new(database: Db, feed_key: Vec<u8>, not_after: Option<Timestamp>,
        first_claim: u64, namespace: [u8; 32], anchor: rtdb_value::id::Place,
    ) -> Result<Self> {
        let target = Self { database, feed_key, first_claim, namespace, anchor, retry_horizon: not_after.map_or(RetryHorizon::Unbounded, RetryHorizon::At) };
        if !target.valid() {
            return Err(not_admitted());
        }
        Ok(target)
    }

    pub fn database(&self) -> Db { self.database }

    pub fn feed_key(&self) -> &[u8] { &self.feed_key }

    pub fn not_after(&self) -> Option<Timestamp> {
        match self.retry_horizon {
            RetryHorizon::Unbounded => None,
            RetryHorizon::At(cutoff) => Some(cutoff),
        }
    }

    pub fn first_claim(&self) -> u64 { self.first_claim }
    pub fn namespace(&self) -> [u8; 32] { self.namespace }
    pub fn anchor(&self) -> rtdb_value::id::Place { self.anchor }

    pub fn retired(&self, position: u64, lower: Timestamp) -> bool {
        position >= self.first_claim && self.not_after().is_some_and(|end| lower > end)
    }

    fn valid(&self) -> bool {
        !self.database.0.is_nil() && (1..=rtdb_log::feed_key::MAX_FEED_KEY).contains(&self.feed_key.len())
    }
}

/// A claim attributable to the node's authenticated actor, never taken from a client envelope.
#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ReceiptBirthOwner {
    actor: TenantSelector,
    issued_key: Vec<u8>,
}

impl ReceiptBirthOwner {
    pub fn new(actor: TenantSelector, issued_key: Vec<u8>) -> Self {
        Self { actor, issued_key }
    }

    pub fn key(&self, cell: &Cell) -> Result<RegisterKey> {
        let realm = CellName::try_from(cell.as_str().to_owned())?;
        if self.actor.member_in(&realm).is_none() {
            return Err(not_admitted());
        }
        rtdb_tx::ledger::RetryKey::validate_client(&self.issued_key)?;
        let owner = digest(Purpose::ReceiptOwner, &self.actor);
        ControlFamily::PrincipalReceiptBirth.key(cell.as_str(), &[&hex_bytes(&owner), &hex_bytes(&self.issued_key)])
    }

    async fn claim<T>(&self, control: &ControlRecords, cell: &Cell, prepared: Result<T>) -> Result<T> {
        let actor = digest(Purpose::TerminalRevocation, &self.actor);
        control.claim_with_terminal_revocations(cell, |snapshot| {
            if snapshot.get(&actor).is_some() { return Err(not_admitted()); }
            prepared
        }).await.map_err(Anomaly::with_prior_use_unknown)
    }
}

#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct ReceiptBirthRow {
    owner: ReceiptBirthOwner,
    birth: ReceiptBirth,
}

impl ControlRecords {
    fn receipt_births(&self) -> Register<ReceiptBirthRow> {
        self.store().family(ControlFamily::PrincipalReceiptBirth.declaration())
    }

    pub async fn receipt_birth(&self, cell: &Cell, owner: &ReceiptBirthOwner) -> Result<Option<ReceiptBirth>> {
        let key = owner.key(cell)?;
        owner.claim(self, cell, Ok(())).await?;
        let prepared = read_birth(&self.receipt_births(), &key, owner).await;
        owner.claim(self, cell, prepared).await
    }

    /// Only the serving pool can attest the original log's witnessed lower bound.
    /// A concurrent replacement never inherits evidence from the row we read.
    pub async fn retire_receipt_birth(
        &self, cell: &Cell, owner: &ReceiptBirthOwner, pool: &Pool, expected: &ReceiptBirth, position: u64, lower: Timestamp,
    ) -> Result<Option<ReceiptBirth>> {
        let key = owner.key(cell)?;
        owner.claim(self, cell, Ok(())).await?;
        let register = self.receipt_births();
        let prepared = async {
            if !expected.retired(position, lower)
                || !self.read_route(cell, expected.database).await?.is_some_and(|route| route.value.pool == *pool)
            {
                return Err(unknown_birth());
            }
            if let Some(row) = register.read(&key).await?
                && row.value.owner == *owner && row.value.birth == *expected
            {
                let actor = digest(Purpose::TerminalRevocation, &owner.actor);
                self.order_with_terminal_revocations(cell, |snapshot| {
                    if snapshot.get(&actor).is_some() { return Err(not_admitted()); }
                    Ok(register.delete_tagged(&key, &row.tag))
                }).await?;
            }
            read_birth(&register, &key, owner).await
        }.await.map_err(Anomaly::with_prior_use_unknown);
        owner.claim(self, cell, prepared).await
    }

    pub async fn bind_receipt_birth(
        &self, cell: &Cell, owner: ReceiptBirthOwner, birth: ReceiptBirth, pool: &Pool,
    ) -> Result<ReceiptBirth> {
        let key = owner.key(cell)?;
        owner.claim(self, cell, Ok(())).await?;
        let register = self.receipt_births();
        let prepared = async {
            if let Some(original) = read_birth(&register, &key, &owner).await? {
                return Ok(original);
            }

            let realm = CellName::try_from(cell.as_str().to_owned())?;
            let binding = self.binding(cell, birth.database).await?.ok_or_else(not_admitted)?;
            if !birth.valid() || birth.feed_key != rtdb_log::feed_key::at_birth(&binding.birth.feed_key, birth.database.0)
                || !binding.access.admits(owner.actor.member_in(&realm))
                || !self.read_route(cell, birth.database).await?.is_some_and(|route| route.value.pool == *pool)
            {
                return Err(not_admitted());
            }

            let actor = digest(Purpose::TerminalRevocation, &owner.actor);
            let row = ReceiptBirthRow { owner: owner.clone(), birth };
            let created = self.order_with_terminal_revocations(cell, |snapshot| {
                if snapshot.get(&actor).is_some() { return Err(not_admitted()); }
                Ok(register.create(&key, &row))
            }).await.map_err(Anomaly::with_prior_use_unknown)?;
            match created {
                CasOutcome::Applied(_) => Ok(row.birth),
                CasOutcome::Conflict => read_birth(&register, &key, &owner).await?.ok_or_else(unknown_birth),
            }
        }.await;
        owner.claim(self, cell, prepared).await
    }
}

async fn read_birth(
    register: &Register<ReceiptBirthRow>, key: &RegisterKey, owner: &ReceiptBirthOwner,
) -> Result<Option<ReceiptBirth>> {
    let Some(row) = register.read(key).await.map_err(Anomaly::with_prior_use_unknown)? else { return Ok(None) };
    if row.value.owner != *owner || !row.value.birth.valid() {
        return Err(unknown_birth());
    }
    Ok(Some(row.value.birth))
}

fn not_admitted() -> Anomaly {
    Anomaly::from_code(crate::errors::ACCESS_DENIED, "Receipt birth is unavailable to this actor").with_prior_use_unknown()
}

fn unknown_birth() -> Anomaly {
    Anomaly::from_code(rtdb_store::errors::STORE, "The original receipt birth cannot be established").with_prior_use_unknown()
}

#[cfg(test)]
mod tests {
    use rtdb_database::attached::TenantAccess;
    use rtdb_store::register::{RegisterStore, encode_envelope};
    use uuid::Uuid;

    use super::*;

    fn owner(subject: &str, key: u8) -> ReceiptBirthOwner { incarnate(subject, 1, key) }

    fn incarnate(subject: &str, incarnation: u8, key: u8) -> ReceiptBirthOwner {
        ReceiptBirthOwner::new(TenantSelector::Local {
            realm: CellName::try_from("c1".to_owned()).unwrap(), subject: subject.to_owned(),
            incarnation: rtdb_domain::tenant::AccountIncarnation::from_bytes([incarnation; 16]),
        }, vec![key; 16])
    }

    async fn publish(records: &ControlRecords, cell: &Cell, pool: &Pool, id: u128, name: &str) -> ReceiptBirth {
        let database = Db(Uuid::from_u128(id));
        let mut birth = super::super::NamedRecord::new(name);
        birth.birth_access = Some(TenantAccess::for_local(CellName::try_from("c1".to_owned()).unwrap(), "ada", rtdb_domain::tenant::AccountIncarnation::from_bytes([1; 16])).unwrap());
        records.create_named(cell, database, &birth).await.unwrap().applied().unwrap();
        records.claim_route(cell, name, pool, database, false).await.unwrap();
        ReceiptBirth::new(database, database.0.as_bytes().to_vec(), None, 7, [1; 32], rtdb_value::id::Place::Home).unwrap()
    }

    #[tokio::test]
    async fn a_rebound_name_does_not_replace_the_original_principal_key_birth() {
        let records = ControlRecords::on(RegisterStore::in_memory());
        let cell = Cell::new("c1");
        let pool = Pool::new("p1");
        let owner = owner("ada", 1);
        let original = publish(&records, &cell, &pool, 1, "orders").await;
        assert_eq!(records.receipt_birth(&cell, &owner).await.unwrap(), None);
        assert_eq!(records.bind_receipt_birth(&cell, owner.clone(), original.clone(), &pool).await.unwrap(), original);

        let replacement = publish(&records, &cell, &pool, 2, "orders").await;
        assert_ne!(replacement, original);
        assert_eq!(records.receipt_birth(&cell, &owner).await.unwrap(), Some(original.clone()));
        assert_eq!(records.bind_receipt_birth(&cell, owner, replacement, &pool).await.unwrap(), original);
    }

    /// N-L2 (I3): the next holder of a name meets no binding its predecessor made under the same key, and binds its own.
    #[tokio::test]
    async fn a_reassigned_name_neither_reads_nor_occupies_its_predecessors_binding() {
        let records = ControlRecords::on(RegisterStore::in_memory());
        let cell = Cell::new("c1");
        let pool = Pool::new("p1");
        let (first, second) = (incarnate("ada", 1, 1), incarnate("ada", 2, 1));
        let original = publish(&records, &cell, &pool, 1, "orders").await;
        records.bind_receipt_birth(&cell, first.clone(), original.clone(), &pool).await.unwrap();
        assert_eq!(records.receipt_birth(&cell, &second).await.unwrap(), None);
        let own = publish(&records, &cell, &pool, 2, "accounts").await;
        assert_eq!(records.bind_receipt_birth(&cell, second.clone(), own.clone(), &pool).await.unwrap(), own);
        assert_eq!(records.receipt_birth(&cell, &second).await.unwrap(), Some(own));
        assert_eq!(records.receipt_birth(&cell, &first).await.unwrap(), Some(original));
    }

    #[tokio::test]
    async fn racing_births_for_one_key_both_observe_the_same_selection() {
        let records = ControlRecords::on(RegisterStore::in_memory());
        let cell = Cell::new("c1");
        let pool = Pool::new("p1");
        let owner = owner("ada", 2);
        let a = publish(&records, &cell, &pool, 1, "orders").await;
        let b = publish(&records, &cell, &pool, 2, "accounts").await;
        let a = ReceiptBirth::new(a.database(), a.feed_key, Some(Timestamp(10)), 7, [1; 32], rtdb_value::id::Place::Home).unwrap();
        let b = ReceiptBirth::new(b.database(), b.feed_key, Some(Timestamp(20)), 7, [1; 32], rtdb_value::id::Place::Home).unwrap();
        let (left, right) = tokio::join!(
            records.bind_receipt_birth(&cell, owner.clone(), a.clone(), &pool),
            records.bind_receipt_birth(&cell, owner.clone(), b.clone(), &pool),
        );
        let left = left.unwrap();
        assert_eq!(left, right.unwrap());
        assert!([a, b].contains(&left));
        assert_eq!(records.receipt_birth(&cell, &owner).await.unwrap(), Some(left));
    }

    #[tokio::test]
    async fn a_retry_cannot_extend_remove_or_introduce_a_horizon() {
        let store = RegisterStore::in_memory();
        let records = ControlRecords::on(store.clone());
        let cell = Cell::new("c1");
        let pool = Pool::new("p1");
        let birth = publish(&records, &cell, &pool, 1, "orders").await;
        for (key, first_horizon) in [(1, Some(Timestamp(100))), (2, None)] {
            let holder = owner("ada", key);
            let first = ReceiptBirth::new(birth.database(), birth.feed_key().to_vec(), first_horizon, 7, [1; 32], rtdb_value::id::Place::Home).unwrap();
            let selected = records.bind_receipt_birth(&cell, holder.clone(), first.clone(), &pool).await.unwrap();
            assert_eq!(selected.not_after(), first_horizon);

            let reopened = ControlRecords::on(store.clone());
            for retry_horizon in [None, Some(Timestamp(200))] {
                let retry = ReceiptBirth::new(birth.database(), birth.feed_key().to_vec(), retry_horizon, 7, [1; 32], rtdb_value::id::Place::Home).unwrap();
                assert_eq!(reopened.bind_receipt_birth(&cell, holder.clone(), retry, &pool).await.unwrap(), first);
                assert_eq!(reopened.receipt_birth(&cell, &holder).await.unwrap().unwrap().not_after(), first_horizon);
            }
        }
    }

    #[tokio::test]
    async fn retirement_requires_the_original_claim_floor_and_strictly_later_ordered_time() {
        let records = ControlRecords::on(RegisterStore::in_memory());
        let cell = Cell::new("c1");
        let pool = Pool::new("p1");
        let holder = owner("ada", 1);
        let mut birth = publish(&records, &cell, &pool, 1, "orders").await;
        assert!(!birth.retired(8, Timestamp::MAX));
        birth.retry_horizon = RetryHorizon::At(Timestamp(100));
        records.bind_receipt_birth(&cell, holder.clone(), birth.clone(), &pool).await.unwrap();
        for (position, lower) in [(6, 101), (7, 100)] {
            assert!(records.retire_receipt_birth(&cell, &holder, &pool, &birth, position, Timestamp(lower)).await.is_err());
            assert_eq!(records.receipt_birth(&cell, &holder).await.unwrap(), Some(birth.clone()));
        }
        assert_eq!(records.retire_receipt_birth(&cell, &holder, &pool, &birth, 8, Timestamp(101)).await.unwrap(), None);
        let next = publish(&records, &cell, &pool, 2, "orders").await;
        assert_eq!(records.bind_receipt_birth(&cell, holder.clone(), next.clone(), &pool).await.unwrap(), next);
        assert_eq!(records.retire_receipt_birth(&cell, &holder, &pool, &birth, 8, Timestamp(101)).await.unwrap(), Some(next));
    }

    #[tokio::test]
    async fn a_previous_binding_format_is_indeterminate() {
        let records = ControlRecords::on(RegisterStore::in_memory());
        let cell = Cell::new("c1");
        let pool = Pool::new("p1");
        let holder = owner("ada", 1);
        let original = publish(&records, &cell, &pool, 1, "orders").await;
        let row = serde_json::json!({
            "owner": &holder,
            "birth": { "database": original.database(), "feed_key": original.feed_key() }
        });
        let legacy = encode_envelope(1, &row).unwrap();
        let key = holder.key(&cell).unwrap();
        records.store().create(key.as_str(), legacy).await.unwrap().applied().unwrap();

        let lookup = records.receipt_birth(&cell, &holder).await.unwrap_err();
        let claim = records.bind_receipt_birth(&cell, holder, original, &pool).await.unwrap_err();
        for error in [lookup, claim] {
            assert_eq!(error.code, rtdb_store::errors::FORMAT_UNSUPPORTED);
            assert!(error.prior_use_unknown());
        }
    }

    #[tokio::test]
    async fn another_actor_cannot_observe_a_key_or_bind_the_private_birth() {
        let records = ControlRecords::on(RegisterStore::in_memory());
        let cell = Cell::new("c1");
        let pool = Pool::new("p1");
        let original = publish(&records, &cell, &pool, 1, "orders").await;
        let substitute = ReceiptBirth::new(original.database(), vec![9], None, 7, [1; 32], rtdb_value::id::Place::Home).unwrap();
        let denied = records.bind_receipt_birth(&cell, owner("ada", 1), substitute, &pool).await.unwrap_err();
        assert!(denied.prior_use_unknown());
        records.bind_receipt_birth(&cell, owner("ada", 1), original.clone(), &pool).await.unwrap();
        assert_eq!(records.receipt_birth(&cell, &owner("basil", 1)).await.unwrap(), None);
        assert_eq!(records.receipt_birth(&cell, &owner("basil", 2)).await.unwrap(), None);

        let unavailable = ReceiptBirth::new(Db(Uuid::from_u128(2)), vec![1], None, 7, [1; 32], rtdb_value::id::Place::Home).unwrap();
        let hidden = records.bind_receipt_birth(&cell, owner("basil", 1), original, &pool).await.unwrap_err();
        let absent = records.bind_receipt_birth(&cell, owner("basil", 1), unavailable, &pool).await.unwrap_err();
        assert_eq!((hidden.code, hidden.message), (absent.code, absent.message));
        assert_eq!(records.receipt_birth(&cell, &owner("basil", 1)).await.unwrap(), None);
    }

    #[tokio::test]
    async fn a_revoked_actor_cannot_claim_a_prepared_receipt_birth_or_miss() {
        let records = ControlRecords::on(RegisterStore::in_memory());
        let cell = Cell::new("c1");
        let pool = Pool::new("p1");
        let holder = owner("ada", 1);
        let original = publish(&records, &cell, &pool, 1, "orders").await;
        records.bind_receipt_birth(&cell, holder.clone(), original.clone(), &pool).await.unwrap();
        let prepared = records.receipt_birth(&cell, &holder).await.unwrap();
        assert_eq!(prepared.as_ref(), Some(&original));
        let absent = owner("ada", 2);
        assert_eq!(records.receipt_birth(&cell, &absent).await.unwrap(), None);

        records.revoke_principal(&cell, digest(Purpose::TerminalRevocation, &holder.actor)).await.unwrap();
        let withheld = holder.claim(&records, &cell, Ok(prepared)).await.unwrap_err();
        let withheld_miss = absent.claim(&records, &cell, Ok(None::<ReceiptBirth>)).await.unwrap_err();
        for error in [withheld, withheld_miss] {
            assert_eq!(error.code, crate::errors::ACCESS_DENIED);
            assert!(error.prior_use_unknown());
        }
        assert!(records.bind_receipt_birth(&cell, absent, original, &pool).await.unwrap_err().prior_use_unknown());
        assert_eq!(records.receipt_birth(&cell, &owner("basil", 1)).await.unwrap(), None);
        let key = holder.key(&cell).unwrap();
        assert!(read_birth(&records.receipt_births(), &key, &holder).await.unwrap().is_some());
    }
}

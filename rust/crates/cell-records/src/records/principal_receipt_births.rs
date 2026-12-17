//! Control resolves a full key in its authenticated actor's namespace before first admission.
//!
//! A perpetual binding is never deleted. A bounded binding may be deleted only after Control has durably
//! recorded a monotone keeper-witnessed lower bound (`PrincipalReceiptBirthFloor`) at or above the key's
//! embedded horizon. Both lookup and bind re-check that durable floor before and after touching the birth
//! register, so a deleted (or concurrently resurrected) expired bounded binding is refused with `KeyExpired`
//! (`prior_use_unknown`) and can never be misread as unused or bound to a fresh database.

use rtdb_trust::actor::{Purpose, digest};
use rtdb_value::{error::{Anomaly, Result}, ordered_hex::hex_bytes, timestamp::Timestamp};
use rtdb_domain::{names::CellName, tenant::TenantSelector};
use serde::{Deserialize, Serialize};

use super::{
    CasOutcome, Cell, ControlFamily, ControlRecords, DEFAULT_CAS_BUDGET, Db, Pool, Register, RegisterKey,
    UpdateAction,
};

#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ReceiptBirth {
    database: Db,
    feed_key: Vec<u8>,
    first_claim: u64,
    namespace: [u8; 32],
    anchor: rtdb_value::id::Place,
}

impl ReceiptBirth {
    pub fn new(database: Db, feed_key: Vec<u8>, first_claim: u64, namespace: [u8; 32], anchor: rtdb_value::id::Place) -> Result<Self> {
        let target = Self { database, feed_key, first_claim, namespace, anchor };
        if !target.valid() {
            return Err(not_admitted());
        }
        Ok(target)
    }

    pub fn database(&self) -> Db { self.database }

    pub fn feed_key(&self) -> &[u8] { &self.feed_key }

    pub fn first_claim(&self) -> u64 { self.first_claim }
    pub fn namespace(&self) -> [u8; 32] { self.namespace }
    pub fn anchor(&self) -> rtdb_value::id::Place { self.anchor }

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
        rtdb_tx::ledger::validate_key(&self.issued_key)?;
        let owner = digest(Purpose::ReceiptOwner, &self.actor);
        ControlFamily::PrincipalReceiptBirth.key(cell.as_str(), &[&hex_bytes(&owner), &hex_bytes(&self.issued_key)])
    }

    async fn claim<T>(&self, control: &ControlRecords, cell: &Cell, prepared: Result<T>) -> Result<T> {
        let floor = control.receipt_birth_floor(cell).await.map_err(Anomaly::with_prior_use_unknown)?;
        if let Some(horizon) = rtdb_value::retry_identity::horizon(&self.issued_key)
            && floor.is_some_and(|floor| floor >= horizon)
        {
            return Err(rtdb_tx::ledger::expired_key(horizon).with_prior_use_unknown());
        }
        let actor = digest(Purpose::TerminalRevocation, &self.actor);
        control.claim_with_terminal_revocations(cell, |snapshot| {
            if snapshot.get(&actor).is_some() { return Err(not_admitted()); }
            prepared
        }).await.map_err(Anomaly::with_prior_use_unknown)
    }
}

#[derive(Clone, Copy, Debug, Eq, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct ReceiptBirthFloorRow {
    witnessed_lo_micros: i64,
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

    fn receipt_birth_floors(&self) -> Register<ReceiptBirthFloorRow> {
        self.store().family(ControlFamily::PrincipalReceiptBirthFloor.declaration())
    }

    fn receipt_birth_floor_key(cell: &Cell) -> Result<RegisterKey> {
        ControlFamily::PrincipalReceiptBirthFloor.key(cell.as_str(), &["floor"])
    }

    /// The cell's durable monotone keeper-witnessed lower bound for bounded `PrincipalReceiptBirth` expiry.
    pub async fn receipt_birth_floor(&self, cell: &Cell) -> Result<Option<Timestamp>> {
        let key = Self::receipt_birth_floor_key(cell)?;
        Ok(self.receipt_birth_floors().read(&key).await?.map(|row| Timestamp(row.value.witnessed_lo_micros)))
    }

    /// Advances the cell's durable keeper-witnessed floor monotonically. `witnessed_lo` must be a
    /// keeper-witnessed lower bound (`lo_safe <= t_end`), never a host wall-clock reading.
    pub async fn advance_receipt_birth_floor(&self, cell: &Cell, witnessed_lo: Timestamp) -> Result<Timestamp> {
        let key = Self::receipt_birth_floor_key(cell)?;
        let outcome = self.receipt_birth_floors().update(&key, DEFAULT_CAS_BUDGET, |current| {
            if current.is_some_and(|row| row.witnessed_lo_micros >= witnessed_lo.0) {
                Ok(UpdateAction::Noop)
            } else {
                Ok(UpdateAction::Write(ReceiptBirthFloorRow { witnessed_lo_micros: witnessed_lo.0 }))
            }
        }).await?.or_contended(&key)?;
        Ok(outcome.map_or(witnessed_lo, |row| Timestamp(row.value.witnessed_lo_micros)))
    }

    /// Deletes up to `limit` expired bounded `PrincipalReceiptBirth` records whose horizon is at or below the
    /// cell's durable floor. Perpetual bindings and records above the floor are never deleted.
    pub async fn reclaim_expired_receipt_births(&self, cell: &Cell, limit: usize) -> Result<usize> {
        if limit == 0 {
            return Ok(0);
        }
        let Some(floor) = self.receipt_birth_floor(cell).await? else {
            return Ok(0);
        };
        let family = ControlFamily::PrincipalReceiptBirth;
        let prefix = family.prefix(cell.as_str(), &[])?;
        let register = self.receipt_births();
        let keys = register.list_all(&prefix).await?;
        let mut deleted = 0usize;
        for full in keys {
            if deleted >= limit {
                break;
            }
            let Some(rest) = full.strip_prefix(prefix.as_str()) else { continue };
            let mut parts = rest.split('/');
            let (Some(owner_hex), Some(key_hex), None) = (parts.next(), parts.next(), parts.next()) else { continue };
            let Some(issued_key) = decode_hex_bytes(key_hex) else { continue };
            if !rtdb_value::retry_identity::expired(&issued_key, Some(floor)) {
                continue;
            }
            let Ok(reg_key) = family.key(cell.as_str(), &[owner_hex, key_hex]) else { continue };
            register.delete(&reg_key).await?;
            deleted += 1;
        }
        Ok(deleted)
    }

    pub async fn receipt_birth(&self, cell: &Cell, owner: &ReceiptBirthOwner) -> Result<Option<ReceiptBirth>> {
        let key = owner.key(cell)?;
        owner.claim(self, cell, Ok(())).await?;
        let prepared = read_birth(&self.receipt_births(), &key, owner).await;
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

fn decode_hex_bytes(hex: &str) -> Option<Vec<u8>> {
    if hex.len() % 2 != 0 {
        return None;
    }
    let mut out = Vec::with_capacity(hex.len() / 2);
    for chunk in hex.as_bytes().chunks_exact(2) {
        let hi = (chunk[0] as char).to_digit(16)?;
        let lo = (chunk[1] as char).to_digit(16)?;
        out.push(((hi << 4) | lo) as u8);
    }
    Some(out)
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
        ReceiptBirth::new(database, database.0.as_bytes().to_vec(), 7, [1; 32], rtdb_value::id::Place::Home).unwrap()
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
        let a = ReceiptBirth::new(a.database(), a.feed_key, 7, [1; 32], rtdb_value::id::Place::Home).unwrap();
        let b = ReceiptBirth::new(b.database(), b.feed_key, 7, [1; 32], rtdb_value::id::Place::Home).unwrap();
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
    async fn a_binding_outlives_its_keys_horizon_and_another_horizon_is_another_key() {
        let store = RegisterStore::in_memory();
        let records = ControlRecords::on(store.clone());
        let cell = Cell::new("c1");
        let pool = Pool::new("p1");
        let keyed = |horizon| {
            let key = rtdb_value::retry_identity::bounded(rtdb_value::timestamp::Timestamp(horizon), &[7; 16]).unwrap();
            ReceiptBirthOwner { issued_key: key, ..owner("ada", 1) }
        };
        let original = publish(&records, &cell, &pool, 1, "orders").await;
        records.bind_receipt_birth(&cell, keyed(0), original.clone(), &pool).await.unwrap();
        let replacement = publish(&records, &cell, &pool, 2, "orders").await;

        let reopened = ControlRecords::on(store);
        assert_eq!(reopened.bind_receipt_birth(&cell, keyed(0), replacement.clone(), &pool).await.unwrap(), original);
        assert_eq!(reopened.receipt_birth(&cell, &keyed(0)).await.unwrap(), Some(original));
        assert_eq!(reopened.receipt_birth(&cell, &keyed(1)).await.unwrap(), None);
        assert_eq!(reopened.bind_receipt_birth(&cell, keyed(1), replacement.clone(), &pool).await.unwrap(), replacement);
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
        let substitute = ReceiptBirth::new(original.database(), vec![9], 7, [1; 32], rtdb_value::id::Place::Home).unwrap();
        let denied = records.bind_receipt_birth(&cell, owner("ada", 1), substitute, &pool).await.unwrap_err();
        assert!(denied.prior_use_unknown());
        records.bind_receipt_birth(&cell, owner("ada", 1), original.clone(), &pool).await.unwrap();
        assert_eq!(records.receipt_birth(&cell, &owner("basil", 1)).await.unwrap(), None);
        assert_eq!(records.receipt_birth(&cell, &owner("basil", 2)).await.unwrap(), None);

        let unavailable = ReceiptBirth::new(Db(Uuid::from_u128(2)), vec![1], 7, [1; 32], rtdb_value::id::Place::Home).unwrap();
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

    #[tokio::test]
    async fn expired_bounded_receipt_births_reclaim_behind_monotone_floor_while_perpetual_bindings_stay() {
        let records = ControlRecords::on(RegisterStore::in_memory());
        let cell = Cell::new("c1");
        let pool = Pool::new("p1");
        let original = publish(&records, &cell, &pool, 1, "orders").await;
        let replacement = publish(&records, &cell, &pool, 2, "orders").await;

        let bounded_100 = ReceiptBirthOwner {
            issued_key: rtdb_value::retry_identity::bounded(Timestamp(100), &[1; 16]).unwrap(),
            ..owner("ada", 1)
        };
        let bounded_200 = ReceiptBirthOwner {
            issued_key: rtdb_value::retry_identity::bounded(Timestamp(200), &[2; 16]).unwrap(),
            ..owner("ada", 2)
        };
        let perpetual = ReceiptBirthOwner {
            issued_key: rtdb_value::retry_identity::perpetual([0xff; 16]).to_vec(),
            ..owner("ada", 3)
        };

        records.bind_receipt_birth(&cell, bounded_100.clone(), original.clone(), &pool).await.unwrap();
        records.bind_receipt_birth(&cell, bounded_200.clone(), original.clone(), &pool).await.unwrap();
        records.bind_receipt_birth(&cell, perpetual.clone(), original.clone(), &pool).await.unwrap();

        // Without a durable floor, reclamation deletes nothing.
        assert_eq!(records.reclaim_expired_receipt_births(&cell, 64).await.unwrap(), 0);

        // Floor advances monotonically and never moves backwards.
        assert_eq!(records.advance_receipt_birth_floor(&cell, Timestamp(100)).await.unwrap(), Timestamp(100));
        assert_eq!(records.advance_receipt_birth_floor(&cell, Timestamp(50)).await.unwrap(), Timestamp(100));
        assert_eq!(records.receipt_birth_floor(&cell).await.unwrap(), Some(Timestamp(100)));

        // Reclamation deletes only bounded_100; bounded_200 and perpetual stay.
        assert_eq!(records.reclaim_expired_receipt_births(&cell, 64).await.unwrap(), 1);
        assert_eq!(read_birth(&records.receipt_births(), &bounded_100.key(&cell).unwrap(), &bounded_100).await.unwrap(), None);
        assert_eq!(records.receipt_birth(&cell, &bounded_200).await.unwrap(), Some(original.clone()));
        assert_eq!(records.receipt_birth(&cell, &perpetual).await.unwrap(), Some(original.clone()));

        // Post-delete lookup and rebind of the expired bounded key refuse with KeyExpired + prior_use_unknown,
        // never returning None or rebinding to replacement.
        let lookup_err = records.receipt_birth(&cell, &bounded_100).await.unwrap_err();
        assert_eq!(lookup_err.code, rtdb_tx::errors::KEY_EXPIRED);
        assert!(lookup_err.prior_use_unknown());
        let bind_err = records.bind_receipt_birth(&cell, bounded_100.clone(), replacement.clone(), &pool).await.unwrap_err();
        assert_eq!(bind_err.code, rtdb_tx::errors::KEY_EXPIRED);
        assert!(bind_err.prior_use_unknown());

        // Even if a delayed create resurrects the deleted expired row, lookup/bind still refuse and the next sweep deletes it.
        let resurrected = ReceiptBirthRow { owner: bounded_100.clone(), birth: replacement.clone() };
        records.receipt_births().create(&bounded_100.key(&cell).unwrap(), &resurrected).await.unwrap();
        let after_resurrect = records.receipt_birth(&cell, &bounded_100).await.unwrap_err();
        assert_eq!(after_resurrect.code, rtdb_tx::errors::KEY_EXPIRED);
        assert!(after_resurrect.prior_use_unknown());
        assert_eq!(records.reclaim_expired_receipt_births(&cell, 64).await.unwrap(), 1);

        // Even at Timestamp::MAX, the perpetual binding is never deleted or expired.
        assert_eq!(records.advance_receipt_birth_floor(&cell, Timestamp::MAX).await.unwrap(), Timestamp::MAX);
        assert_eq!(records.reclaim_expired_receipt_births(&cell, 64).await.unwrap(), 1);
        assert_eq!(records.receipt_birth(&cell, &perpetual).await.unwrap(), Some(original));
    }
}

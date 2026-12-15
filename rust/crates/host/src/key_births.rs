//! A pool node's view of the cell's principal-scoped key bindings: the private Control birth-claim frames, called on
//! behalf of the node's authenticated principal before a name-only keyed request constructs its receipt identity.

use std::sync::Arc;

use rtdb_auth::Principal;
use rtdb_cell::peer::control_client::ControlLifecycleClient;
use rtdb_cell_records::records::{ControlRecords, ReceiptBirth};
use rtdb_native_api::grpc::{KeyBirths, KeyOrigin};
use rtdb_store::register::{Cell, Db};
use rtdb_value::{error::{Anomaly, Result}, timestamp::Timestamp};
use uuid::Uuid;

pub(crate) struct ControlKeyBirths {
    control: Arc<ControlLifecycleClient>,
    records: ControlRecords,
    cell: Cell,
}

impl ControlKeyBirths {
    pub(crate) fn new(control: Arc<ControlLifecycleClient>, records: ControlRecords, cell: Cell) -> Self {
        Self { control, records, cell }
    }

    /// The exact birth of `database` as Control's binding records it, which a first claim must name.
    async fn current(&self, database: Db, not_after: Option<Timestamp>) -> Result<ReceiptBirth> {
        let named = self.records.named(&self.cell, database).await?
            .ok_or_else(|| Anomaly::gone("The pool has no binding for this database"))?;
        ReceiptBirth::new(database, rtdb_log::feed_key::at_birth(&named.value.feed_key, database.0), not_after)
    }
}

/// A principal without a stable actor (a named development account) owns no key namespace Control can bind, so a
/// name-only keyed request from it is refused before any effect rather than admitted unbound.
fn unbindable() -> Anomaly {
    Anomaly::from_code(rtdb_cell_records::errors::ACCESS_DENIED, "A keyed request requires a stable authenticated actor")
}

fn origin(original: Option<&ReceiptBirth>, database: Db, feed_key: Option<&[u8]>) -> KeyOrigin {
    match original {
        None => KeyOrigin::Unbound,
        Some(original) if original.database() == database && feed_key.is_none_or(|key| original.feed_key() == key) => KeyOrigin::Current,
        Some(_) => KeyOrigin::Rebound,
    }
}

#[async_trait::async_trait]
impl KeyBirths for ControlKeyBirths {
    async fn bind(&self, principal: &Principal, key: &[u8], database: [u8; 16], not_after: Option<Timestamp>) -> Result<KeyOrigin> {
        let actor = principal.tenant_member().ok_or_else(unbindable)?;
        let database = Db(Uuid::from_bytes(database));
        let current = self.current(database, not_after).await?;
        let original = self.control.bind_original_receipt_birth(actor, key, current.clone()).await?;
        Ok(origin(Some(&original), database, Some(current.feed_key())))
    }

    async fn resolve(&self, principal: &Principal, key: &[u8], database: [u8; 16]) -> Result<KeyOrigin> {
        let actor = principal.tenant_member().ok_or_else(unbindable)?;
        let original = self.control.original_receipt_birth(actor, key).await?;
        Ok(origin(original.as_ref(), Db(Uuid::from_bytes(database)), None))
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_key_bound_to_another_birth_of_the_name_is_rebound_and_an_absent_binding_is_unbound() -> Result<()> {
        let here = Db(Uuid::from_bytes([1; 16]));
        let there = Db(Uuid::from_bytes([2; 16]));
        let birth = ReceiptBirth::new(here, vec![1; 16], None)?;
        assert_eq!(origin(None, here, None), KeyOrigin::Unbound);
        assert_eq!(origin(Some(&birth), here, None), KeyOrigin::Current);
        assert_eq!(origin(Some(&birth), here, Some(&[1; 16])), KeyOrigin::Current);
        assert_eq!(origin(Some(&birth), here, Some(&[9; 16])), KeyOrigin::Rebound);
        assert_eq!(origin(Some(&birth), there, None), KeyOrigin::Rebound);
        Ok(())
    }
}

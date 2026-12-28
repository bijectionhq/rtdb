//! Release uses the runtime on which the placement was armed, even when dropped elsewhere.
use std::sync::Arc;

use async_trait::async_trait;
use rtdb_adapter_api::v1::tables::{self as proto, history_pin_order::{Action, Hold}, history_pin_receipt::Outcome};
use rtdb_client_api::{Anomaly, Cut, Database, DatabaseId, Pin, PinClass, PinStore};
use tokio::runtime::Handle;

use super::{HostedDatabase, answers, malformed};

struct HostedPins {
    database: Arc<HostedDatabase>,
    runtime: Handle,
}

pub(super) fn capture(database: Arc<HostedDatabase>) -> Result<Arc<dyn PinStore>, Anomaly> {
    let runtime = Handle::try_current().map_err(|_| answers::invalid("A hosted lease needs a runtime for release"))?;
    Ok(Arc::new(HostedPins { database, runtime }))
}

impl HostedPins {
    async fn order(&self, id: u64, action: Action) -> Result<Outcome, Anomaly> {
        let database = &self.database;
        let order = proto::HistoryPinOrder {
            database_id: database.id_bytes(), database: database.config.name.clone(), id: Some(id), action: Some(action),
        };
        database.repeated(|| database.in_time(async {
            let request = database.admitted(order.clone()).await?;
            let mut client = database.connections.call(database.connections.turn());
            let receipt = client.history_pin(request).await.map_err(answers::failed)?.into_inner();
            answers::from_database(database.id(), &receipt.database_id)?;
            if receipt.id != Some(id) { return Err(malformed()); }
            receipt.outcome.ok_or_else(malformed)
        })).await
    }
}

#[async_trait]
impl PinStore for HostedPins {
    fn database(&self) -> DatabaseId { self.database.id() }

    fn fresh_id(&self) -> Result<u64, Anomaly> {
        let draw = rtdb_client_api::schema::SchemaHost::draw(&self.database.connections.effects)?;
        Ok(u128::from_le_bytes(draw) as u64)
    }

    async fn place(&self, pin: Pin) -> Result<Cut, Anomaly> {
        let hold = Hold { after: Some(pin.after.0), until_micros: Some(pin.until.0) };
        let action = match pin.class { PinClass::Read => Action::Read(hold), PinClass::Durable => Action::Durable(hold) };
        let Outcome::Recorded(cut) = self.order(pin.id, action).await? else { return Err(malformed()) };
        let recorded = answers::cut(self.database.id(), &cut)?;
        if recorded.basis.version() <= pin.after { return Err(malformed()); }
        Ok(recorded.into())
    }

    async fn release(&self, id: u64) -> Result<(), Anomaly> {
        let Outcome::Released(_) = self.order(id, Action::Release(proto::Empty {})).await? else { return Err(malformed()) };
        Ok(())
    }

    fn release_on_drop(self: Arc<Self>, id: u64) {
        let runtime = self.runtime.clone();
        let _entered = runtime.enter();
        drop(rtdb_effects::task::spawn(async move { let _ = self.release(id).await; }));
    }
}

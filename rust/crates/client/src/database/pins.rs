//! Release uses the runtime on which the placement was armed, even when dropped elsewhere.
use std::sync::Arc;

use async_trait::async_trait;
use rtdb_adapter_api::v1::tables::{self as proto, history_pin_order::{Action, Hold}, history_pin_receipt::Outcome};
use rtdb_client_api::{Anomaly, Cut, Database, DatabaseId, Pin, PinClass, PinStore};
use rtdb_effects::task::Executor;

use super::{HostedDatabase, answers, database_w40_step as step, malformed};

struct HostedPins {
    database: Arc<HostedDatabase>,
    runtime: Executor,
}

pub(super) fn capture(database: Arc<HostedDatabase>) -> Result<Arc<dyn PinStore>, Anomaly> {
    let runtime = Executor::capture().ok_or_else(|| answers::invalid("A hosted lease needs a runtime for release"))?;
    Ok(Arc::new(HostedPins { database, runtime }))
}

impl HostedPins {
    async fn order(&self, id: u64, action: Action) -> Result<Outcome, Anomaly> {
        let database = &self.database;
        let order = proto::HistoryPinOrder {
            database_id: database.access.id_bytes(), database: database.access.config.name.clone(), id: Some(id), action: Some(action),
        };
        database.access.repeated(|| database.access.in_time(async {
            let request = database.access.admitted(order.clone()).await?;
            let mut client = database.access.connections.call(database.access.connections.turn());
            let receipt = client.history_pin(request).await.map_err(answers::failed)?.into_inner();
            answers::from_database(database.id(), &receipt.database_id)?;
            step::pin_receipt(id, receipt.id, receipt.outcome).ok_or_else(malformed)
        })).await
    }
}

#[async_trait]
impl PinStore for HostedPins {
    fn database(&self) -> DatabaseId { self.database.id() }

    fn fresh_id(&self) -> Result<u64, Anomaly> {
        let draw = rtdb_client_api::schema::SchemaHost::draw(&self.database.access.connections.effects)?;
        Ok(u128::from_le_bytes(draw) as u64)
    }

    async fn place(&self, pin: Pin) -> Result<Cut, Anomaly> {
        let hold = Hold { after: Some(pin.after.0), until_micros: Some(pin.until.0) };
        let action = match pin.class { PinClass::Read => Action::Read(hold), PinClass::Durable => Action::Durable(hold) };
        let Outcome::Recorded(cut) = self.order(pin.id, action).await? else { return Err(malformed()) };
        let recorded = answers::cut(self.database.id(), &cut)?;
        if !step::pin_advances(pin.after.0, recorded.basis.version().0) { return Err(malformed()); }
        Ok(recorded.into())
    }

    async fn release(&self, id: u64) -> Result<(), Anomaly> {
        let Outcome::Released(_) = self.order(id, Action::Release(proto::Empty {})).await? else { return Err(malformed()) };
        Ok(())
    }

    fn release_on_drop(self: Arc<Self>, id: u64) {
        spawn_release(self.runtime.clone(), async move { self.release(id).await });
    }
}

fn spawn_release(runtime: Executor, release: impl Future<Output = Result<(), Anomaly>> + Send + 'static) {
    drop(runtime.start(release));
}

#[cfg(test)]
mod tests {
    use super::*;
    use tokio::runtime::Handle;

    #[test]
    fn only_a_matching_receipt_after_the_pinned_version_counts() {
        assert_eq!(step::pin_receipt(0, None, Some(7)), None);
        assert_eq!(step::pin_receipt(0, Some(1), Some(7)), None);
        assert_eq!(step::pin_receipt(0, Some(0), None::<u64>), None);
        assert_eq!(step::pin_receipt(0, Some(0), Some(7)), Some(7));
        assert!(!step::pin_advances(7, 7));
        assert!(step::pin_advances(7, 8));
        assert!(!step::pin_advances(u64::MAX, 0));
    }

    #[tokio::test]
    async fn release_from_another_thread_runs_on_the_captured_runtime() {
        let runtime = Executor::capture().unwrap();
        let (send, receive) = tokio::sync::oneshot::channel();
        std::thread::spawn(move || {
            assert!(Handle::try_current().is_err());
            spawn_release(runtime, async move {
                send.send(Handle::current().id()).unwrap();
                Ok(())
            });
        }).join().unwrap();
        assert_eq!(receive.await.unwrap(), Handle::current().id());
    }
}

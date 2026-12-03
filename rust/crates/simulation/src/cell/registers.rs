use std::sync::Arc;

use bytes::Bytes;
use rtdb_logkeeper::{
    log::{
        BoxFuture,
        logkeeper::{Condition, RegisterError, RegisterStore, Tag},
    },
    testing::dst::{Effect, Io, Owner},
};

pub struct ScheduledRegisters {
    store: Arc<dyn RegisterStore>,
    io: Io,
}

impl ScheduledRegisters {
    pub fn new(store: Arc<dyn RegisterStore>, io: Io) -> Self {
        Self { store, io }
    }

    async fn deliver(&self, key: &str, operation: &str) -> Result<(), RegisterError> {
        self.io
            .complete(Effect::new(Owner::Host, key, operation))
            .await
            .map_err(|_| RegisterError::Ambiguous)
    }
}

impl RegisterStore for ScheduledRegisters {
    fn get<'a>(
        &'a self,
        key: &'a str,
    ) -> BoxFuture<'a, Result<Option<(Bytes, Tag)>, RegisterError>> {
        Box::pin(async move {
            self.deliver(key, "register.get").await?;
            let result = self.store.get(key).await;
            self.deliver(key, "register.get.reply").await?;
            result
        })
    }

    fn put<'a>(
        &'a self,
        key: &'a str,
        bytes: Bytes,
        condition: Condition,
    ) -> BoxFuture<'a, Result<Tag, RegisterError>> {
        Box::pin(async move {
            self.deliver(key, "register.put").await?;
            let result = self.store.put(key, bytes, condition).await;
            self.deliver(key, "register.put.reply").await?;
            result
        })
    }
}

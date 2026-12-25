//! Deterministic key-media fault decorator.

use std::sync::Arc;

use async_trait::async_trait;
use rtdb_effects::deterministic::{CallSite, Consultation, ProcessIdentity};
use rtdb_value::error::{Anomaly, Result};

use crate::names::KeyName as ServiceGeneration;
use crate::service::{DataKey, GenerationState, KeyFailure, KeyService, Qualification, ServiceId};

/// Deterministic key-media fault decorator built by the key crate (Pass L X13-p'').
///
/// Used both by [`crate::service::KeyRetirement::faulty`] (re-binding the compared service while keeping destroy
/// on the undecorated provider) and by pass O for its `Shared` key-service arm.
pub struct FaultyKeyService {
    inner: Arc<dyn KeyService>,
    consultation: Consultation,
    process: ProcessIdentity,
}

impl FaultyKeyService {
    pub fn new(
        inner: Arc<dyn KeyService>,
        consultation: Consultation,
        process: ProcessIdentity,
    ) -> Self {
        Self { inner, consultation, process }
    }

    async fn before(&self, operation: &'static str, generation: ServiceGeneration) -> Result<bool> {
        let site = CallSite::new("key-service", operation, format!("gen-{}", generation.generation));
        self.consultation.consult_call_async(&self.process, &site).await
    }

    fn lost_ack(operation: &'static str) -> Anomaly {
        Anomaly::from_code(
            crate::errors::KEY_SERVICE_ACK_LOST,
            format!("Deterministic fault lost key-service {operation} acknowledgement"),
        )
    }
}

#[async_trait]
impl KeyService for FaultyKeyService {
    fn entropy(&self) -> &dyn logkeeper_contract::effects::Entropy { self.inner.entropy() }

    fn service_id(&self) -> ServiceId {
        self.inner.service_id()
    }

    fn qualification(&self) -> Qualification {
        self.inner.qualification()
    }

    async fn create(&self, generation: ServiceGeneration) -> Result<()> {
        let lose_ack = self.before("create", generation).await?;
        self.inner.create(generation).await?;
        if lose_ack {
            return Err(Self::lost_ack("create"));
        }
        Ok(())
    }

    async fn wrap(
        &self,
        generation: ServiceGeneration,
        key: &DataKey,
        context: &[u8],
    ) -> Result<Vec<u8>> {
        let lose_ack = self.before("wrap", generation).await?;
        let wrapped = self.inner.wrap(generation, key, context).await?;
        if lose_ack {
            return Err(Self::lost_ack("wrap"));
        }
        Ok(wrapped)
    }

    async fn unwrap(
        &self,
        generation: ServiceGeneration,
        wrapped: &[u8],
        context: &[u8],
    ) -> std::result::Result<DataKey, KeyFailure> {
        let lose_ack = self.before("unwrap", generation).await.map_err(KeyFailure::Unavailable)?;
        let key = self.inner.unwrap(generation, wrapped, context).await?;
        if lose_ack {
            return Err(KeyFailure::Unavailable(Self::lost_ack("unwrap")));
        }
        Ok(key)
    }

    async fn unwrap_to_lease(
        &self,
        generation: ServiceGeneration,
        wrapped: &[u8],
        context: &[u8],
    ) -> std::result::Result<(DataKey, std::time::Duration), KeyFailure> {
        let lose_ack = self.before("unwrap", generation).await.map_err(KeyFailure::Unavailable)?;
        let opened = self.inner.unwrap_to_lease(generation, wrapped, context).await?;
        if lose_ack {
            return Err(KeyFailure::Unavailable(Self::lost_ack("unwrap")));
        }
        Ok(opened)
    }

    async fn state(&self, generation: ServiceGeneration) -> Result<GenerationState> {
        let lose_ack = self.before("state", generation).await?;
        let state = self.inner.state(generation).await?;
        if lose_ack {
            return Err(Self::lost_ack("state"));
        }
        Ok(state)
    }
}

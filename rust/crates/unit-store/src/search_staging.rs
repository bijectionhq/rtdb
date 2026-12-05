use std::sync::Arc;

use async_trait::async_trait;
use rtdb_value::error::{AnomalyCategory, Result};

#[async_trait]
pub trait SearchStageOwner: Send + Sync {
    async fn admit_staging(&self) -> Result<()>;
}

#[derive(Clone)]
pub enum SearchStaging {
    Unavailable,
    Volatile,
    Durable(Arc<dyn SearchStageOwner>),
}

impl SearchStaging {
    pub async fn admit(&self) -> Result<bool> {
        match self {
            Self::Unavailable => Ok(false),
            Self::Volatile => Ok(true),
            Self::Durable(owner) => match owner.admit_staging().await {
                Ok(()) => Ok(true),
                Err(error) if error.category == AnomalyCategory::Unsupported => Ok(false),
                Err(error) => Err(error),
            },
        }
    }
}

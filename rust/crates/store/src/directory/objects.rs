use std::sync::Arc;

use bytes::Bytes;
use {rtdb_value::error::{Anomaly, AnomalyCategory, Result}, rtdb_blob::{error::Error, key::ObjectKey}};

use crate::{Condition, ObjectStore, PutOutcome, Tag, TaggedRead};

/// Register keys and anomaly codes at the boundary with the byte store.
#[derive(Clone)]
pub struct RegisterObjects(Arc<dyn ObjectStore>);

impl RegisterObjects {
    pub fn new(store: Arc<dyn ObjectStore>) -> Self { Self(store) }

    pub fn store(&self) -> &Arc<dyn ObjectStore> { &self.0 }

    pub async fn get_tagged(&self, key: &str) -> Result<Option<(Bytes, Tag)>> {
        self.0.get_tagged(&register_key(key)?).await.map_err(read_error)
    }

    pub async fn read_tagged(&self, key: &str, known: &Tag) -> Result<TaggedRead> {
        self.0.read_tagged(&register_key(key)?, known).await.map_err(read_error)
    }

    pub async fn put_if(&self, key: &str, bytes: impl Into<Bytes>, condition: Condition) -> Result<PutOutcome> {
        self.0.put_if(&register_key(key)?, bytes.into(), condition, crate::UploadStaging::Plain).await.map_err(write_error)
    }

    pub async fn delete(&self, key: &str) -> Result<()> {
        self.0.delete(&register_key(key)?).await.map_err(write_error)
    }

    pub async fn delete_tagged(&self, key: &str, tag: &Tag) -> Result<bool> {
        self.0.delete_tagged(&register_key(key)?, tag).await.map_err(|error| match error {
            Error::Closed(message) => Anomaly::unsupported("rtdb.directory/delete-version", message),
            error => write_error(error),
        })
    }

    pub async fn list(&self, prefix: &str, after: Option<&str>, limit: usize) -> Result<Vec<String>> {
        if limit == 0 { return Ok(Vec::new()); }
        let after = after.map(register_key).transpose()?;
        let directory = prefix.rsplit_once('/').map(|(directory, _)| register_key(directory)).transpose()?;
        let objects = match &directory {
            Some(directory) if prefix.ends_with('/') && !prefix.starts_with('.') => {
                self.0.list_page(directory, after.as_ref(), limit).await
            }
            _ => self.0.list(directory.as_ref()).await,
        }.map_err(read_error)?;
        Ok(objects.into_iter().map(|object| object.key.to_string())
            .filter(|key| key.starts_with(prefix)
                && key.split('/').all(|part| !part.starts_with('.'))
                && after.as_ref().is_none_or(|after| key.as_str() > after.as_str()))
            .take(limit).collect())
    }
}

fn valid_component(component: &str) -> bool {
    !matches!(component, "" | "." | "..")
        && component.bytes().all(|byte| byte.is_ascii_alphanumeric() || matches!(byte, b'.' | b'_' | b'-'))
}

pub(super) fn check_component(component: &str) -> Result<()> {
    if valid_component(component) { Ok(()) } else { Err(invalid_key(component)) }
}

fn register_key(key: &str) -> Result<ObjectKey> {
    if !key.split('/').all(valid_component) { return Err(invalid_key(key)); }
    ObjectKey::new(key).map_err(|_| invalid_key(key))
}

fn invalid_key(key: &str) -> Anomaly {
    Anomaly::incorrect("rtdb.directory/key", format!("Not a register key: {key:?}"))
}

fn read_error(error: Error) -> Anomaly {
    match error {
        Error::Io { .. } => Anomaly::new(AnomalyCategory::Unavailable, "rtdb.directory/store", error.to_string()),
        Error::Remote { .. } => Anomaly::new(AnomalyCategory::Unavailable, "rtdb.directory/s3", error.to_string()),
        _ => error.into(),
    }
}

fn write_error(error: Error) -> Anomaly {
    match error {
        Error::Remote { .. } | Error::Io { .. } => super::outcome_unknown(error.to_string()),
        _ => error.into(),
    }
}

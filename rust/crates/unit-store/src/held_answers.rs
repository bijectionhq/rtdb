//! Immutable custody of the range evidence addressed by a recorded-answer handle.

use std::{fmt::Write as _, sync::Arc};

use rtdb_blob::{error::Error, key::ObjectKey};
use rtdb_index::read_token::{AnswerHandle, AnswerReadToken, TokenPayload};
use rtdb_store::ObjectRead;
use rtdb_value::error::Result;
use uuid::Uuid;

use crate::{passthrough::delete_missing_ok, unit_store::UnitStore};

const MAX_HELD_ANSWER_BYTES: usize = 256 * 1024 * 1024;

#[derive(Clone)]
pub struct HeldAnswers {
    store: Arc<UnitStore>,
    database: Uuid,
}

impl HeldAnswers {
    pub fn new(store: Arc<UnitStore>, database: Uuid) -> Self {
        Self { store, database }
    }

    pub fn prefix(database: Uuid) -> String {
        format!("held-answers/{}", database.simple())
    }

    fn directory(&self) -> Result<ObjectKey> {
        Ok(ObjectKey::new(Self::prefix(self.database))?)
    }

    fn key(&self, handle: AnswerHandle) -> Result<ObjectKey> {
        let mut digest = String::with_capacity(2 * handle.digest.len());
        for byte in handle.digest {
            write!(&mut digest, "{byte:02x}").expect("writing to a String");
        }
        let name = ObjectKey::new(format!("{:016x}/{digest}", handle.position))?;
        Ok(self.directory()?.join(&name)?)
    }

    pub async fn put(&self, handle: AnswerHandle, body: Vec<u8>) -> Result<()> {
        if body.len() > MAX_HELD_ANSWER_BYTES || AnswerHandle::from_body(handle.position, &body) != handle {
            return Err(AnswerReadToken::invalid());
        }
        Ok(self.store.put(&self.key(handle)?, body.into()).await?)
    }

    pub async fn get(&self, handle: AnswerHandle) -> Result<bytes::Bytes> {
        let key = self.key(handle)?;
        let size = match self.store.head_fresh(&key).await {
            Ok(head) => usize::try_from(head.size).ok().filter(|size| *size <= MAX_HELD_ANSWER_BYTES)
                .ok_or_else(AnswerReadToken::invalid)?,
            Err(Error::MissingObject(_)) => return Err(AnswerReadToken::invalid()),
            Err(error) => return Err(error.into()),
        };
        match self.store.read_object(&key, ObjectRead::FreshExact(size)).await {
            Ok(body) if AnswerHandle::from_body(handle.position, &body) == handle => Ok(body),
            Ok(_) | Err(Error::MissingObject(_)) => Err(AnswerReadToken::invalid()),
            Err(error) => Err(error.into()),
        }
    }

    pub async fn retire_before(&self, floor: u64) -> Result<()> {
        self.retire(|position| position < floor, None::<fn(&[u8]) -> Result<bool>>).await
    }

    pub async fn purge(&self) -> Result<()> {
        self.retire(|_| true, None::<fn(&[u8]) -> Result<bool>>).await
    }

    pub async fn purge_matching(&self, matches: impl Fn(&[u8]) -> Result<bool>) -> Result<()> {
        self.retire(|_| true, Some(matches)).await
    }

    async fn retire(&self, retired: impl Fn(u64) -> bool, matches: Option<impl Fn(&[u8]) -> Result<bool>>) -> Result<()> {
        let directory = self.directory()?;
        let mut after = None;
        loop {
            let objects = self.store.list_page(&directory, after.as_ref(), 128).await?;
            if objects.is_empty() { return Ok(()); }
            for object in objects {
                let key = object.key;
                let position = key.strip_prefix(&directory)
                    .and_then(|suffix| suffix.as_str().split_once('/').and_then(|(position, _)| u64::from_str_radix(position, 16).ok()))
                    .ok_or_else(AnswerReadToken::invalid)?;
                if retired(position) {
                    let remove = match &matches {
                        None => true,
                        Some(matches) => {
                            let size = usize::try_from(object.size).ok().filter(|size| *size <= MAX_HELD_ANSWER_BYTES)
                                .ok_or_else(AnswerReadToken::invalid)?;
                            match self.store.read_object(&key, ObjectRead::FreshExact(size)).await {
                                Ok(body) => matches(&body)?,
                                Err(Error::MissingObject(_)) => false,
                                Err(error) => return Err(error.into()),
                            }
                        }
                    };
                    if remove { delete_missing_ok(&self.store, &key).await?; }
                }
                after = Some(key);
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test]
    async fn held_answers_survive_reopen_and_retire_by_cut_and_database() {
        let objects = Arc::new(crate::memory::units());
        let db = Uuid::from_u128(42);
        let before = AnswerHandle::from_body(1, b"range-a");
        let retained = AnswerHandle::from_body(2, b"range-b");
        let holds = HeldAnswers::new(Arc::clone(&objects), db);
        let other = HeldAnswers::new(Arc::clone(&objects), Uuid::from_u128(43));
        holds.put(before, b"range-a".to_vec()).await.unwrap();
        holds.put(retained, b"range-b".to_vec()).await.unwrap();
        other.put(before, b"range-a".to_vec()).await.unwrap();

        let reopened = HeldAnswers::new(objects, db);
        assert_eq!(reopened.get(before).await.unwrap().as_ref(), b"range-a");
        reopened.retire_before(2).await.unwrap();
        assert!(reopened.get(before).await.unwrap_err().is(&AnswerReadToken::invalid().kind));
        assert_eq!(reopened.get(retained).await.unwrap().as_ref(), b"range-b");
        reopened.purge().await.unwrap();
        assert!(reopened.get(retained).await.unwrap_err().is(&AnswerReadToken::invalid().kind));
        assert_eq!(other.get(before).await.unwrap().as_ref(), b"range-a");
    }
}

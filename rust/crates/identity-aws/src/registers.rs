//! Bounded point reads of the home cell's admission records.

use aws_sdk_s3::operation::get_object::GetObjectError;
use rtdb_blob::{ObjectKey, RegisterSpace, StorageRoot};
use rtdb_value::cell_account::AccountId;
use rtdb_value::error::{Anomaly, Result};

const MAX_RECORD_BYTES: i64 = 4096;

pub struct S3IssuerRegisters {
    client: aws_sdk_s3::Client,
    bucket: String,
    owner: AccountId,
}

impl S3IssuerRegisters {
    pub fn new(client: aws_sdk_s3::Client, bucket: String, owner: AccountId) -> Self {
        Self { client, bucket, owner }
    }

    pub async fn read(&self, relative_key: &str) -> Result<Option<Vec<u8>>> {
        let mount = RegisterSpace::physical_prefix(&StorageRoot::root())?;
        let key = mount.join(&ObjectKey::new(relative_key)?)?.to_string();
        let object = match self.client.get_object()
            .bucket(&self.bucket)
            .expected_bucket_owner(self.owner.as_str())
            .key(&key)
            .send()
            .await
        {
            Ok(object) => object,
            Err(error) if matches!(error.as_service_error(), Some(GetObjectError::NoSuchKey(_))) => return Ok(None),
            Err(error) if error.raw_response().is_some_and(|response| response.status().as_u16() == 403) => {
                self.confirm_absent(&key).await?;
                return Ok(None);
            }
            Err(error) => return Err(unavailable(error)),
        };
        if !matches!(object.content_length(), Some(1..=MAX_RECORD_BYTES)) {
            return Err(unavailable("Invalid issuer register size"));
        }
        let bytes = object.body.collect().await.map_err(unavailable)?.into_bytes();
        Ok(Some(bytes.to_vec()))
    }

    async fn confirm_absent(&self, key: &str) -> Result<()> {
        // S3 can return AccessDenied for absence when the principal has a prefix-limited ListBucket grant.
        let page = self.client.list_objects_v2()
            .bucket(&self.bucket)
            .expected_bucket_owner(self.owner.as_str())
            .prefix(key)
            .max_keys(1)
            .send()
            .await
            .map_err(unavailable)?;
        if page.contents().is_empty() && page.is_truncated() == Some(false) {
            return Ok(());
        }
        Err(unavailable("The issuer register could not be read"))
    }
}

fn unavailable(message: impl std::fmt::Display) -> Anomaly {
    super::unavailable(crate::errors::ISSUANCE, message)
}

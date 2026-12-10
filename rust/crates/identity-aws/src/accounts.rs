//! Point reads of Control's durable account view over the issuer's read-only S3 grant.

use async_trait::async_trait;
use aws_sdk_s3::operation::get_object::GetObjectError;
use rtdb_identity::accounts::{AccountId, MemberAccount, MemberAccountSource};
use rtdb_value::error::{Anomaly, Result};

const MAX_ACCOUNT_RECORD_BYTES: i64 = 4096;

pub struct S3MemberAccounts {
    client: aws_sdk_s3::Client,
    bucket: String,
    owner: AccountId,
    cell: String,
}

impl S3MemberAccounts {
    pub fn new(client: aws_sdk_s3::Client, bucket: String, owner: AccountId, cell: String) -> Self {
        Self { client, bucket, owner, cell }
    }

    async fn confirm_absent(&self, key: &str) -> Result<Option<MemberAccount>> {
        // With family-scoped list access, S3 can report a missing object as AccessDenied.
        // Confirm absence using just this account's key. An unreadable record is unavailable.
        let page = self.client.list_objects_v2()
            .bucket(&self.bucket)
            .expected_bucket_owner(self.owner.as_str())
            .prefix(key)
            .max_keys(1)
            .send()
            .await
            .map_err(|error| unavailable(error.to_string()))?;
        if page.contents().is_empty() && page.is_truncated() == Some(false) {
            return Ok(None);
        }
        Err(unavailable("The member account record could not be read"))
    }
}

#[async_trait]
impl MemberAccountSource for S3MemberAccounts {
    async fn current(&self, account: &AccountId) -> Result<Option<MemberAccount>> {
        let key = format!("{}/{}", rtdb_blob::REGISTER_SPACE_PREFIX, MemberAccount::key(&self.cell, account)?);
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
                return self.confirm_absent(&key).await;
            }
            Err(error) => return Err(unavailable(error.to_string())),
        };
        if !matches!(object.content_length(), Some(1..=MAX_ACCOUNT_RECORD_BYTES)) {
            return Err(unavailable("Invalid member account record size"));
        }
        let bytes = object.body.collect().await.map_err(|error| unavailable(error.to_string()))?.into_bytes();
        Ok(Some(MemberAccount::decode(&bytes)?))
    }
}

fn unavailable(message: impl std::fmt::Display) -> Anomaly {
    super::unavailable(crate::errors::ISSUANCE, message)
}

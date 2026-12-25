//! Every act that this product sends to S3, KMS and DynamoDB for its storage, its keys and its recovery witness.
//!
//! - An SDK call is written here and nowhere else. A caller names the act and adds what the request says.
//! - An act carries its own condition, so a caller cannot send a create, a replacement or a tagged delete without it.
//! - Each function has the act of the same name, and [`Act::right`] is the AWS right it needs.
//! - Which process sends which act on which path is the table in `rtdb-deploy` (`storage_rights.rs`).
//!   `verification/storage_rights.py` compares that table with the Terraform grants, in both directions.

use aws_sdk_dynamodb::operation::{get_item::builders::GetItemFluentBuilder, put_item::builders::PutItemFluentBuilder};
use aws_sdk_kms::operation::{
    decrypt::builders::DecryptFluentBuilder, describe_key::builders::DescribeKeyFluentBuilder, encrypt::builders::EncryptFluentBuilder,
};
use aws_sdk_s3::operation::{
    abort_multipart_upload::builders::AbortMultipartUploadFluentBuilder,
    complete_multipart_upload::builders::CompleteMultipartUploadFluentBuilder,
    create_multipart_upload::builders::CreateMultipartUploadFluentBuilder, delete_object::builders::DeleteObjectFluentBuilder,
    get_bucket_lifecycle_configuration::builders::GetBucketLifecycleConfigurationFluentBuilder,
    get_bucket_replication::builders::GetBucketReplicationFluentBuilder,
    get_bucket_versioning::builders::GetBucketVersioningFluentBuilder, get_object::builders::GetObjectFluentBuilder,
    get_object_lock_configuration::builders::GetObjectLockConfigurationFluentBuilder,
    get_object_retention::builders::GetObjectRetentionFluentBuilder, head_bucket::builders::HeadBucketFluentBuilder,
    head_object::builders::HeadObjectFluentBuilder, list_object_versions::builders::ListObjectVersionsFluentBuilder,
    list_objects_v2::builders::ListObjectsV2FluentBuilder, list_parts::builders::ListPartsFluentBuilder,
    put_object::builders::PutObjectFluentBuilder, put_object_retention::builders::PutObjectRetentionFluentBuilder,
    upload_part::builders::UploadPartFluentBuilder,
};

/// One act. The checker reads this list, so keep one variant on a line.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Act {
    GetObject,
    HeadObject,
    ListObjects,
    ListObjectVersions,
    CreateObject,
    ReplaceObject,
    DeleteObjectTagged,
    DeleteObjectVersion,
    CreateMultipartUpload,
    UploadPart,
    CompleteMultipartUpload,
    AbortMultipartUpload,
    ListParts,
    GetObjectRetention,
    PutObjectRetention,
    HeadBucket,
    GetBucketVersioning,
    GetObjectLockConfiguration,
    GetBucketLifecycleConfiguration,
    GetBucketReplication,
    DescribeKey,
    Encrypt,
    Decrypt,
    GetItem,
    PutItem,
}

impl Act {
    /// The AWS right that the act needs. S3 names some rights differently from its requests.
    pub const fn right(self) -> &'static str {
        match self {
            Self::GetObject => "s3:GetObject",
            Self::HeadObject => "s3:GetObject",
            Self::ListObjects => "s3:ListBucket",
            Self::ListObjectVersions => "s3:ListBucketVersions",
            Self::CreateObject => "s3:PutObject",
            Self::ReplaceObject => "s3:PutObject",
            Self::DeleteObjectTagged => "s3:DeleteObject",
            Self::DeleteObjectVersion => "s3:DeleteObjectVersion",
            Self::CreateMultipartUpload => "s3:PutObject",
            Self::UploadPart => "s3:PutObject",
            Self::CompleteMultipartUpload => "s3:PutObject",
            Self::AbortMultipartUpload => "s3:AbortMultipartUpload",
            Self::ListParts => "s3:ListMultipartUploadParts",
            Self::GetObjectRetention => "s3:GetObjectRetention",
            Self::PutObjectRetention => "s3:PutObjectRetention",
            Self::HeadBucket => "s3:ListBucket",
            Self::GetBucketVersioning => "s3:GetBucketVersioning",
            Self::GetObjectLockConfiguration => "s3:GetBucketObjectLockConfiguration",
            Self::GetBucketLifecycleConfiguration => "s3:GetLifecycleConfiguration",
            Self::GetBucketReplication => "s3:GetReplicationConfiguration",
            Self::DescribeKey => "kms:DescribeKey",
            Self::Encrypt => "kms:Encrypt",
            Self::Decrypt => "kms:Decrypt",
            Self::GetItem => "dynamodb:GetItem",
            Self::PutItem => "dynamodb:PutItem",
        }
    }
}

pub fn get_object(client: &aws_sdk_s3::Client) -> GetObjectFluentBuilder { client.get_object() }

pub fn head_object(client: &aws_sdk_s3::Client) -> HeadObjectFluentBuilder { client.head_object() }

pub fn list_objects(client: &aws_sdk_s3::Client) -> ListObjectsV2FluentBuilder { client.list_objects_v2() }

pub fn list_object_versions(client: &aws_sdk_s3::Client) -> ListObjectVersionsFluentBuilder { client.list_object_versions() }

/// Creates a name that nobody holds.
pub fn create_object(client: &aws_sdk_s3::Client) -> PutObjectFluentBuilder { client.put_object().if_none_match("*") }

/// Replaces the object that carries `tag`.
pub fn replace_object(client: &aws_sdk_s3::Client, tag: String) -> PutObjectFluentBuilder { client.put_object().if_match(tag) }

/// Deletes the object that carries `tag`.
pub fn delete_object_tagged(client: &aws_sdk_s3::Client, tag: String) -> DeleteObjectFluentBuilder { client.delete_object().if_match(tag) }

/// Deletes one listed version, for good.
pub fn delete_object_version(client: &aws_sdk_s3::Client, version: &str) -> DeleteObjectFluentBuilder { client.delete_object().version_id(version) }

pub fn create_multipart_upload(client: &aws_sdk_s3::Client) -> CreateMultipartUploadFluentBuilder { client.create_multipart_upload() }

pub fn upload_part(client: &aws_sdk_s3::Client) -> UploadPartFluentBuilder { client.upload_part() }

/// Completes an upload to a name that nobody holds.
pub fn complete_multipart_upload(client: &aws_sdk_s3::Client) -> CompleteMultipartUploadFluentBuilder { client.complete_multipart_upload().if_none_match("*") }

pub fn abort_multipart_upload(client: &aws_sdk_s3::Client) -> AbortMultipartUploadFluentBuilder { client.abort_multipart_upload() }

pub fn list_parts(client: &aws_sdk_s3::Client) -> ListPartsFluentBuilder { client.list_parts() }

pub fn get_object_retention(client: &aws_sdk_s3::Client) -> GetObjectRetentionFluentBuilder { client.get_object_retention() }

pub fn put_object_retention(client: &aws_sdk_s3::Client) -> PutObjectRetentionFluentBuilder { client.put_object_retention() }

/// Names no prefix, so a listing right under an `s3:prefix` condition may not cover it.
pub fn head_bucket(client: &aws_sdk_s3::Client) -> HeadBucketFluentBuilder { client.head_bucket() }

pub fn get_bucket_versioning(client: &aws_sdk_s3::Client) -> GetBucketVersioningFluentBuilder { client.get_bucket_versioning() }

pub fn get_object_lock_configuration(client: &aws_sdk_s3::Client) -> GetObjectLockConfigurationFluentBuilder { client.get_object_lock_configuration() }

pub fn get_bucket_lifecycle_configuration(client: &aws_sdk_s3::Client) -> GetBucketLifecycleConfigurationFluentBuilder { client.get_bucket_lifecycle_configuration() }

pub fn get_bucket_replication(client: &aws_sdk_s3::Client) -> GetBucketReplicationFluentBuilder { client.get_bucket_replication() }

pub fn describe_key(client: &aws_sdk_kms::Client) -> DescribeKeyFluentBuilder { client.describe_key() }

pub fn encrypt(client: &aws_sdk_kms::Client) -> EncryptFluentBuilder { client.encrypt() }

pub fn decrypt(client: &aws_sdk_kms::Client) -> DecryptFluentBuilder { client.decrypt() }

pub fn get_item(client: &aws_sdk_dynamodb::Client) -> GetItemFluentBuilder { client.get_item() }

pub fn put_item(client: &aws_sdk_dynamodb::Client) -> PutItemFluentBuilder { client.put_item() }

//! Every act that this product sends to S3, KMS and DynamoDB for its storage, its keys and its recovery witness.
//!
//! [`Act::right`] is the AWS right that an act needs. `rtdb_s3::acts` and `rtdb_aws_dr::acts` send them, by a function of the
//! same name for each, and [`crate::storage_rights`] says which process sends which act on which path.
//! `verification/storage_rights.py` compares the functions with this list, and the table with the Terraform grants.

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg(any(not(verus_keep_ghost), feature = "verus"))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod acts_w43_step;

/// One act. The checker reads this list, so keep one variant on a line.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(verus_keep_ghost, vstd::prelude::verus_verify)]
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

// The storage-rights checker reads this table. The executable mapping must agree for every act.
#[cfg(verus_keep_ghost)]
verus! {
impl Act {
    pub open spec fn required_right(self) -> Seq<char> {
        match self {
            Self::GetObject => "s3:GetObject"@,
            Self::HeadObject => "s3:GetObject"@,
            Self::ListObjects => "s3:ListBucket"@,
            Self::ListObjectVersions => "s3:ListBucketVersions"@,
            Self::CreateObject => "s3:PutObject"@,
            Self::ReplaceObject => "s3:PutObject"@,
            Self::DeleteObjectTagged => "s3:DeleteObject"@,
            Self::DeleteObjectVersion => "s3:DeleteObjectVersion"@,
            Self::CreateMultipartUpload => "s3:PutObject"@,
            Self::UploadPart => "s3:PutObject"@,
            Self::CompleteMultipartUpload => "s3:PutObject"@,
            Self::AbortMultipartUpload => "s3:AbortMultipartUpload"@,
            Self::ListParts => "s3:ListMultipartUploadParts"@,
            Self::GetObjectRetention => "s3:GetObjectRetention"@,
            Self::PutObjectRetention => "s3:PutObjectRetention"@,
            Self::HeadBucket => "s3:ListBucket"@,
            Self::GetBucketVersioning => "s3:GetBucketVersioning"@,
            Self::GetObjectLockConfiguration => "s3:GetBucketObjectLockConfiguration"@,
            Self::GetBucketLifecycleConfiguration => "s3:GetLifecycleConfiguration"@,
            Self::GetBucketReplication => "s3:GetReplicationConfiguration"@,
            Self::DescribeKey => "kms:DescribeKey"@,
            Self::Encrypt => "kms:Encrypt"@,
            Self::Decrypt => "kms:Decrypt"@,
            Self::GetItem => "dynamodb:GetItem"@,
            Self::PutItem => "dynamodb:PutItem"@,
        }
    }
}
}

//! AWS action names for storage, key and recovery operations.
#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

use super::Act;

impl Act {
    /// The AWS right that the act needs. S3 names some rights differently from its requests.
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out@ == self.required_right()))]
    pub const fn right(self) -> &'static str {
        match self {
            Self::GetObject | Self::HeadObject => "s3:GetObject",
            Self::ListObjects | Self::HeadBucket => "s3:ListBucket",
            Self::ListObjectVersions => "s3:ListBucketVersions",
            Self::CreateObject | Self::ReplaceObject
            | Self::CreateMultipartUpload | Self::UploadPart | Self::CompleteMultipartUpload => "s3:PutObject",
            Self::DeleteObjectTagged => "s3:DeleteObject",
            Self::DeleteObjectVersion => "s3:DeleteObjectVersion",
            Self::AbortMultipartUpload => "s3:AbortMultipartUpload",
            Self::ListParts => "s3:ListMultipartUploadParts",
            Self::GetObjectRetention => "s3:GetObjectRetention",
            Self::PutObjectRetention => "s3:PutObjectRetention",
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

//! RTDB deployment probes and point reads outside the shared byte-object port.

use aws_sdk_s3::operation::{
    get_object::builders::GetObjectFluentBuilder,
    head_bucket::builders::HeadBucketFluentBuilder,
    get_bucket_replication::builders::GetBucketReplicationFluentBuilder,
    get_object_lock_configuration::builders::GetObjectLockConfigurationFluentBuilder,
    get_bucket_lifecycle_configuration::builders::GetBucketLifecycleConfigurationFluentBuilder,
};

pub fn get_object(client: &aws_sdk_s3::Client) -> GetObjectFluentBuilder { client.get_object() }

pub fn head_bucket(client: &aws_sdk_s3::Client) -> HeadBucketFluentBuilder { client.head_bucket() }

pub fn get_bucket_replication(client: &aws_sdk_s3::Client) -> GetBucketReplicationFluentBuilder { client.get_bucket_replication() }

pub fn get_object_lock_configuration(client: &aws_sdk_s3::Client) -> GetObjectLockConfigurationFluentBuilder { client.get_object_lock_configuration() }

pub fn get_bucket_lifecycle_configuration(client: &aws_sdk_s3::Client) -> GetBucketLifecycleConfigurationFluentBuilder { client.get_bucket_lifecycle_configuration() }

//! Every request that this product sends to KMS for a domain key and to DynamoDB for the recovery witness.
//!
//! An SDK call is written here and nowhere else. Each function is the act of the same name in `rtdb_iam::acts::Act`, which
//! has the AWS right it needs. `verification/storage_rights.py` compares the two.

use aws_sdk_dynamodb::operation::{get_item::builders::GetItemFluentBuilder, put_item::builders::PutItemFluentBuilder};
use aws_sdk_kms::operation::{
    decrypt::builders::DecryptFluentBuilder, describe_key::builders::DescribeKeyFluentBuilder, encrypt::builders::EncryptFluentBuilder,
};

pub fn describe_key(client: &aws_sdk_kms::Client) -> DescribeKeyFluentBuilder { client.describe_key() }

pub fn encrypt(client: &aws_sdk_kms::Client) -> EncryptFluentBuilder { client.encrypt() }

pub fn decrypt(client: &aws_sdk_kms::Client) -> DecryptFluentBuilder { client.decrypt() }

pub fn get_item(client: &aws_sdk_dynamodb::Client) -> GetItemFluentBuilder { client.get_item() }

pub fn put_item(client: &aws_sdk_dynamodb::Client) -> PutItemFluentBuilder { client.put_item() }

//! Who sends which act to the storage, the keys and the recovery witness of a cell: one table, by role and by path.
//!
//! - It names what the code can send, not what it should be allowed. The acts are those of `rtdb_s3::acts`, and those that
//!   Logkeeper's `S3Objects`, `KeyHome` and `AwsKms` send for this product.
//! - It includes what a process asks when it opens a bucket. A right that only a start needs is the easiest to forget.
//! - `verification/storage_rights.py` reads this file and the Terraform text. An act without a grant is an error, because it
//!   fails for ever. A grant without an act is an error too, because it is more right than the process needs. A difference
//!   that stays has its reason in that script.
//! - The registers buckets, RTDB's and Logkeeper's, are here for a keeper only. For every other role [`crate::iam`] is its table, and the policies are
//!   rendered from it.
//! - S3 uses the KMS key of a bucket for every object that it writes or reads there: the log's key in the log's key buckets,
//!   and the domain key in every other. The script derives those two rights.
//!
//! - What `logkeeper-server` itself sends is Logkeeper's to say, in its `server/src/storage_rights.rs`. [`LOGKEEPER_KEEPER`]
//!   repeats those rows and nothing else does. The script compares the two at the revision that `keeper-fleet/UPSTREAM` pins.
//!
//! The script reads the text, so keep one row on one line.

use rtdb_s3::acts::Act;

/// Whose credentials send the act.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Role {
    /// A pool's node. It also collects, erases and disposes: no other process deletes an object or retires a key.
    Node,
    /// A pool's worker, which runs compaction and the erase jobs.
    Worker,
    /// A read follower.
    Follower,
    /// The control process, and the operator's command that activates a due signing key.
    Control,
    /// The designated node of a partner cell, on the media of the lost source cell.
    RecoveryNode,
    /// The control process of a partner cell, on the media of the lost source cell.
    RecoveryControl,
    /// The session that a recovery node assumes to read the lost cell's history.
    LossReader,
    /// A keeper of the cell's fleet: Logkeeper's `logkeeper-server`, and `keeper-fleet/keeper.sh` beside it.
    Keeper,
}

/// What the act reaches. The script holds the path of each.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Place {
    /// The data bucket and the objects of the storage domain.
    Data,
    /// The two buckets of RTDB's key home themselves.
    KeyBuckets,
    /// The two buckets of the log's key home themselves.
    LogKeyBuckets,
    /// `lineage/<lineage>`.
    LineageKeys,
    /// `lineage/<lineage>/custody/<origin>/<group>`.
    CustodyKeys,
    /// `keyrings/<lineage>/<keyring>`.
    Keyrings,
    /// `log/<database>/seg/<segment>` in the log's key home.
    SegmentKeys,
    /// `kek/<pool>` and its generations in the log's key home.
    PoolKeks,
    /// `lineage-kek/<cell>/<pool>`.
    LineageKeks,
    /// `<database>/<generation>`.
    TokenKeys,
    /// `recovery/<space>/<generation>`.
    RecoveryKeys,
    /// `due-signing/v1/<cell>/<pool>/<version>`.
    DueSigningKeys,
    /// `session-state/v1/<cell>/<pool>/<version>`.
    SessionStateKeys,
    /// The KMS key of the storage domain, in both regions, under the context entry `domain` of `BucketKeyService`.
    DomainKey,
    /// The same key under the context entry `scope`, by which Logkeeper's `AwsKms` names the storage domain.
    KeyHomeKey,
    /// The KMS key of the log's key home, in both regions, which `AwsKms` alone uses.
    LogKey,
    /// The recovery history bucket, in the recovery region.
    History,
    /// The serving region's recovery bucket.
    ServingRecovery,
    /// The cell's recovery witness.
    Witness,
    /// The source cell's key bucket itself, in the recovery region.
    SourceKeyBucket,
    /// The lineage keys of the source cell.
    SourceLineageKeys,
    /// The keys of the source cell's recovery buckets.
    SourceRecoveryKeys,
    /// The replica of the source cell's domain key, under the context of `BucketKeyService`.
    SourceDomainKey,
    /// The same replica under the context of `AwsKms`.
    SourceKeyHomeKey,
    /// The family material in the source cell's history bucket.
    SourceHistory,
    /// The record of the source cell in its witness.
    SourceWitnessCell,
    /// The restore exposures of the source cell in its witness.
    SourceWitnessExposures,
    /// `hint/<cell>/...` in Logkeeper's registers bucket: a keeper's own hints, its zone's directory and the cell's admission.
    KeeperHints,
    /// `dir/<cell>/<domain>/<pool>/...` in Logkeeper's registers bucket.
    KeeperDirectories,
    /// The names of the cell's pools in RTDB's registers bucket, which `keeper.sh` lists.
    PoolNames,
    /// The domain binding of a pool, which `keeper.sh` looks for and reads.
    PoolBindings,
}

/// What `open_probed` asks before a process serves.
const OPEN_STORE: &[Act] = &[Act::GetBucketVersioning, Act::GetObjectLockConfiguration, Act::GetBucketLifecycleConfiguration];
const READ_STORE: &[Act] = &[Act::GetObject, Act::HeadObject, Act::ListObjects];
const WRITE_STORE: &[Act] = &[Act::CreateObject, Act::ReplaceObject, Act::CreateMultipartUpload, Act::UploadPart, Act::CompleteMultipartUpload, Act::AbortMultipartUpload, Act::ListParts];
/// `BlobRetirement::erase` lists every version of the name and deletes each. A register is deleted by its tag.
const ERASE_STORE: &[Act] = &[Act::ListObjectVersions, Act::DeleteObjectVersion, Act::DeleteObjectTagged, Act::GetObjectRetention];
/// What `BucketKeyService::open` asks of both key buckets, and a process of the buckets of the log's key home.
const OPEN_KEYS: &[Act] = &[Act::HeadBucket, Act::GetBucketVersioning, Act::GetBucketReplication, Act::GetObjectLockConfiguration];
/// What the key home alone asks of both key buckets.
const OPEN_HOME: &[Act] = &[Act::GetBucketVersioning];
/// What `RecoveryHistory` asks before its first act.
const OPEN_HISTORY: &[Act] = &[Act::GetBucketVersioning];
/// A listing, and the right by which S3 answers 404 and not 403 for a name that nobody wrote.
const LIST: &[Act] = &[Act::ListObjects];
const READ: &[Act] = &[Act::GetObject];
const CREATE: &[Act] = &[Act::GetObject, Act::CreateObject];
/// A replacement also retires a key, by a tombstone over the version read.
const REPLACE: &[Act] = &[Act::GetObject, Act::CreateObject, Act::ReplaceObject];
/// A keeper reads the label by which a node retired the segment's key, and never the object.
const LABEL: &[Act] = &[Act::HeadObject];
const DESCRIBE: &[Act] = &[Act::DescribeKey];
const UNWRAP: &[Act] = &[Act::Decrypt];
const WRAP: &[Act] = &[Act::Encrypt, Act::Decrypt];
const WITNESS_READ: &[Act] = &[Act::GetItem];
const WITNESS_WRITE: &[Act] = &[Act::GetItem, Act::PutItem];

/// Every act that RTDB's own code can send to a place. For a keeper that is `keeper-fleet/keeper.sh` alone, which finds the
/// pools bound to the cell's domain.
pub const TABLE: &[(Role, Place, &[Act])] = &[
    (Role::Node, Place::Data, OPEN_STORE),
    (Role::Node, Place::Data, READ_STORE),
    (Role::Node, Place::Data, WRITE_STORE),
    (Role::Node, Place::Data, ERASE_STORE),
    (Role::Node, Place::KeyBuckets, OPEN_KEYS),
    (Role::Node, Place::KeyBuckets, LIST),
    (Role::Node, Place::LogKeyBuckets, OPEN_KEYS),
    (Role::Node, Place::LogKeyBuckets, LIST),
    (Role::Node, Place::LineageKeys, REPLACE),
    (Role::Node, Place::CustodyKeys, REPLACE),
    (Role::Node, Place::Keyrings, REPLACE),
    (Role::Node, Place::SegmentKeys, REPLACE),
    (Role::Node, Place::PoolKeks, CREATE),
    (Role::Node, Place::LineageKeks, CREATE),
    (Role::Node, Place::TokenKeys, REPLACE),
    (Role::Node, Place::RecoveryKeys, REPLACE),
    (Role::Node, Place::DueSigningKeys, READ),
    (Role::Node, Place::SessionStateKeys, CREATE),
    (Role::Node, Place::DomainKey, DESCRIBE),
    (Role::Node, Place::DomainKey, WRAP),
    (Role::Node, Place::KeyHomeKey, WRAP),
    (Role::Node, Place::LogKey, WRAP),
    (Role::Node, Place::History, OPEN_HISTORY),
    (Role::Node, Place::History, LIST),
    (Role::Node, Place::History, REPLACE),
    (Role::Node, Place::ServingRecovery, LIST),
    (Role::Node, Place::ServingRecovery, CREATE),
    (Role::Node, Place::Witness, WITNESS_WRITE),
    (Role::Worker, Place::Data, OPEN_STORE),
    (Role::Worker, Place::Data, READ_STORE),
    (Role::Worker, Place::Data, WRITE_STORE),
    (Role::Worker, Place::KeyBuckets, OPEN_KEYS),
    (Role::Worker, Place::KeyBuckets, LIST),
    (Role::Worker, Place::LineageKeys, READ),
    (Role::Worker, Place::LineageKeks, READ),
    (Role::Worker, Place::Keyrings, REPLACE),
    (Role::Worker, Place::TokenKeys, READ),
    (Role::Worker, Place::DomainKey, DESCRIBE),
    (Role::Worker, Place::DomainKey, UNWRAP),
    (Role::Worker, Place::KeyHomeKey, UNWRAP),
    (Role::Follower, Place::Data, OPEN_STORE),
    (Role::Follower, Place::Data, READ_STORE),
    (Role::Follower, Place::KeyBuckets, OPEN_KEYS),
    (Role::Follower, Place::KeyBuckets, LIST),
    (Role::Follower, Place::LogKeyBuckets, OPEN_KEYS),
    (Role::Follower, Place::LogKeyBuckets, LIST),
    (Role::Follower, Place::LineageKeys, READ),
    (Role::Follower, Place::CustodyKeys, READ),
    (Role::Follower, Place::Keyrings, READ),
    (Role::Follower, Place::SegmentKeys, READ),
    (Role::Follower, Place::PoolKeks, READ),
    (Role::Follower, Place::LineageKeks, READ),
    (Role::Follower, Place::TokenKeys, READ),
    (Role::Follower, Place::DueSigningKeys, READ),
    (Role::Follower, Place::SessionStateKeys, READ),
    (Role::Follower, Place::DomainKey, DESCRIBE),
    (Role::Follower, Place::DomainKey, UNWRAP),
    (Role::Follower, Place::KeyHomeKey, UNWRAP),
    (Role::Follower, Place::LogKey, UNWRAP),
    (Role::Control, Place::KeyBuckets, OPEN_HOME),
    (Role::Control, Place::KeyBuckets, LIST),
    (Role::Control, Place::DueSigningKeys, CREATE),
    (Role::Control, Place::KeyHomeKey, WRAP),
    (Role::RecoveryNode, Place::SourceKeyBucket, OPEN_HOME),
    (Role::RecoveryNode, Place::SourceLineageKeys, READ),
    (Role::RecoveryNode, Place::SourceRecoveryKeys, READ),
    (Role::RecoveryNode, Place::SourceDomainKey, UNWRAP),
    (Role::RecoveryNode, Place::SourceKeyHomeKey, UNWRAP),
    (Role::RecoveryNode, Place::SourceHistory, READ),
    (Role::RecoveryNode, Place::SourceWitnessCell, WITNESS_READ),
    (Role::RecoveryNode, Place::SourceWitnessExposures, WITNESS_WRITE),
    (Role::RecoveryControl, Place::SourceWitnessCell, WITNESS_WRITE),
    (Role::LossReader, Place::History, LIST),
    (Role::LossReader, Place::History, READ),
    (Role::Keeper, Place::PoolNames, LIST),
    (Role::Keeper, Place::PoolBindings, LIST),
    (Role::Keeper, Place::PoolBindings, READ),
];

/// Logkeeper's own table of what `logkeeper-server` sends, in the names of this file. Change it only with Logkeeper's.
pub const LOGKEEPER_KEEPER: &[(Role, Place, &[Act])] = &[
    (Role::Keeper, Place::KeeperHints, REPLACE),
    (Role::Keeper, Place::KeeperDirectories, REPLACE),
    (Role::Keeper, Place::SegmentKeys, LABEL),
];

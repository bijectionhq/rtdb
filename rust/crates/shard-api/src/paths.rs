//! The gRPC paths of `rtdb.shard.v1.ShardPort`.

pub const SERVICE: &str = "rtdb.shard.v1.ShardPort";
pub const GRANT: &str = "/rtdb.shard.v1.ShardPort/Grant";
pub const GRANT_BATCH: &str = "/rtdb.shard.v1.ShardPort/GrantBatch";
pub const SUBMIT_BATCH: &str = "/rtdb.shard.v1.ShardPort/SubmitBatch";
pub const GRANT_XACT: &str = "/rtdb.shard.v1.ShardPort/GrantXact";
pub const ASK_ERASE_TURN: &str = "/rtdb.shard.v1.ShardPort/AskEraseTurn";
pub const AWAIT_ERASE_TURN: &str = "/rtdb.shard.v1.ShardPort/AwaitEraseTurn";
pub const WITHDRAW_ERASE_TURN: &str = "/rtdb.shard.v1.ShardPort/WithdrawEraseTurn";
pub const XACT_READY: &str = "/rtdb.shard.v1.ShardPort/XactReady";
pub const XACT_END: &str = "/rtdb.shard.v1.ShardPort/XactEnd";
pub const FORWARDED: &str = "/rtdb.shard.v1.ShardPort/Forwarded";
pub const STREAM_ROUND: &str = "/rtdb.shard.v1.ShardPort/StreamRound";
pub const COMPLETENESS: &str = "/rtdb.shard.v1.ShardPort/Completeness";
pub const MARK: &str = "/rtdb.shard.v1.ShardPort/Mark";
pub const REGISTER: &str = "/rtdb.shard.v1.ShardPort/Register";
pub const ATTACH: &str = "/rtdb.shard.v1.ShardPort/Attach";
pub const HOME_EPOCH: &str = "/rtdb.shard.v1.ShardPort/HomeEpoch";
pub const ACK_HOLDS: &str = "/rtdb.shard.v1.ShardPort/AckHolds";
pub const OWED: &str = "/rtdb.shard.v1.ShardPort/Owed";
pub const MAIL: &str = "/rtdb.shard.v1.ShardPort/Mail";
pub const ADMIT: &str = "/rtdb.shard.v1.ShardPort/Admit";
pub const LANDED: &str = "/rtdb.shard.v1.ShardPort/Landed";
pub const REFUSED: &str = "/rtdb.shard.v1.ShardPort/Refused";
pub const RELEASE: &str = "/rtdb.shard.v1.ShardPort/Release";
pub const LOST: &str = "/rtdb.shard.v1.ShardPort/Lost";
pub const REMAIL: &str = "/rtdb.shard.v1.ShardPort/Remail";
pub const LOST_MAIL: &str = "/rtdb.shard.v1.ShardPort/LostMail";
pub const RESOLVE_LOST: &str = "/rtdb.shard.v1.ShardPort/ResolveLost";
pub const REOPENED: &str = "/rtdb.shard.v1.ShardPort/Reopened";
pub const CENSUS_FENCE: &str = "/rtdb.shard.v1.ShardPort/CensusFence";
pub const PUSHED: &str = "/rtdb.shard.v1.ShardPort/Pushed";
pub const PUSHED_AFTER: &str = "/rtdb.shard.v1.ShardPort/PushedAfter";
pub const REGISTERED: &str = "/rtdb.shard.v1.ShardPort/Registered";
pub const UNDECIDED_GRANTS: &str = "/rtdb.shard.v1.ShardPort/UndecidedGrants";
pub const PUBLISH_SHARD_ROOT: &str = "/rtdb.shard.v1.ShardPort/PublishShardRoot";
pub const HANDOFF_TRIM: &str = "/rtdb.shard.v1.ShardPort/HandoffTrim";
pub const TAKE_READ_LEASE: &str = "/rtdb.shard.v1.ShardPort/TakeReadLease";
pub const RENEW_READ_LEASE: &str = "/rtdb.shard.v1.ShardPort/RenewReadLease";
pub const RELEASE_READ_LEASE: &str = "/rtdb.shard.v1.ShardPort/ReleaseReadLease";
pub const BEGIN_TRIM: &str = "/rtdb.shard.v1.ShardPort/BeginTrim";
pub const READ_FLOOR: &str = "/rtdb.shard.v1.ShardPort/ReadFloor";
pub const CUT_TIME: &str = "/rtdb.shard.v1.ShardPort/CutTime";
pub const CUSTODY_FIRING: &str = "/rtdb.shard.v1.ShardPort/CustodyFiring";
pub const CERTIFY_CUT: &str = "/rtdb.shard.v1.ShardPort/CertifyCut";
pub const RESERVE: &str = "/rtdb.shard.v1.ShardPort/Reserve";
pub const CHECK_TURN: &str = "/rtdb.shard.v1.ShardPort/CheckTurn";
pub const END_TURN: &str = "/rtdb.shard.v1.ShardPort/EndTurn";
pub const STAGING_WORK: &str = "/rtdb.shard.v1.ShardPort/StagingWork";
pub const STAGING_DONE: &str = "/rtdb.shard.v1.ShardPort/StagingDone";
pub const FLUSH_WORK: &str = "/rtdb.shard.v1.ShardPort/FlushWork";
pub const FLOOR_WORK: &str = "/rtdb.shard.v1.ShardPort/FloorWork";
pub const FLOOR_DONE: &str = "/rtdb.shard.v1.ShardPort/FloorDone";
pub const REGISTER_SEGMENT: &str = "/rtdb.shard.v1.ShardPort/RegisterSegment";

/// The calls a follower or a feed on a pool node may make: reads of home, the on-demand Mark and registration, and the read
/// lease that holds a cut's retention on the shards it reads, the one system time of its version line (SHARD-v2 ix-interface 2) and the
/// cut home certifies for a read-index read (R49). The read floor and the reservation calls (SHARD-v2 R40: `Reserve`, `CheckTurn`,
/// `EndTurn`) are a shard writer's: a follower decides nothing, and never holds a turn. A follower may read which custody slot holds a
/// reaction cursor's pending firing (`CustodyFiring`, SHARD-v2 R73): a read of home's seat of the pool, which changes nothing.
pub const FOLLOWER_CALLS: [&str; 13] = [
    FORWARDED, STREAM_ROUND, COMPLETENESS, MARK, REGISTER, XACT_READY, XACT_END, TAKE_READ_LEASE, RENEW_READ_LEASE, RELEASE_READ_LEASE,
    CUT_TIME, CERTIFY_CUT, CUSTODY_FIRING,
];

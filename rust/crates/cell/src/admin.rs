//! The operator's admin API on the control process (`peer::Request::Admin`): its requests and their answers, as an
//! operator writes them and the peer protocol carries them.

use rtdb_store::register::{Db, Pool};
use serde::{Deserialize, Serialize};

use crate::lifecycle::restore_points::RestorePoints;
pub use crate::lifecycle::shard_topology::PrefixRange;

/// Requested erasure dependencies for a loss successor.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct EdepStamp {
    pub c: u64,
    pub entries: Vec<EdepEntry>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub floor_witness: Option<Vec<u8>>,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct EdepEntry {
    pub bits: u32,
    pub depth: u8,
    pub version: u64,
}

impl EdepStamp {
    pub(crate) fn admit(self) -> rtdb_value::error::Result<rtdb_history::edep::EdepCoverStamp> {
        use rtdb_history::edep::{EdepCoverStamp, EdepEntry, SurvivorPrefix};
        if self.c != 0 {
            return EdepCoverStamp::from_client(self.c, &[], None);
        }
        let entries = self.entries.into_iter().map(|entry| {
            Ok(EdepEntry { prefix: SurvivorPrefix::new(entry.bits, entry.depth)?, version: entry.version })
        }).collect::<rtdb_value::error::Result<Vec<_>>>()?;
        EdepCoverStamp::from_client(0, &entries, None)
    }
}

/// An operator's admin request.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "operation", rename_all = "snake_case", deny_unknown_fields)]
pub enum Request {
    /// Declare loss of one installation's lineage and enrollment objects and recover them from settled heads.
    RebuildFenceRegisters { namespace: rtdb_typed::fence::FenceNamespace, rebuild: uuid::Uuid },
    /// A new, empty database named `name` in `pool`, keeping `window_secs` of history
    /// (default and cap governed by the pool's `HistoryPolicy`).
    Create {
        name: String,
        pool: Pool,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        window_secs: Option<u64>,
    },
    /// End the database `name` binds; disposal follows from its timer.
    Drop { name: String },
    /// A new database `child`, forked from `parent` as of `as_of_micros` or at its head.
    /// `window_secs` defaults to the parent's window, capped by the pool's `HistoryPolicy`.
    Fork {
        parent: String,
        child: String,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        as_of_micros: Option<i64>,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        window_secs: Option<u64>,
    },
    /// Resolve `as_of_micros` to a surviving cut and restore `name` in place.
    /// With `keep_undone`, the undone head is first kept as a fork bound to that name in the same pool.
    Restore {
        name: String,
        as_of_micros: i64,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        keep_undone: Option<String>,
    },
    /// Move `name` to `to_pool`, in the same storage domain: a pool in another domain is refused `rtdb.multi/move-domain`.
    /// Answers `Routed`, stamped with the route generation that names `to_pool`.
    Move { name: String, to_pool: Pool },
    /// Declare `name`'s awake database lost (two of its segment's three keepers gone). Operator only: `keepers` names
    /// at least two lost members of the segment (keeper ids in hex), `terminated` their instances, `statement` how the
    /// termination was established, and `confirmed` says they are terminated, not merely unreachable.
    ///
    /// With `shard`, the owner `shard` of `name`'s database of more than one shard is declared lost while home survives (SHARD-v2
    /// R60 S4): the keepers named are the lost shard database's, the whole database restores in place to the loss's cut, and the
    /// answer is `Restored`, whose receipt names the cut, the undone interval and the cause.
    DeclareLoss {
        name: String,
        keepers: Vec<String>,
        terminated: Vec<String>,
        statement: String,
        confirmed: bool,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        shard: Option<u32>,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        edep_stamp: Option<EdepStamp>,
    },
    /// Point `name`'s route at `pool`, which must bind it: repairs a route a crashed create or move left. Answers `Routed`.
    Route { name: String, pool: Pool },
    /// Keep `name`'s superseded versions for `window_secs` of system time: more than 0 and at most the pool's
    /// `HistoryPolicy::max_window`. Widening applies only going forward: history the old window already let go stays gone.
    SetHistoryWindow { name: String, window_secs: u64 },
    EditCensusRegister { name: String, declaration: rtdb_format::census::CensusRegister },
    /// `name`'s readable floor and restorable range. A parked database wakes to answer.
    RestorePoints { name: String },
    /// Read the current database bound by a name without waking it.
    Resolve { name: String },
    /// Read the equivocation that quarantined the database without waking it.
    ReadQuarantine { name: String },
    /// Accept the verified held seal for a particular database.
    AcceptQuarantine { name: String, db: Db, seal: Vec<u8> },
    /// The pool-signer entry of `pool`'s current grant root set, which verifies the pool's signed births, restore
    /// markers and purge receipts. `name` is the database the operator binds under it; the answer echoes it.
    PoolSigner { name: String, pool: Pool },
    /// Give `ranges`, whole four-byte prefixes `giver` owns (home, shard 0, by default), to the new shard `receiver`
    /// (SHARD-v2 R4). `node` is the node that holds the receiver's writer seat, recorded by the same `Place`; without it
    /// the receiver runs on the node that writes the database. `shards` is the number of shards the database runs, home
    /// included, if this split starts its shard runtime; it defaults to `receiver + 1`. Operator only.
    Split {
        name: String,
        #[serde(default, skip_serializing_if = "is_home")]
        giver: u32,
        receiver: u32,
        ranges: Vec<PrefixRange>,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        node: Option<String>,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        shards: Option<u32>,
    },
    /// Give every place of the shard `shard` back to home and end it. Operator only.
    Merge { name: String, shard: u32 },
}

fn is_home(shard: &u32) -> bool { *shard == 0 }

/// The answer to an admin request.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "outcome", rename_all = "snake_case")]
pub enum Reply {
    Done,
    FenceRegistersRebuilt { issuer: rtdb_typed::fence::FenceIssuer },
    /// A new database (create, fork, a declared loss's successor) exists and `name` binds it.
    Created { name: String, db: Db, scope: crate::records::ServingScope },
    /// The restore landed; `kept` holds the undone head when `keep_undone` was given.
    Restored {
        name: String,
        receipt: crate::records::RestoreReceipt,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        kept: Option<Db>,
    },
    /// The readable floor and restorable range of `name`.
    RestorePoints { name: String, points: RestorePoints },
    /// The name no longer binds a database.
    Gone,
    /// `name` routes to `pool` at RTDB's route generation `route_generation`: a move's or a route repair's receipt.
    /// A client's pool hint takes it and is replaced only by a higher generation.
    Routed { name: String, pool: Pool, route_generation: crate::records::RouteGeneration },
    /// The name and its database, when it has a current binding.
    Resolved { name: String, db: Option<Db> },
    Quarantine {
        db: Db,
        incident: Option<crate::records::QuarantineRecord>,
    },
    /// The pool-signer entry of a pool's current grant root set, for the database `name`.
    PoolSigner { name: String, pool_signer: PublishedPoolSigner },
    /// The split landed: the `Place` at `place` gave the shard `receiver` its ranges under `epoch`.
    Split { name: String, receiver: u32, place: u64, epoch: u64 },
    /// The merge landed: the `Place` at `place` gave the shard's places back to home.
    Merged { name: String, shard: u32, place: u64 },
}

/// The pool-signer entry of a pool's published grant root set: its cell, pool, activation version and key
/// (base64 DER SubjectPublicKeyInfo), as a standalone installation's binding names it.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct PublishedPoolSigner {
    pub cell: String,
    pub pool: String,
    pub activation: u64,
    pub key: String,
}

impl PublishedPoolSigner {
    pub fn new(cell: &str, pool: &str, slot: &rtdb_trust::capability::PoolSignerSlot) -> Self {
        use base64::Engine as _;
        Self {
            cell: cell.to_owned(),
            pool: pool.to_owned(),
            activation: slot.version(),
            key: base64::engine::general_purpose::STANDARD.encode(slot.key().spki()),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn refuses_the_retired_bulk_root_operation() {
        let request = serde_json::json!({ "operation": "set_grant_roots", "pool": "pool", "version": 1, "roots": {} });
        assert!(serde_json::from_value::<Request>(request).is_err());
    }

    use crate::lifecycle::restore_points::{ReadableFloor, RestorableRange};

    #[test]
    fn admin_requests_read_as_operators_write_them() {
        let request: Request = serde_json::from_str(r#"{"operation":"restore","name":"orders","as_of_micros":5,"keep_undone":"orders-undone"}"#).unwrap();
        assert_eq!(request, Request::Restore { name: "orders".into(), as_of_micros: 5, keep_undone: Some("orders-undone".into()) });
        let request: Request = serde_json::from_str(r#"{"operation":"declare_loss","name":"orders","keepers":["1","2"],"terminated":["i-1"],"statement":"console","confirmed":true}"#).unwrap();
        assert!(matches!(request, Request::DeclareLoss { confirmed: true, shard: None, .. }));
        let request: Request = serde_json::from_str(r#"{"operation":"declare_loss","name":"orders","keepers":["1","2"],"terminated":["i-1"],"statement":"console","confirmed":true,"shard":2}"#).unwrap();
        assert!(matches!(request, Request::DeclareLoss { shard: Some(2), .. }), "SHARD-v2 R60 S4: an owner of a database of shards");
        assert!(serde_json::from_str::<Request>(r#"{"operation":"create","name":"x"}"#).is_err(), "a create names its pool");
        let request: Request = serde_json::from_str(r#"{"operation":"set_history_window","name":"orders","window_secs":86400}"#).unwrap();
        assert_eq!(request, Request::SetHistoryWindow { name: "orders".into(), window_secs: 86_400 });
        let request: Request = serde_json::from_str(r#"{"operation":"restore_points","name":"orders"}"#).unwrap();
        assert_eq!(request, Request::RestorePoints { name: "orders".into() });
        assert!(serde_json::from_str::<Request>(r#"{"operation":"set_tier","name":"orders","tier":"free"}"#).is_err());
        let request: Request = serde_json::from_str(r#"{"operation":"create","name":"x","pool":"p"}"#).unwrap();
        assert_eq!(request, Request::Create { name: "x".into(), pool: Pool::new("p"), window_secs: None });
        let request: Request = serde_json::from_str(r#"{"operation":"fork","parent":"x","child":"y","window_secs":60}"#).unwrap();
        assert_eq!(request, Request::Fork { parent: "x".into(), child: "y".into(), as_of_micros: None, window_secs: Some(60) });
        let request: Request = serde_json::from_str(r#"{"operation":"pool_signer","name":"x","pool":"p"}"#).unwrap();
        assert_eq!(request, Request::PoolSigner { name: "x".into(), pool: Pool::new("p") });
    }

    #[test]
    fn split_and_merge_read_as_operators_write_them() {
        let request: Request = serde_json::from_str(
            r#"{"operation":"split","name":"orders","receiver":1,"ranges":[{"start":1073741824,"end":2147483648}],"node":"node-b"}"#).unwrap();
        assert_eq!(request, Request::Split {
            name: "orders".into(), giver: 0, receiver: 1, ranges: vec![PrefixRange { start: 0x4000_0000, end: Some(0x8000_0000) }],
            node: Some("node-b".into()), shards: None,
        });
        let request: Request = serde_json::from_str(r#"{"operation":"merge","name":"orders","shard":1}"#).unwrap();
        assert_eq!(request, Request::Merge { name: "orders".into(), shard: 1 });
        assert!(serde_json::from_str::<Request>(r#"{"operation":"split","name":"o","receiver":1,"ranges":[],"bytes":1}"#).is_err());
        assert!(serde_json::from_str::<Request>(r#"{"operation":"merge","name":"o"}"#).is_err(), "a merge names its shard");
    }

    #[test]
    fn a_move_receipt_names_the_pool_and_its_route_generation() {
        let reply = Reply::Routed { name: "orders".into(), pool: Pool::new("p2"), route_generation: crate::records::RouteGeneration(3) };
        assert_eq!(serde_json::to_value(&reply).unwrap(), serde_json::json!({
            "outcome": "routed", "name": "orders", "pool": "p2", "route_generation": 3,
        }));
    }

    #[test]
    fn pool_signer_answers_the_published_entry() {
        let slot = rtdb_trust::capability::PoolSigner::new(3, &[7; 32]).slot();
        let signer = PublishedPoolSigner::new("cell", "local", &slot);
        let wire = serde_json::to_value(Reply::PoolSigner { name: "x".into(), pool_signer: signer.clone() }).unwrap();
        assert_eq!(wire["outcome"], "pool_signer");
        assert_eq!(wire["name"], "x");
        assert_eq!(wire["pool_signer"]["activation"], 3);
        assert_eq!(wire["pool_signer"]["pool"], "local");
        use base64::Engine as _;
        let der = base64::engine::general_purpose::STANDARD.decode(&signer.key).unwrap();
        assert_eq!(der, slot.key().spki());
    }

    #[test]
    fn restore_points_answer_the_floor_and_range_apart() {
        let points = RestorePoints {
            readable_floor: ReadableFloor { system_time_micros: 1, history_window_secs: 604_800 },
            restorable: RestorableRange { from_micros: 2, through_micros: 3 },
        };
        let wire = serde_json::to_value(Reply::RestorePoints { name: "orders".into(), points }).unwrap();
        assert_eq!(wire, serde_json::json!({
            "outcome": "restore_points", "name": "orders",
            "points": {"readable_floor": {"system_time_micros": 1, "history_window_secs": 604_800},
                       "restorable": {"from_micros": 2, "through_micros": 3}},
        }));
    }
}

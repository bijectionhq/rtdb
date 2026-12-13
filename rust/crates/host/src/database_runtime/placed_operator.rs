use rtdb_cell::admin::{Reply, Request};
use rtdb_cell::control::{AdminExtension, ControlPlane};
use rtdb_cell::decide::{LossEvidence, check_loss_evidence, log_evidence};
use rtdb_cell::errors::SHARD_TOPOLOGY;
use rtdb_cell::lifecycle::desk::LifecycleVerb;
use rtdb_cell::lifecycle::extension::{ExtensionOrder, ExtensionPayload, ExtensionWriter, LifecycleExtension, unsupported};
use rtdb_cell::records::RestoreReceipt;
use rtdb_format::log_record::shard::ShardId;
use rtdb_shard::{OwnerLoss, WriterShards as _};
use rtdb_shard_api::admin::{PrefixRange, ShardSplit, SplitRefusal};
use rtdb_store::register::Db;
use rtdb_value::error::{Anomaly, Result as DbResult};
use serde::{Deserialize, Serialize};

use super::super::{OperatorCommand, OperatorFlags};

const FAMILY: &str = "rtdb.shard/lifecycle/v1";

#[derive(Serialize, Deserialize)]
#[serde(tag = "verb", rename_all = "snake_case", deny_unknown_fields)]
enum AdminOrder {
    Split {
        name: String,
        #[serde(default)]
        giver: u32,
        receiver: u32,
        ranges: Vec<PrefixRange>,
        node: Option<String>,
        shards: Option<u32>,
    },
    Merge { name: String, shard: u32 },
    DeclareOwnerLost {
        name: String,
        shard: u32,
        keepers: Vec<String>,
        terminated: Vec<String>,
        statement: String,
        confirmed: bool,
    },
}

#[derive(Serialize, Deserialize)]
#[serde(rename_all = "snake_case", deny_unknown_fields)]
enum Order {
    Split { split: ShardSplit },
    Merge { shard: u32 },
    DeclareOwnerLost { shard: u32, successor: Db, evidence: LossEvidence },
}

#[derive(Serialize, Deserialize)]
#[serde(rename_all = "snake_case", deny_unknown_fields)]
enum Outcome {
    Split { database: Db, receiver: u32, place: u64, epoch: u64 },
    Merged { database: Db, shard: u32, place: u64 },
    OwnerLost { marker_position: u64, receipt: Box<RestoreReceipt> },
}

#[derive(Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct AdminOutcome {
    name: String,
    result: Outcome,
}

fn encode(value: &impl Serialize) -> DbResult<ExtensionPayload> {
    let bytes = serde_json::to_vec(value)
        .map_err(|error| Anomaly::from_code(rtdb_cell::errors::REQUEST_FINGERPRINT, error.to_string()))?;
    Ok(ExtensionPayload::new(FAMILY, bytes))
}

fn decode<T: serde::de::DeserializeOwned>(payload: &ExtensionPayload, code: rtdb_value::error::Code) -> DbResult<T> {
    let (family, bytes) = payload.parts();
    if family != FAMILY {
        return Err(unsupported());
    }
    serde_json::from_slice(bytes).map_err(|error| Anomaly::from_code(code, error.to_string()))
}

fn split_refusal(refusal: SplitRefusal) -> Anomaly {
    Anomaly::from_code(SHARD_TOPOLOGY, refusal.message())
}

pub(super) const COMMANDS: &[OperatorCommand] = &[
    OperatorCommand {
        name: "split",
        flags: &["control", "name", "giver", "receiver", "ranges", "node", "shards"],
        usage: "       rtdb split OPERATOR --control ADDR --name NAME --receiver N --ranges START:END[,...] [--giver N] [--node NODE-ID] [--shards N]",
        decode: split,
        render,
    },
    OperatorCommand {
        name: "merge",
        flags: &["control", "name", "shard"],
        usage: "       rtdb merge OPERATOR --control ADDR --name NAME --shard N",
        decode: merge,
        render,
    },
    OperatorCommand {
        name: "declare-owner-loss",
        flags: &["control", "name", "shard", "keepers", "terminated", "statement", "confirmed"],
        usage: "       rtdb declare-owner-loss OPERATOR --control ADDR --name NAME --shard N --keepers HEX,HEX --terminated INSTANCE[,INSTANCE...] --statement TEXT --confirmed true",
        decode: declare_owner_loss,
        render,
    },
];

fn optional<'a>(flags: &'a OperatorFlags, name: &str) -> Option<&'a str> {
    flags.get(name).and_then(|value| value.as_deref())
}

fn required<'a>(flags: &'a OperatorFlags, name: &str) -> Result<&'a str, String> {
    optional(flags, name).ok_or_else(|| format!("--{name} is required"))
}

fn number(flags: &OperatorFlags, name: &str) -> Result<u32, String> {
    required(flags, name)?.parse().map_err(|_| format!("--{name} must be a number"))
}

fn ranges(text: &str) -> Result<Vec<PrefixRange>, String> {
    fn prefix(text: &str) -> Result<u32, String> {
        let parsed = match text.strip_prefix("0x") {
            Some(hex) => u32::from_str_radix(hex, 16),
            None => text.parse(),
        };
        parsed.map_err(|_| format!("--ranges names a prefix that is not a four-byte number: {text}"))
    }

    text.split(',').map(|range| {
        let (start, end) = range.split_once(':').ok_or_else(|| format!("--ranges takes START:END, not {range}"))?;
        Ok(PrefixRange { start: prefix(start)?, end: if end.is_empty() { None } else { Some(prefix(end)?) } })
    }).collect()
}

fn split(flags: &OperatorFlags) -> Result<Request, String> {
    let order = AdminOrder::Split {
        name: required(flags, "name")?.to_owned(),
        giver: optional(flags, "giver").map_or(Ok(0), |_| number(flags, "giver"))?,
        receiver: number(flags, "receiver")?,
        ranges: ranges(required(flags, "ranges")?)?,
        node: optional(flags, "node").map(str::to_owned),
        shards: optional(flags, "shards").map(|_| number(flags, "shards")).transpose()?,
    };
    encode(&order).map(Request::Extension).map_err(|error| error.to_string())
}

fn merge(flags: &OperatorFlags) -> Result<Request, String> {
    let order = AdminOrder::Merge { name: required(flags, "name")?.to_owned(), shard: number(flags, "shard")? };
    encode(&order).map(Request::Extension).map_err(|error| error.to_string())
}

fn declare_owner_loss(flags: &OperatorFlags) -> Result<Request, String> {
    let order = AdminOrder::DeclareOwnerLost {
        name: required(flags, "name")?.to_owned(),
        shard: number(flags, "shard")?,
        keepers: required(flags, "keepers")?.split(',').map(str::to_owned).collect(),
        terminated: required(flags, "terminated")?.split(',').map(str::to_owned).collect(),
        statement: required(flags, "statement")?.to_owned(),
        confirmed: required(flags, "confirmed")?.parse().map_err(|_| "--confirmed must be true or false".to_owned())?,
    };
    encode(&order).map(Request::Extension).map_err(|error| error.to_string())
}

fn render(reply: Reply) -> DbResult<serde_json::Value> {
    use serde_json::json;
    match reply {
        Reply::Extension(payload) => {
            let AdminOutcome { name, result } = decode(&payload, rtdb_cell::errors::ACT_ANSWER)?;
            Ok(match result {
                Outcome::Split { receiver, place, epoch, .. } => json!({
                    "outcome": "split", "name": name, "receiver": receiver, "place": place, "epoch": epoch,
                }),
                Outcome::Merged { shard, place, .. } => json!({
                    "outcome": "merged", "name": name, "shard": shard, "place": place,
                }),
                Outcome::OwnerLost { receipt, .. } => json!({ "outcome": "restored", "name": name, "receipt": receipt }),
            })
        }
        Reply::Gone => Ok(json!({ "outcome": "gone" })),
        other => Err(Anomaly::from_code(rtdb_cell::errors::ACT_ANSWER, format!("Unexpected operator answer: {other:?}"))),
    }
}

pub(super) struct Admin;

impl LifecycleExtension for Admin {
    fn open(&self, order: &ExtensionPayload) -> DbResult<Box<dyn ExtensionOrder>> {
        Ok(Box::new(decode::<Order>(order, SHARD_TOPOLOGY)?))
    }
}

#[async_trait::async_trait]
impl AdminExtension for Admin {
    async fn execute(&self, control: &ControlPlane, request: ExtensionPayload) -> DbResult<Reply> {
        let order: AdminOrder = decode(&request, SHARD_TOPOLOGY)?;
        let name = match &order {
            AdminOrder::Split { name, .. } | AdminOrder::Merge { name, .. } | AdminOrder::DeclareOwnerLost { name, .. } => name.clone(),
        };
        let result = control.admit_operator_extension(&name, || {
            let order = match order {
                AdminOrder::Split { giver, receiver, ranges, node, shards, .. } => Order::Split { split: ShardSplit {
                    giver, receiver, places: ranges, node,
                    shards: shards.unwrap_or_else(|| receiver.saturating_add(1)),
                }},
                AdminOrder::Merge { shard, .. } => Order::Merge { shard },
                AdminOrder::DeclareOwnerLost { shard, keepers, terminated, statement, confirmed, .. } => Order::DeclareOwnerLost {
                    shard,
                    successor: Db(uuid::Uuid::new_v4()),
                    evidence: LossEvidence::from_operator(keepers, terminated, statement, confirmed)?,
                },
            };
            encode(&order)
        }).await?;
        match result {
            Some(result) => {
                let result = decode(&result, rtdb_cell::errors::ACT_ANSWER)?;
                Ok(Reply::Extension(encode(&AdminOutcome { name, result })?))
            }
            None => Ok(Reply::Gone),
        }
    }
}

#[async_trait::async_trait]
impl ExtensionOrder for Order {
    fn verb(&self) -> LifecycleVerb {
        match self {
            Self::Split { .. } => LifecycleVerb::Extension { family: FAMILY, verb: "split" },
            Self::Merge { .. } => LifecycleVerb::Extension { family: FAMILY, verb: "merge" },
            Self::DeclareOwnerLost { .. } => LifecycleVerb::DeclareLost,
        }
    }

    fn rebuilds(&self, db: Db) -> Option<Db> {
        match self {
            Self::Split { .. } | Self::Merge { .. } => None,
            Self::DeclareOwnerLost { .. } => Some(db),
        }
    }

    fn canonical(&self) -> DbResult<ExtensionPayload> { encode(self) }

    fn validate(&self) -> DbResult<()> {
        match self {
            Self::Split { split } => { split.prepare().map_err(split_refusal)?; }
            Self::Merge { shard: 0 } => {
                return Err(Anomaly::from_code(SHARD_TOPOLOGY, "Home never merges into another shard"));
            }
            Self::Merge { .. } => {}
            Self::DeclareOwnerLost { shard, evidence, .. } => {
                check_loss_evidence(evidence)?;
                if *shard == 0 {
                    return Err(Anomaly::from_code(SHARD_TOPOLOGY,
                        "Home's loss is declared on its database; an owner's loss names a shard other than home"));
                }
            }
        }
        Ok(())
    }

    async fn execute(&self, writer: ExtensionWriter<'_>) -> DbResult<ExtensionPayload> {
        let database = writer.db();
        let outcome = match self {
            Self::Split { split } => {
                let (place, epoch) = split.prepare().map_err(split_refusal)?.execute(writer.writer()).await?;
                Outcome::Split { database, receiver: split.receiver, place, epoch }
            }
            Self::Merge { shard } => {
                let place = writer.writer().merge_shard(ShardId(*shard)).await?.0;
                Outcome::Merged { database, shard: *shard, place }
            }
            Self::DeclareOwnerLost { shard, successor, evidence } => {
                let owner = ShardId(*shard);
                let loss = OwnerLoss { shard: owner, successor: successor.0, evidence: log_evidence(evidence) };
                let batch = writer.writer().declare_owners_lost(vec![loss]).await?;
                let restored = batch.into_owner_restore(owner, successor.0)?;
                let (receipt, marker_position) = RestoreReceipt::from_in_place(writer.scope().await?, restored);
                Outcome::OwnerLost { marker_position, receipt: Box::new(receipt) }
            }
        };
        encode(&outcome)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn an_unknown_operator_extension_family_uses_the_cell_refusal() {
        let payload = ExtensionPayload::new("other/v1", b"{}".to_vec());
        let error = decode::<serde_json::Value>(&payload, SHARD_TOPOLOGY).unwrap_err();
        assert_eq!(error.code, rtdb_cell::errors::EXTENSION_UNSUPPORTED);
    }

    #[test]
    fn owner_loss_keeps_the_declared_loss_right_and_complete_keeper_evidence() {
        let db = Db(uuid::Uuid::from_u128(1));
        let successor = Db(uuid::Uuid::from_u128(2));
        let evidence = LossEvidence {
            keepers: vec![u128::MAX, u128::MAX - 1],
            terminated: vec!["i-1".into(), "i-2".into()],
            statement: "terminated by the operator".into(),
            confirmed: true,
        };
        let order = |shard, evidence| Order::DeclareOwnerLost { shard, successor, evidence };
        let placed = order(1, evidence.clone());
        let canonical = placed.canonical().unwrap();
        let opened = Admin.open(&canonical).unwrap();
        assert_eq!(opened.verb(), LifecycleVerb::DeclareLost);
        assert_eq!(opened.rebuilds(db), Some(db));
        assert_eq!(opened.canonical().unwrap(), canonical);
        assert_ne!(order(2, evidence.clone()).canonical().unwrap(), canonical);
        assert!(opened.validate().is_ok());
        assert_eq!(order(0, evidence.clone()).validate().unwrap_err().code, SHARD_TOPOLOGY);
        let unconfirmed = LossEvidence { confirmed: false, ..evidence };
        assert_eq!(order(1, unconfirmed).validate().unwrap_err().code, rtdb_cell::errors::LOSS_UNCONFIRMED);
    }

    #[test]
    fn empty_split_and_home_merge_are_refused() {
        let split = Order::Split { split: ShardSplit { giver: 0, receiver: 1, places: Vec::new(), node: None, shards: 2 } };
        assert_eq!(split.validate().unwrap_err().code, SHARD_TOPOLOGY);
        assert_eq!(Order::Merge { shard: 0 }.validate().unwrap_err().code, SHARD_TOPOLOGY);
    }
}

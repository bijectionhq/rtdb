use rtdb_reclaim::{Epoch, Grant, Incarnation, Name, Position, Settled, SourcePosition, Src};
use rtdb_types::{
    Result, dst_trace,
    kernel::{Cut, Intake, KeyName, ObjectName, Pos},
};
use serde_json::{Value, json};

pub(super) enum CasChange {
    Other(&'static str),
    TrimReplica(Position),
    TrimSource {
        source: Src,
        through: SourcePosition,
    },
}

impl From<&'static str> for CasChange {
    fn from(change: &'static str) -> Self {
        Self::Other(change)
    }
}

impl CasChange {
    fn label(&self) -> &'static str {
        match self {
            Self::Other(label) => label,
            Self::TrimReplica(_) => "trim_replica",
            Self::TrimSource { .. } => "trim_source",
        }
    }

    fn trim_fields(&self) -> Option<Value> {
        match self {
            Self::Other(_) => None,
            Self::TrimReplica(through) => Some(json!({"replica": {"through": through}})),
            Self::TrimSource { source, through } => {
                let identity = match source {
                    Src::Source => json!({"kind": "source"}),
                    Src::External(id) => json!({"kind": "external", "id": id}),
                };
                let (time, ordinal) = through.parts();
                Some(json!({"source": {
                    "identity": identity,
                    "through": {"time": time, "ordinal": ordinal},
                }}))
            }
        }
    }
}

pub(super) struct CasObservation {
    pub database: Incarnation,
    pub epoch: Option<Epoch>,
    pub head: Position,
    pub change: CasChange,
    pub grants: Vec<Grant>,
}

pub(super) fn observe_cas(
    context: Option<&CasObservation>,
    expected: u64,
    replacement: u64,
    result: &Result<bool>,
) {
    dst_trace::record("reclamation_cas", || {
        cas_fields(context, expected, replacement, result)
    });
}

fn cas_fields(
    context: Option<&CasObservation>,
    expected: u64,
    replacement: u64,
    result: &Result<bool>,
) -> Value {
    let mut event = json!({
        "expected_revision": expected,
        "replacement_revision": replacement,
        "outcome": match result {
            Ok(true) => "committed",
            Ok(false) => "conflict",
            Err(_) => "unknown",
        },
    });
    if let Some(context) = context {
        event["database"] = json!(incarnation(context.database));
        event["epoch"] = json!(context.epoch);
        event["head"] = json!(context.head);
        event["change"] = json!(context.change.label());
        if let Some(trim) = context.change.trim_fields() {
            event["trim"] = trim;
        }
        event["grants"] = json!(
            context
                .grants
                .iter()
                .map(grant_identity)
                .collect::<Vec<_>>()
        );
    }
    event
}

pub(super) fn observe_grant(grant: &Grant, revision: u64) {
    dst_trace::record(
        "reclamation_grant_readback",
        || json!({"database": incarnation(grant.database()), "revision": revision, "grant": grant_identity(grant)}),
    );
}

pub(super) fn observe_delete(grant: &Grant, outcome: Settled) {
    dst_trace::record("reclamation_delete_confirmed", || {
        json!({
            "database": incarnation(grant.database()),
            "grant": grant_identity(grant),
            "outcome": match outcome {
                Settled::Deleted => "deleted",
                Settled::ConclusivelyAbsent => "absent",
            },
        })
    });
}

fn incarnation(id: Incarnation) -> String {
    dst_trace::hex(&id.0)
}

fn grant_identity(grant: &Grant) -> Value {
    json!({
        "name": name(grant.name()),
        "digest": grant.digest().as_ref().map(|digest| dst_trace::hex(digest)),
    })
}

fn name(name: &Name) -> Value {
    match name {
        Name::Obj(ObjectName {
            incarnation: producer,
            seq,
        }) => json!({"object": {"producer": incarnation(*producer), "sequence": seq}}),
        Name::Key(KeyName { domain, generation }) => {
            json!({"key": {"domain": incarnation(*domain), "generation": generation}})
        }
        Name::Pos(Pos(position)) => json!({"replica": position}),
        Name::Cut(Cut {
            incarnation: database,
            through,
        }) => json!({"cut": {"database": incarnation(*database), "through": through.0}}),
        Name::Src(Intake { src, coord }) => match src {
            Src::Source => {
                json!({"source": {"kind": "source", "time": coord.t.0, "ordinal": coord.ord}})
            }
            Src::External(id) => {
                json!({"source": {"kind": "external", "id": id, "time": coord.t.0, "ordinal": coord.ord}})
            }
        },
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn ledger_trace_binds_trim_to_the_inclusive_replica_or_exact_source_floor() {
        let cases = [
            (
                CasChange::TrimReplica(9),
                "trim_replica",
                json!({"replica": {"through": 9}}),
            ),
            (
                CasChange::TrimSource {
                    source: Src::Source,
                    through: SourcePosition::from_parts(10, 4),
                },
                "trim_source",
                json!({"source": {
                    "identity": {"kind": "source"},
                    "through": {"time": 10, "ordinal": 4},
                }}),
            ),
            (
                CasChange::TrimSource {
                    source: Src::External("source".into()),
                    through: SourcePosition::from_parts(10, 4),
                },
                "trim_source",
                json!({"source": {
                    "identity": {"kind": "external", "id": "source"},
                    "through": {"time": 10, "ordinal": 4},
                }}),
            ),
        ];
        for (change, label, expected) in cases {
            let context = CasObservation {
                database: Incarnation([4; 32]),
                epoch: Some(1),
                head: 12,
                change,
                grants: Vec::new(),
            };
            let event = cas_fields(Some(&context), 20, 21, &Ok(true));
            assert_eq!(event["change"], label);
            assert_eq!(event["trim"], expected);
        }
    }

    #[test]
    fn ledger_trace_distinguishes_confirmed_conflicted_and_uncertain_cas() {
        let context = CasObservation {
            database: Incarnation([0xff; 32]),
            epoch: Some(u64::MAX),
            head: 12,
            change: "advance_head".into(),
            grants: Vec::new(),
        };
        let unknown = Err(rtdb_types::Anomaly::fault(
            "test",
            "provider reply unavailable",
        ));
        for (result, outcome) in [
            (Ok(true), "committed"),
            (Ok(false), "conflict"),
            (unknown, "unknown"),
        ] {
            let event = cas_fields(Some(&context), 20, 21, &result);
            assert_eq!(
                event["database"],
                "ffffffffffffffffffffffffffffffffffffffffffffffffffffffffffffffff"
            );
            assert_eq!(event["head"], 12);
            assert_eq!(event["epoch"], u64::MAX);
            assert_eq!(event["expected_revision"], 20);
            assert_eq!(event["replacement_revision"], 21);
            assert_eq!(event["outcome"], outcome);
        }
    }
}

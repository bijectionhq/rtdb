use {crate::{Cuts, Epoch, Grant, LocalId, Position, SourcePosition}, rtdb_budget::kernel::{DatabaseId, Name, Src}};
#[cfg(test)]
use crate::{DisposalImage, erase::disposal::TerminalReadback};
use rtdb_observe::diagnostic_trace;
use rtdb_value::ordered_hex::hex_bytes;
use {rtdb_value::{error::Result, coord::Version}, rtdb_budget::kernel::{Cut, Intake, KeyName, ObjectName}, rtdb_store::DeleteOutcome};
use serde_json::{Value, json};

pub(super) enum CasChange {
    Other(&'static str),
    Session {
        session: DatabaseId,
        transition: SessionTransition,
    },
    #[cfg(test)]
    TerminalArm {
        terminal: TerminalReadback,
        attempt: u64,
        deadline_micros: i64,
        acknowledged: bool,
    },
    #[cfg(test)]
    TerminalDisposal {
        marker: DisposalImage,
        applied_at_micros: i64,
    },
    TrimReplica(Position),
    TrimSource {
        source: Src,
        through: SourcePosition,
    },
}

pub(super) enum SessionTransition {
    Register,
    Replace,
    Renew,
    Fence,
    Expire { observed_renewal_revision: u64 },
}

impl SessionTransition {
    fn label(&self) -> &'static str {
        match self {
            Self::Register => "register_session",
            Self::Replace => "replace_session",
            Self::Renew => "renew_session",
            Self::Fence => "fence_session",
            Self::Expire { .. } => "expire_session",
        }
    }

    fn observed_renewal_revision(&self) -> Option<u64> {
        match self {
            Self::Expire {
                observed_renewal_revision,
            } => Some(*observed_renewal_revision),
            _ => None,
        }
    }
}

pub(super) struct SessionObservation {
    pub renewal_revision: Option<u64>,
    pub cuts: Vec<Cuts>,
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
            Self::Session { transition, .. } => transition.label(),
            #[cfg(test)]
            Self::TerminalArm { .. } => "erasure_disposal_arm",
            #[cfg(test)]
            Self::TerminalDisposal { .. } => "erasure_dispose",
            Self::TrimReplica(_) => "trim_replica",
            Self::TrimSource { .. } => "trim_source",
        }
    }

    #[cfg(test)]
    fn terminal_fields(&self, expected_revision: u64) -> Option<Value> {
        match self {
            Self::TerminalArm {
                terminal,
                attempt,
                deadline_micros,
                acknowledged,
            } => {
                let mut fields = terminal_identity(terminal);
                fields["attempt"] = json!(attempt);
                fields["deadline_micros"] = json!(deadline_micros);
                fields["acknowledged"] = json!(acknowledged);
                Some(fields)
            }
            Self::TerminalDisposal {
                marker,
                applied_at_micros,
            } => {
                let mut fields = terminal_identity(&marker.terminal);
                fields["acknowledged_deadline_micros"] = json!(marker.deadline);
                fields["applied_at_micros"] = json!(applied_at_micros);
                fields["arm_readback_revision"] = json!(expected_revision);
                Some(fields)
            }
            _ => None,
        }
    }

    fn trim_fields(&self) -> Option<Value> {
        match self {
            Self::Other(_) | Self::Session { .. } => None,
            #[cfg(test)]
            Self::TerminalArm { .. } | Self::TerminalDisposal { .. } => None,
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
    pub database: DatabaseId,
    pub epoch: Option<Epoch>,
    pub head: Position,
    pub change: CasChange,
    pub session: Option<SessionObservation>,
    pub grants: Vec<Grant>,
}

fn observe_cas(
    context: Option<&CasObservation>,
    expected: u64,
    replacement: u64,
    result: &Result<bool>,
) {
    diagnostic_trace::record("reclamation_cas", || {
        cas_fields(context, expected, replacement, result)
    });
}

impl rtdb_unit_store::ledger::CasObserver for CasObservation {
    fn finished(&self, expected: u64, replacement: u64, result: &Result<bool>) {
        observe_cas(Some(self), expected, replacement, result);
    }
}

#[cfg(test)]
fn terminal_identity(terminal: &TerminalReadback) -> Value {
    json!({
        "database_id": database_id(terminal.database_id),
        "final_position": terminal.final_database_position,
        "last_record_digest": hex_bytes(&terminal.last_record_digest),
        "terminal_digest": hex_bytes(&terminal.terminal_digest),
    })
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
        event["database"] = json!(database_id(context.database));
        event["epoch"] = json!(context.epoch);
        event["head"] = json!(context.head);
        event["change"] = json!(context.change.label());
        if let Some(trim) = context.change.trim_fields() {
            event["trim"] = trim;
        }
        if let (
            CasChange::Session {
                session,
                transition,
            },
            Some(coverage),
        ) = (&context.change, &context.session)
        {
            event["session"] = json!({
                "identity": database_id(*session),
                "renewal_revision": coverage.renewal_revision,
                "observed_renewal_revision": transition.observed_renewal_revision(),
                "cuts": coverage.cuts.iter().map(|cuts| json!({
                    "first": cuts.first(),
                    "last": cuts.last(),
                })).collect::<Vec<_>>(),
            });
        }
        #[cfg(test)]
        if let Some(fields) = context.change.terminal_fields(expected) {
            event["terminal"] = fields;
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

pub(super) enum LocalChange {
    Admit { cut: Position },
    Begin,
    Close,
    Drain,
    Drop,
}

pub(super) fn observe_local(database: DatabaseId, slot: LocalId, change: LocalChange) {
    let label = match change {
        LocalChange::Admit { .. } => "reclamation_local_admit",
        LocalChange::Begin => "reclamation_io_begin",
        LocalChange::Close => "reclamation_local_close",
        LocalChange::Drain => "reclamation_io_drain",
        LocalChange::Drop => "reclamation_local_drop",
    };
    diagnostic_trace::record(label, || {
        let mut event = local_fields(database, slot.session(), slot.sequence());
        if let LocalChange::Admit { cut } = change {
            event["cut"] = json!(cut);
        }
        event
    });
}

fn local_fields(database: DatabaseId, session: DatabaseId, sequence: u64) -> Value {
    json!({
        "database": database_id(database),
        "session": database_id(session),
        "slot_sequence": sequence,
    })
}

pub(super) fn observe_grant(grant: &Grant, revision: u64) {
    diagnostic_trace::record(
        "reclamation_grant_readback",
        || json!({"database": database_id(grant.database()), "revision": revision, "grant": grant_identity(grant)}),
    );
}

pub(super) fn observe_delete(grant: &Grant, outcome: DeleteOutcome) {
    diagnostic_trace::record("reclamation_delete_confirmed", || {
        json!({
            "database": database_id(grant.database()),
            "grant": grant_identity(grant),
            "outcome": match outcome {
                DeleteOutcome::Deleted => "deleted",
                DeleteOutcome::Absent => "absent",
            },
        })
    });
}

fn database_id(id: DatabaseId) -> String {
    hex_bytes(&id.0)
}

fn grant_identity(grant: &Grant) -> Value {
    json!({
        "name": name(grant.name()),
        "digest": grant.digest().as_ref().map(|digest| hex_bytes(digest)),
    })
}

fn name(name: &Name) -> Value {
    match name {
        Name::Obj(ObjectName {
            database_id: producer,
            seq,
        }) => json!({"object": {"producer": database_id(*producer), "sequence": seq}}),
        Name::Key(KeyName { domain, generation }) => {
            json!({"key": {"domain": database_id(*domain), "generation": generation}})
        }
        Name::Version(Version(position)) => json!({"replica": position}),
        Name::Cut(Cut {
            database_id: database,
            through,
        }) => json!({"cut": {"database": database_id(*database), "through": through.0}}),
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
    fn ledger_trace_local_slots_bind_the_complete_database_and_session() {
        let database = DatabaseId([4; 32]);
        let mut first = [0; 32];
        first[31] = 3;
        let mut second = first;
        second[0] = 2;
        let capture = |session| local_fields(database, DatabaseId(session), u64::MAX);
        let first = capture(first);
        let second = capture(second);
        let database_hex = "04".repeat(32);
        assert_eq!(first["database"].as_str(), Some(database_hex.as_str()));
        assert_eq!(first["slot_sequence"], u64::MAX);
        assert_ne!(first["session"], second["session"]);
    }

    #[test]
    fn ledger_trace_records_session_coverage_and_the_compared_expiry_renewal() {
        let session = DatabaseId([5; 32]);
        let mut context = CasObservation {
            database: DatabaseId([4; 32]),
            epoch: Some(1),
            head: 13,
            change: CasChange::Session {
                session,
                transition: SessionTransition::Replace,
            },
            session: Some(SessionObservation {
                renewal_revision: Some(8),
                cuts: vec![Cuts::point(2), Cuts::suffix(9)],
            }),
            grants: Vec::new(),
        };
        let changed = cas_fields(Some(&context), 7, 8, &Ok(true));
        assert_eq!(changed["change"], "replace_session");
        assert_eq!(
            changed["session"],
            json!({
                "identity": "05".repeat(32),
                "renewal_revision": 8,
                "observed_renewal_revision": null,
                "cuts": [{"first": 2, "last": 2}, {"first": 9, "last": null}],
            })
        );

        context.change = CasChange::Session {
            session,
            transition: SessionTransition::Expire {
                observed_renewal_revision: 8,
            },
        };
        context.session = Some(SessionObservation {
            renewal_revision: None,
            cuts: Vec::new(),
        });
        let changed = cas_fields(Some(&context), 8, 9, &Ok(true));
        assert_eq!(changed["change"], "expire_session");
        assert_eq!(
            changed["session"],
            json!({
                "identity": "05".repeat(32),
                "renewal_revision": null,
                "observed_renewal_revision": 8,
                "cuts": [],
            })
        );
    }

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
                database: DatabaseId([4; 32]),
                epoch: Some(1),
                head: 12,
                change,
                session: None,
                grants: Vec::new(),
            };
            let event = cas_fields(Some(&context), 20, 21, &Ok(true));
            assert_eq!(event["change"], label);
            assert_eq!(event["trim"], expected);
        }
    }

    #[test]
    fn ledger_trace_terminal_arm_records_the_exact_replacement_and_acknowledgement() {
        let database = DatabaseId([4; 32]);
        let identity = TerminalReadback {
            database_id: database,
            final_database_position: 12,
            last_record_digest: [5; 32],
            terminal_digest: [6; 32],
        };
        for (acknowledged, expected, committed) in [(false, 19, true), (true, 20, false)] {
            let context = CasObservation {
                database,
                epoch: Some(1),
                head: 12,
                change: CasChange::TerminalArm {
                    terminal: identity,
                    attempt: 9,
                    deadline_micros: 123,
                    acknowledged,
                },
                session: None,
                grants: Vec::new(),
            };
            let event = cas_fields(Some(&context), expected, expected + 1, &Ok(committed));
            assert_eq!(event["expected_revision"], expected);
            assert_eq!(event["replacement_revision"], expected + 1);
            assert_eq!(event["change"], "erasure_disposal_arm");
            assert_eq!(
                event["outcome"],
                if committed { "committed" } else { "conflict" }
            );
            assert_eq!(
                event["terminal"],
                json!({
                    "database_id": "04".repeat(32),
                    "final_position": 12,
                    "last_record_digest": "05".repeat(32),
                    "terminal_digest": "06".repeat(32),
                    "attempt": 9,
                    "deadline_micros": 123,
                    "acknowledged": acknowledged,
                })
            );
        }
    }

    #[test]
    fn ledger_trace_disposal_binds_the_terminal_readback_and_arm_revision() {
        let database = DatabaseId([4; 32]);
        let context = CasObservation {
            database,
            epoch: Some(1),
            head: 12,
            change: CasChange::TerminalDisposal {
                marker: DisposalImage {
                    terminal: crate::erase::disposal::TerminalReadback {
                        database_id: database,
                        final_database_position: 12,
                        last_record_digest: [5; 32],
                        terminal_digest: [6; 32],
                    },
                    deadline: 120,
                },
                applied_at_micros: 123,
            },
            session: None,
            grants: Vec::new(),
        };
        let event = cas_fields(Some(&context), 20, 21, &Ok(true));
        assert_eq!(event["change"], "erasure_dispose");
        assert_eq!(
            event["terminal"],
            json!({
                "database_id": "04".repeat(32),
                "final_position": 12,
                "last_record_digest": "05".repeat(32),
                "terminal_digest": "06".repeat(32),
                "acknowledged_deadline_micros": 120,
                "applied_at_micros": 123,
                "arm_readback_revision": 20,
            })
        );
    }

    #[test]
    fn ledger_trace_distinguishes_confirmed_conflicted_and_uncertain_cas() {
        let context = CasObservation {
            database: DatabaseId([0xff; 32]),
            epoch: Some(u64::MAX),
            head: 12,
            change: "advance_head".into(),
            session: None,
            grants: Vec::new(),
        };
        let unknown = Err(rtdb_value::error::Anomaly::fault(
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

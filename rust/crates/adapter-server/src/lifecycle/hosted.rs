//! Translates hosted lifecycle requests and renders the cell's decisions.

use std::sync::Arc;

use bytes::Bytes;
use prost::Message;
use rtdb_cell::lifecycle_directory::{Caller, Cell, CellLifecycle, Db, LifecycleRefusal, Pool, ScopeRef, TerminalCause, TerminalCut, TerminalDecision, TerminalEvidence, TerminalSource, serve::{Birth, Command, CutRefusal, Order, Outcome, ParentCut, ReceiptFormat, Request as CellRequest, Scope, Served, ServingResult, SourceBinding}};
use rtdb_cell::seam::SourceDeclaration;
use rtdb_cell::wire::{ServingScope, SuspensionRefusal, TerminalAnswer};
use rtdb_native_api::admin::v1 as admin;
use rtdb_value::error::{Anomaly, Result};

use crate::protocol::proto::{self, Empty};
use crate::protocol::proto::refusal::{GoneCause, Reason, Redirect, Unsupported};
use crate::protocol::{Outcome as Reply, SuspensionRead, gone};
use super::{
    Done, Request, Verb, custody_seal, decode_reply, encode_reply, fork_evidence, hex, refusal,
    resumption_receipt, suspension_receipt, unavailable, unhex,
};
#[cfg(test)]
use super::{BoundLifecycle, placed_ref};
#[cfg(test)]
use rtdb_store::directory::registers::suspension::{Resume, Suspension};

pub(super) struct LifecycleApi {
    cell: Arc<CellLifecycle>,
}

impl LifecycleApi {
    pub(super) fn new(cell: Arc<CellLifecycle>) -> Arc<Self> { Arc::new(Self { cell }) }

    #[cfg(test)]
    fn for_test(
        registers: rtdb_cell::registers::Registers, cell: Cell, acts: Arc<dyn rtdb_cell::control::Acts>,
        options: rtdb_cell::lifecycle_directory::LifecycleOptions, clock: &'static dyn rtdb_budget::runtime::HostClock,
    ) -> Arc<Self> {
        Self::new(Arc::new(CellLifecycle::new(registers, cell, acts, options, clock)))
    }

    #[cfg(test)]
    fn bind(self: &Arc<Self>, principal: impl Into<String>) -> BoundLifecycle {
        self.bind_for(Caller::Control, principal)
    }

    #[cfg(test)]
    fn bind_for(self: &Arc<Self>, caller: Caller, principal: impl Into<String>) -> BoundLifecycle {
        BoundLifecycle::new(Arc::clone(self), caller, principal.into())
    }

    pub(super) async fn create_deployment(&self, caller: &Caller, request: &admin::CreateDeploymentRequest) -> Reply<Done> {
        let chosen = request.database_id.as_deref().map(chosen_id).transpose().map_err(|error| refusal(&error))?;
        let seed = Request::Create(proto::CreateRequest { name: request.deployment.clone(), ..Default::default() });
        let request = CellRequest {
            retry_key: &[], fingerprint: &seed.digest(),
            command: Command::Create {
                name: &request.deployment, birth: Ok(Birth::Deployment(chosen)), source: Ok(None), window_micros: None,
            },
        };
        self.exchange(caller, "", request, WireReplies::CreateDeployment).await
    }

    pub(super) async fn delete_deployment(&self, caller: &Caller, request: &admin::DeleteDeploymentRequest) -> Reply<Done> {
        let request = CellRequest {
            retry_key: &[], fingerprint: "",
            command: Command::DeleteDeployment { name: &request.deployment },
        };
        self.exchange(caller, "", request, WireReplies::DeleteDeployment).await
    }

    async fn exchange(&self, caller: &Caller, principal: &str, request: CellRequest<'_>, wire: WireReplies<'_>) -> Reply<Done> {
        match self.cell.serve(caller, principal, request, &wire).await {
            Ok(Served::Fresh(outcome)) => wire.render(&outcome).unwrap_or_else(|error| Err(refusal(&error))),
            Ok(Served::Recorded(outcome)) => unhex(&outcome).and_then(|bytes| decode_reply(wire.verb(), &bytes)).ok_or_else(unavailable)?,
            Err(reason) => Err(lifecycle_refusal(&reason)),
        }
    }
    pub(super) async fn dispatch(&self, caller: &Caller, principal: &str, request: Request) -> Reply<Done> {
        let call = CellRequest {
            retry_key: request.retry_key(), fingerprint: &request.digest(), command: command(&request),
        };
        self.exchange(caller, principal, call, WireReplies::Adapter(&request)).await
    }
}

fn command(request: &Request) -> Command<'_> {
    match request {
        Request::Create(request) => Command::Create {
            name: &request.name,
            birth: reserved_birth(request),
            source: request.source.as_ref().map(declaration).transpose(), window_micros: request.window_micros,
        },
        Request::Drop(request) => Command::Drop { scope: scope_ref(request.scope.as_ref()), caller_label: &request.caller_label },
        Request::Fork(request) => Command::Fork {
            child: chosen_id(&request.child_database_id),
            parent: database_id(request.parent_cut.as_ref().map_or(&[], |cut| cut.database_id.as_ref())),
            cut: fork_parent(request), filter: fork_filter(request), order: order(request.mode), feed_key: &request.feed_key,
        },
        Request::DiscardFork(request) => Command::DiscardFork {
            child: chosen_id(&request.child_database_id),
            parent: database_id(request.parent_cut.as_ref().map_or(&[], |cut| cut.database_id.as_ref())),
            cut: fork_parent(request), filter: fork_filter(request), feed_key: &request.feed_key,
        },
        Request::Attach(request) => Command::Attach {
            child: chosen_id(&request.child_database_id), name: &request.name, grants: &request.grants,
        },
        Request::Restore(request) => Command::Restore {
            scope: scope_ref(request.scope.as_ref()), cut: restore_target(request),
            keep_as: request.keep_undone.as_ref().map(|keep| keep.keep_as.as_str()),
            request_bytes: request.encode_to_vec(),
        },
        Request::BindSource(request) => Command::BindSource { db: database_id(&request.database_id), source: source_binding(request) },
        Request::UnbindSource(request) => Command::UnbindSource { db: database_id(&request.database_id) },
        Request::SealTerminal(request) => Command::SealTerminal {
            db: database_id(&request.database_id), decision: terminal_decision(request), order: order(request.mode),
        },
        Request::Suspend(request) => Command::Suspend { scope: scope_ref(request.scope.as_ref()) },
        Request::ReadSuspension(request) => Command::ReadSuspension { scope: scope_ref(request.scope.as_ref()) },
        Request::Resume(request) => Command::Resume { scope: scope_ref(request.scope.as_ref()), expected_head: resume_target(request) },
    }
}

fn reserved_birth(request: &proto::CreateRequest) -> Result<Birth<'_>> {
    let db = chosen_id(&request.database_id)?;
    let census = super::census_register(request.census_register.as_ref())?;
    Ok(Birth::Reserved { db, feed_key: &request.feed_key, grants: &request.grants, census })
}

fn order(mode: i32) -> ServingResult<Order> {
    match proto::LifecycleMode::try_from(mode) {
        Ok(proto::LifecycleMode::Order) => Ok(Order::Decide),
        Ok(proto::LifecycleMode::ReplayOnly) => Ok(Order::Replay),
        Err(_) => Err(LifecycleRefusal::Unsupported("mode")),
    }
}

fn fork_filter(request: &proto::ForkRequest) -> Result<Option<rtdb_history::lineage::ForkFilter>> {
    use rtdb_history::lineage::{ForkFilter, ForkKeyRange};
    if request.key_ranges.is_empty() {
        return Ok(None);
    }
    if request.key_ranges.len() > rtdb_cell::lifecycle::MAX_FORK_FILTER_RANGES {
        return Err(Anomaly::incorrect(
            "rtdb/fork-range",
            format!("A fork filter admits at most {} key ranges", rtdb_cell::lifecycle::MAX_FORK_FILTER_RANGES),
        ));
    }
    let ranges = request.key_ranges.iter().map(|range| ForkKeyRange {
        start: range.start.to_vec(),
        end: range.end.as_ref().map(|end| end.to_vec()),
    }).collect();
    let filter = ForkFilter::new(ranges)?;
    rtdb_cell::lifecycle::admit_fork_filter(&filter)?;
    Ok(Some(filter))
}

fn fork_parent(request: &proto::ForkRequest) -> Result<ParentCut> {
    let (parent, evidence) = fork_evidence(request.parent_cut.as_ref(), request.parent_seal.as_ref())?;
    Ok(ParentCut { cut: TerminalCut { position: parent.position, time_micros: parent.time_micros }, evidence })
}

fn restore_target(request: &proto::RestoreRequest) -> Result<TerminalCut> {
    let scope = request.scope.as_ref().ok_or_else(missing_scope)?;
    let to = request.to.as_ref().filter(|to| to.database_id == scope.database_id)
        .ok_or_else(|| Anomaly::incorrect("rtdb.multi/restore-cut", "Restore requires a cut of the scoped database"))?;
    Ok(TerminalCut { position: to.position, time_micros: to.time_micros })
}

fn resume_target(request: &proto::ResumeRequest) -> Result<TerminalCut> {
    let scope = request.scope.as_ref().ok_or_else(missing_scope)?;
    let expected = request.expected_head.as_ref().filter(|cut| cut.database_id == scope.database_id)
        .ok_or_else(|| Anomaly::incorrect("rtdb.multi/resume-head", "Resume requires the expected head of the scoped database"))?;
    Ok(TerminalCut { position: expected.position, time_micros: expected.time_micros })
}

fn source_binding(request: &proto::BindSourceRequest) -> Result<SourceBinding> {
    let spec = request.source.as_ref().ok_or_else(|| Anomaly::incorrect("rtdb.multi/source-spec", "A bind_source names its source"))?;
    Ok(SourceBinding { declaration: declaration(spec)?, cursor: request.cursor.as_ref().map(source_cursor).transpose()? })
}

enum WireReplies<'a> {
    Adapter(&'a Request),
    CreateDeployment,
    DeleteDeployment,
}

impl WireReplies<'_> {
    fn verb(&self) -> Verb {
        match self {
            Self::Adapter(request) => request.verb(),
            Self::CreateDeployment => Verb::Create,
            Self::DeleteDeployment => Verb::DeleteDeployment,
        }
    }

    fn render(&self, outcome: &Outcome) -> Result<Reply<Done>> {
        Ok(Ok(match outcome {
            Outcome::Created { scope, birth } => Done::Created(proto::Created {
                database_id: wire(scope.r#ref.database_id), scope: Some(scope_proto(scope)),
                birth: Some(crate::protocol::seal_evidence::birth_evidence(birth)?),
            }),
            Outcome::Dropped { db, record } => Done::Dropped(proto::Dropped {
                database_id: wire(*db), unreadable_by_micros: record.unreadable_by_micros,
                caller_label: Some(Bytes::copy_from_slice(&record.origin.caller_label)),
            }),
            Outcome::Forked { scope, birth } => {
                let Self::Adapter(Request::Fork(request)) = self else {
                    return Err(rtdb_log::seal_pack::malformed());
                };
                let birth = crate::protocol::seal_evidence::fork_birth(birth)?;
                Done::Forked(proto::Forked {
                    database_id: wire(scope.r#ref.database_id), at: request.parent_cut.clone(), sealed: request.parent_seal.clone(),
                    scope: Some(scope_proto(scope)), birth: Some(birth),
                })
            }
            Outcome::ForkDiscarded { child, cell, pool, feed_key, order, fence } => {
                use rtdb_store::directory::registers::named::{DiscardedBirth, ForkDiscardFence};
                use proto::{discarded_fork_head::Birth, fork_discarded::Fence};
                let fence = match fence {
                    ForkDiscardFence::Unborn(receipt) => Fence::RetiredUnborn(Bytes::copy_from_slice(receipt)),
                    ForkDiscardFence::Born { head_version, position, unreadable_by_micros, birth } => {
                        let birth = match birth {
                            DiscardedBirth::Sealed(bytes) => {
                                let birth = rtdb_log::sealed_frame::SealedBirth::decode(bytes)?;
                                Birth::Sealed(crate::protocol::seal_evidence::fork_birth(&birth)?)
                            }
                            DiscardedBirth::EndedBeforeSeal => Birth::EndedBeforeBirthSeal(Empty {}),
                        };
                        Fence::Ended(proto::DiscardedForkHead { head_version: *head_version, position: *position,
                            unreadable_by_micros: *unreadable_by_micros, birth: Some(birth) })
                    }
                };
                Done::ForkDiscarded(proto::ForkDiscarded { database_id: wire(*child), cell: cell.as_str().to_owned(),
                    pool: pool.as_str().to_owned(), feed_key: Bytes::copy_from_slice(feed_key),
                    reservation: Bytes::copy_from_slice(&order.reservation), decision: Bytes::copy_from_slice(&order.decision), fence: Some(fence) })
            }
            Outcome::Restored { db, kept, receipt } => {
                let (restored, cut_evidence, marker_evidence) = match &receipt.restored {
                    Some(cut) => (
                        Some(proto::ChangesRestored {
                            cap: Some(cut.mark.cap), at: Some(cut.mark.at), cap_time_micros: cut.mark.cap_time_micros,
                        }),
                        Some(proto::RestoreCutEvidence {
                            surviving_cut: Some(proto::Cut {
                                database_id: wire(*db), position: cut.mark.cap, time_micros: cut.mark.cap_time_micros,
                            }),
                            source_through: cut.source_through, source_root: Bytes::copy_from_slice(&cut.source_root),
                            proof: Some(restore_cut_proof(cut.mark.cap, cut.mark.cap_time_micros, &cut.proof)?),
                        }),
                        Some(proto::RestoreMarkerEvidence {
                            cut: Some(proto::Cut {
                                database_id: wire(*db), position: cut.mark.at, time_micros: cut.mark.cap_time_micros,
                            }),
                            exact: Some(restore_cut_anchor(&cut.marker)?),
                        }),
                    ),
                    None => (None, None, None),
                };
                Done::Restored(proto::RestoreDone {
                    restored, cut_evidence, marker_evidence, kept_database_id: kept.map(wire),
                    predecessor: Some(scope_proto(&receipt.predecessor)), successor: Some(scope_proto(&receipt.successor)),
                })
            }
            Outcome::SourceBound { db, bound_at } => Done::SourceBound(proto::SourceBound { database_id: wire(*db), bound_at: *bound_at }),
            Outcome::SourceUnbound { db } => Done::SourceUnbound(proto::SourceUnbound { database_id: wire(*db) }),
            Outcome::Terminal { db, answer } => return terminal_reply(*db, answer).map(|reply| reply.map(Done::TerminalSealed)),
            Outcome::Suspended { pool, cell, suspension } => {
                let receipt = suspension_receipt(suspension.into(), pool.as_str(), cell.as_str())?;
                match self.verb() {
                    Verb::ReadSuspension => Done::SuspensionRead(SuspensionRead::Suspended(receipt)),
                    _ => Done::Suspended(receipt),
                }
            }
            Outcome::Running(scope) => Done::SuspensionRead(SuspensionRead::Running(scope_proto(scope))),
            Outcome::Resumed { pool, cell, resume, successor_epoch } => {
                Done::Resumed(resumption_receipt(resume.into(), *successor_epoch, pool.as_str(), cell.as_str())?)
            }
        }))
    }
}

impl ReceiptFormat for WireReplies<'_> {
    fn encode(&self, outcome: &ServingResult<Outcome>) -> Result<String> {
        let reply = match outcome {
            Ok(outcome) => self.render(outcome)?,
            Err(reason) => Err(lifecycle_refusal(reason)),
        };
        Ok(hex(&encode_reply(self.verb(), &reply)))
    }

    fn admits_fork(&self, outcome: &str, child: Db) -> bool {
        let admitted = unhex(outcome).and_then(|bytes| decode_reply(Verb::Fork, &bytes));
        matches!(admitted, Some(Ok(Done::Forked(forked))) if forked.database_id.as_ref() == child.0.as_bytes())
    }
}

fn terminal_reply(db: Db, answer: &TerminalAnswer) -> Result<Reply<proto::TerminalSealed>> {
    let cut = |position, time_micros| proto::Cut { database_id: wire(db), position, time_micros };
    Ok(match answer {
        TerminalAnswer::Sealed { decision: sealed, evidence } => {
            use proto::terminal_sealed::Evidence;
            let final_cut = cut(sealed.expected.position, sealed.expected.time_micros);
            let cause = match &sealed.cause {
                TerminalCause::Successor(successor) => proto::terminal_sealed::Cause::SuccessorDatabaseId(wire(*successor)),
                TerminalCause::Split { children, source } => proto::terminal_sealed::Cause::Split(terminal_split(children, *source)),
            };
            let (evidence, writer_epoch, fenced_chain) = match evidence {
                Some(TerminalEvidence::Exact(sealed)) => (custody_seal(Some(sealed))?.map(Evidence::Exact), None, Bytes::new()),
                Some(TerminalEvidence::FenceBacked { writer_epoch, chain, parked }) => (
                    Some(Evidence::FenceBacked(crate::protocol::seal_evidence::fence_backed(parked.clone()))),
                    Some(*writer_epoch), Bytes::copy_from_slice(chain),
                ),
                None => (None, None, Bytes::new()),
            };
            Ok(proto::TerminalSealed {
                database_id: wire(db), cause: Some(cause), r#final: Some(final_cut),
                capture_digest: Bytes::copy_from_slice(&sealed.capture_digest), evidence, writer_epoch, fenced_chain,
                retain_for: Some(sealed.retain_for),
            })
        }
        TerminalAnswer::Terminal(stands) => {
            let TerminalCause::Successor(successor) = &stands.cause else { return Ok(Err(gone(GoneCause::Ended))); };
            let final_cut = cut(stands.expected.position, stands.expected.time_micros);
            Err(Reason::Terminal(proto::refusal::Terminal { successor_database_id: wire(*successor), r#final: Some(final_cut) }))
        }
        TerminalAnswer::HeadMoved { position, time_micros } => {
            Err(Reason::HeadMoved(proto::refusal::HeadMoved {
                head: Some(cut(*position, *time_micros)), head_version: 0, held: None,
            }))
        }
        TerminalAnswer::NotForkedAt { fork_cut } => Err(Reason::NotForkedAt(proto::refusal::NotForkedAt {
            fork_cut: fork_cut.map(|at| cut(at.position, at.time_micros)),
        })),
        TerminalAnswer::SplitChildRejected { child, cause } => {
            use proto::refusal::split_child_rejected::Cause;
            use rtdb_cell::wire::SplitChildRefusal;
            let cause = match cause {
                SplitChildRefusal::NotReserved => Cause::NotReserved,
                SplitChildRefusal::WrongCut => Cause::WrongCut,
                SplitChildRefusal::WrongFilter => Cause::WrongFilter,
            };
            Err(Reason::SplitChildRejected(proto::refusal::SplitChildRejected { child_database_id: wire(*child), cause: cause.into() }))
        }
        TerminalAnswer::Ended => Err(gone(GoneCause::Ended)),
        TerminalAnswer::Gone => Err(gone(GoneCause::Unspecified)),
        TerminalAnswer::NoDecision => Err(Reason::NoDecision(Empty {})),
    })
}

fn lifecycle_refusal(reason: &LifecycleRefusal) -> Reason {
    match reason {
        LifecycleRefusal::Gone(gone) => crate::heads::name_gone(gone.clone()),
        LifecycleRefusal::Forbidden => Reason::Forbidden(Empty {}),
        LifecycleRefusal::Unavailable => unavailable(),
        LifecycleRefusal::NoDecision => Reason::NoDecision(Empty {}),
        LifecycleRefusal::ForkNeverAdmitted => Reason::ForkNeverAdmitted(Empty {}),
        LifecycleRefusal::AttachSelected => Reason::ForkAttachSelected(Empty {}),
        LifecycleRefusal::DiscardSelected => Reason::ForkDiscardSelected(Empty {}),
        LifecycleRefusal::KeyConflict => Reason::KeyConflict(Empty {}),
        LifecycleRefusal::Redirect(member) => Reason::Redirect(Redirect {
            node: member.as_ref().map(|member| member.node.clone()),
            addr: member.as_ref().and_then(|member| member.addr.clone()),
        }),
        LifecycleRefusal::Unsupported(feature) => Reason::Unsupported(Unsupported { feature: (*feature).to_owned() }),
        LifecycleRefusal::Cut { db, cut, reason } => {
            let cut = Some(proto::Cut { database_id: wire(*db), position: cut.position, time_micros: cut.time_micros });
            match reason {
                CutRefusal::Retired => Reason::CutRetired(proto::refusal::CutRetired { cut }),
                CutRefusal::Unsealable => Reason::CutUnsealable(proto::refusal::CutUnsealable { cut }),
                CutRefusal::SealUnavailable => Reason::SealUnavailable(proto::refusal::SealUnavailable { cut }),
            }
        }
        LifecycleRefusal::Undone { db, mark } => {
            let database_id = wire(*db);
            let time_micros = (mark.cap > 0).then_some(mark.cap_time_micros).flatten();
            Reason::Undone(proto::refusal::Undone {
                restored_marker: Some(proto::Cut { database_id: database_id.clone(), position: mark.at, time_micros }),
                cap: Some(proto::Cut { database_id, position: mark.cap, time_micros }),
            })
        }
        LifecycleRefusal::Suspension { pool, cell, refusal } => suspension_refusal(refusal, pool, cell),
        LifecycleRefusal::Anomaly(error) => refusal(error),
    }
}

fn database_id(bytes: &[u8]) -> Result<Db> {
    uuid::Uuid::from_slice(bytes).map(Db).map_err(|_| Anomaly::incorrect("rtdb.multi/database-id", "A database id is 16 bytes"))
}

fn missing_scope() -> Anomaly {
    Anomaly::incorrect("rtdb.multi/serving-scope", "A scoped request names its database and writer epoch")
}

fn scope_ref(scope: Option<&proto::ScopeRef>) -> Scope {
    match scope {
        Some(scope) => Scope { database: database_id(&scope.database_id).map_err(|_| missing_scope()), writer_epoch: scope.writer_epoch },
        None => Scope { database: Err(missing_scope()), writer_epoch: 0 },
    }
}

fn terminal_split(children: &[(Db, [u8; 32])], source: Option<TerminalSource>) -> proto::TerminalSplit {
    proto::TerminalSplit {
        children: children.iter().map(|(db, digest)| proto::SplitChild {
            database_id: wire(*db), filter_digest: Bytes::copy_from_slice(digest),
        }).collect(),
        source: source.map(|source| proto::Cut {
            database_id: wire(source.database), position: source.cut.position, time_micros: source.cut.time_micros,
        }),
    }
}

fn terminal_decision(request: &proto::SealTerminalRequest) -> Result<TerminalDecision> {
    use proto::seal_terminal_request::Cause;
    let incorrect = |message: &str| Anomaly::incorrect("rtdb.multi/seal-terminal", message.to_owned());
    let expected = request.expected_head.as_ref().filter(|cut| cut.database_id == request.database_id)
        .ok_or_else(|| incorrect("A terminal seal names the expected head of the same database"))?;
    let capture_digest = <[u8; 32]>::try_from(request.capture_digest.as_ref()).map_err(|_| incorrect("A capture digest is 32 bytes"))?;
    let retain_for = request.retain_for.ok_or_else(|| incorrect("A terminal seal requires a retention duration in seconds"))?;
    let cause = match &request.cause {
        Some(Cause::SuccessorDatabaseId(successor)) => {
            let successor = chosen_id(successor)?;
            if wire(successor) == request.database_id { return Err(incorrect("A successor is a distinct database")); }
            TerminalCause::Successor(successor)
        }
        Some(Cause::Split(split)) => {
            let min_children = if split.source.is_some() { 1 } else { 2 };
            if expected.position == 0 || expected.time_micros.is_none()
                || !(min_children..=logkeeper_contract::MAX_SPLIT_SUCCESSORS).contains(&split.children.len())
            {
                return Err(incorrect("A split requires a positive timed cut and a bounded list of children"));
            }
            let source = if let Some(source) = &split.source {
                if source.position == 0 || source.time_micros.is_none() {
                    return Err(incorrect("A split source requires a positive timed cut"));
                }
                Some(TerminalSource {
                    database: chosen_id(&source.database_id)?,
                    cut: TerminalCut { position: source.position, time_micros: source.time_micros },
                })
            } else {
                None
            };
            let mut ids = std::collections::BTreeSet::new();
            let children = split.children.iter().map(|child| {
                let db = chosen_id(&child.database_id)?;
                if child.database_id == request.database_id || !ids.insert(db) {
                    return Err(incorrect("The split children must be distinct from the parent and from one another"));
                }
                let digest = child.filter_digest.as_ref().try_into()
                    .map_err(|_| incorrect("A split child requires a 32-byte filter digest"))?;
                Ok((db, digest))
            }).collect::<Result<Vec<_>>>()?;
            TerminalCause::Split { children, source }
        }
        None => return Err(incorrect("A terminal seal requires a cause")),
    };
    Ok(TerminalDecision { cause, expected: TerminalCut { position: expected.position, time_micros: expected.time_micros }, capture_digest, retain_for })
}

fn chosen_id(bytes: &[u8]) -> Result<Db> {
    uuid::Uuid::from_slice(bytes).ok().filter(|id| !id.is_nil()).map(Db)
        .ok_or_else(|| Anomaly::incorrect("rtdb.multi/database-id", "A deployment's database id is 16 nonzero bytes"))
}

fn wire(db: Db) -> Bytes { Bytes::copy_from_slice(db.0.as_bytes()) }

fn placed_scope(reference: ScopeRef, pool: &Pool, cell: &Cell) -> proto::ServingScope {
    proto::ServingScope::placed(
        proto::ScopeRef { database_id: wire(reference.database_id), writer_epoch: reference.writer_epoch },
        pool.as_str(), cell.as_str(),
    )
}

fn scope_proto(scope: &ServingScope) -> proto::ServingScope {
    placed_scope(scope.r#ref, &scope.pool, &scope.cell)
}

/// A `SourceSpec` as the writer folds it: the closed kind, secret-free settings, credential's
/// key-home name (never a secret), decode environment, mapper spec, and refusal policy.
fn declaration(spec: &proto::SourceSpec) -> Result<SourceDeclaration> {
    let kind = rtdb_source_state::SourceKindId::parse(&spec.kind)?;
    let credential = rtdb_source_state::CredentialRef::new(spec.credential.clone())?;
    let decode_env = if spec.decode_env.is_empty() {
        rtdb_source_state::DecodeEnvironment::default()
    } else {
        let env: rtdb_source_state::DecodeEnvironment = serde_json::from_slice(&spec.decode_env)
            .map_err(|error| Anomaly::incorrect("rtdb.multi/source-spec", format!("Invalid decode_env: {error}")))?;
        env.validate()?;
        env
    };
    let mapper = if spec.mapper.is_empty() {
        rtdb_source_state::MapperSpec::mirror(Vec::new())
    } else {
        serde_json::from_slice(&spec.mapper)
            .map_err(|error| Anomaly::incorrect("rtdb.multi/source-spec", format!("Invalid mapper: {error}")))?
    };
    let refusal_policy = match spec.refusal_policy.as_str() {
        "" | "halt" => rtdb_source_state::RefusalPolicy::Halt,
        "quarantine" => rtdb_source_state::RefusalPolicy::Quarantine,
        other => {
            return Err(Anomaly::incorrect(
                "rtdb.multi/source-spec",
                format!("Unknown refusal_policy '{other}' (expected 'halt' or 'quarantine')"),
            ));
        }
    };
    Ok(SourceDeclaration {
        kind,
        settings: spec.settings.to_vec(),
        credential,
        decode_env,
        mapper,
        refusal_policy,
    })
}

/// An explicit `SourceCursor` as the fold holds it.
fn source_cursor(cursor: &proto::SourceCursor) -> Result<rtdb_source_state::Cursor> {
    use proto::source_cursor::Upstream;
    use rtdb_source_state::{Cursor, Lane, LaneCursor, Mark, UpstreamId};
    let upstream = match cursor.upstream.as_ref().ok_or_else(|| {
        Anomaly::incorrect("rtdb.multi/source-cursor", "An explicit cursor names its upstream")
    })? {
        Upstream::Pg(pg) => UpstreamId::postgres(pg.system_id.clone(), pg.database.clone())?,
        Upstream::Kafka(kafka) => UpstreamId::kafka(kafka.cluster_id.clone(), kafka.topic.clone())?,
    };
    let mut lanes = std::collections::BTreeMap::new();
    for entry in &cursor.lanes {
        let lane = match entry.partition {
            Some(partition) => Lane::Partition(partition),
            None => Lane::Single,
        };
        let lane_cursor = match &entry.through {
            None => LaneCursor::Unread,
            Some(mark) => LaneCursor::Through(match mark.snapshot_batch_seq {
                Some(seq) => Mark::snapshot(mark.at, seq),
                None => Mark::stream(mark.at),
            }),
        };
        if lanes.insert(lane, lane_cursor).is_some() {
            return Err(Anomaly::incorrect(
                "rtdb.multi/source-cursor",
                format!("Duplicate lane {lane} in source cursor"),
            ));
        }
    }
    Ok(Cursor::new(upstream, lanes))
}

fn restore_cut_proof(position: u64, time_micros: Option<i64>, proof: &rtdb_format::log_record::restore::RestoreCutProof) -> Result<proto::restore_cut_evidence::Proof> {
    use {rtdb_format::log_record::restore::RestoreCutProof, rtdb_log::sealed_frame::SealedBirth};
    use proto::restore_cut_evidence::Proof;
    Ok(match proof {
        RestoreCutProof::Genesis => Proof::Exact(proto::ReadCutEvidence {
            anchor: Some(proto::read_cut_evidence::Anchor::Genesis(Empty {})), sealed: None,
        }),
        RestoreCutProof::Exact(exact) => Proof::Exact(restore_cut_anchor(exact)?),
        RestoreCutProof::ForkBirth(bytes) => Proof::ForkBirth(crate::protocol::seal_evidence::fork_birth(&SealedBirth::decode(bytes)?)?),
        RestoreCutProof::DeclaredLoss(loss) => Proof::DeclaredLoss(crate::heads::declared_loss_evidence(
            position, time_micros, &rtdb_log::scoped_head::DeclaredLossBasis { predecessor: loss.predecessor, basis: loss.basis.clone() },
        )),
    })
}

fn restore_cut_anchor(exact: &rtdb_format::log_record::restore::RestoredCutSeal) -> Result<proto::ReadCutEvidence> {
    use proto::read_cut_evidence::{Anchor, Record};
    Ok(proto::ReadCutEvidence {
        anchor: Some(Anchor::Record(Record { frame_digest: Bytes::copy_from_slice(&exact.frame_digest) })),
        sealed: custody_seal(Some(&exact.sealed))?,
    })
}

fn suspended_cut(db: Db, cut: &TerminalCut) -> proto::Cut {
    proto::Cut { database_id: wire(db), position: cut.position, time_micros: cut.time_micros }
}

fn suspension_refusal(refusal: &SuspensionRefusal, pool: &Pool, cell: &Cell) -> Reason {
    match refusal {
        SuspensionRefusal::Suspended { scope, fence } => Reason::Suspended(proto::refusal::Suspended {
            scope: Some(placed_scope(*scope, pool, cell)),
            fence_cut: fence.map(|fence| suspended_cut(scope.database_id, &fence)),
        }),
        SuspensionRefusal::Fenced { epoch } => Reason::Fenced(proto::refusal::Fenced { epoch: *epoch }),
        SuspensionRefusal::Retired => gone(GoneCause::Unspecified),
        SuspensionRefusal::Nothing => Reason::NoDecision(Empty {}),
        SuspensionRefusal::HeadMoved { db, cut, head_version, held } => Reason::HeadMoved(proto::refusal::HeadMoved {
            head: Some(suspended_cut(*db, cut)),
            head_version: *head_version,
            held: held.as_ref().map(|held| proto::SuspensionIdentity {
                retry_key: Bytes::copy_from_slice(&held.retry_key),
                scope: Some(placed_scope(held.scope, pool, cell)),
            }),
        }),
        SuspensionRefusal::KeyConflict => Reason::KeyConflict(Empty {}),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn suspension(fence: u64) -> Suspension {
        Suspension {
            scope: ScopeRef { database_id: Db(uuid::Uuid::from_u128(1)), writer_epoch: 4 },
            retry_key: vec![9; 16], fence: TerminalCut { position: fence, time_micros: (fence > 0).then_some(fence as i64) },
            fence_head_version: 6,
            frame_digest: (fence > 0).then_some([3; 32]), sealed: None,
        }
    }

    #[test]
    fn a_suspension_receipt_anchors_its_fence_and_round_trips_with_its_resumption() {
        let pool = Pool::new("p");
        let cell = Cell::new("c");
        let receipt = suspension_receipt((&suspension(0)).into(), pool.as_str(), cell.as_str()).unwrap();
        assert!(matches!(receipt.cut_evidence.as_ref().and_then(|evidence| evidence.anchor.as_ref()),
            Some(proto::read_cut_evidence::Anchor::Genesis(_))), "no frame holds position zero");
        let receipt = suspension_receipt((&suspension(7)).into(), pool.as_str(), cell.as_str()).unwrap();
        assert_eq!(receipt.fence_cut.as_ref().map(|cut| (cut.position, cut.time_micros)), Some((7, Some(7))));
        assert!(matches!(receipt.cut_evidence.as_ref().and_then(|evidence| evidence.anchor.as_ref()),
            Some(proto::read_cut_evidence::Anchor::Record(record)) if record.frame_digest.as_ref() == [3; 32]));
        let suspended: Reply<Done> = Ok(Done::Suspended(receipt.clone()));
        assert_eq!(decode_reply(Verb::Suspend, &encode_reply(Verb::Suspend, &suspended)), Some(suspended));
        let resume = Resume { suspension: suspension(7), retry_key: vec![8; 16], resumed: TerminalCut { position: 9, time_micros: Some(9) }, sealed: None };
        let resumed = resumption_receipt((&resume).into(), 11, pool.as_str(), cell.as_str()).unwrap();
        assert_eq!(placed_ref(resumed.successor.as_ref()).map(|scope| scope.writer_epoch), Some(11));
        assert_eq!(resumed.suspension, Some(receipt.clone()), "a resumption carries the suspension it cleared");
        let resumed: Reply<Done> = Ok(Done::Resumed(resumed));
        assert_eq!(decode_reply(Verb::Resume, &encode_reply(Verb::Resume, &resumed)), Some(resumed));
        let running = placed_scope(suspension(0).scope, &pool, &cell);
        for read in [
            Ok(Done::SuspensionRead(SuspensionRead::Running(running))),
            Ok(Done::SuspensionRead(SuspensionRead::Suspended(receipt))),
        ] {
            assert_eq!(decode_reply(Verb::ReadSuspension, &encode_reply(Verb::ReadSuspension, &read)), Some(read));
        }
    }

    #[test]
    fn logical_census_refuses_saved_suspension_replies_without_a_fence_version() {
        let mut receipt = suspension_receipt((&suspension(0)).into(), "p", "c").unwrap();
        receipt.fence_head_version = 0;
        for (verb, done) in [
            (Verb::Suspend, Done::Suspended(receipt.clone())),
            (Verb::ReadSuspension, Done::SuspensionRead(SuspensionRead::Suspended(receipt))),
        ] {
            assert!(decode_reply(verb, &encode_reply(verb, &Ok(done))).is_none());
        }
    }

    #[test]
    fn a_suspension_refusal_is_suspended_fenced_gone_or_no_decision() {
        let scope = ScopeRef { database_id: Db(uuid::Uuid::from_u128(1)), writer_epoch: 4 };
        let refusal = |reason| suspension_refusal(reason, &Pool::new("p"), &Cell::new("c"));
        let Reason::Suspended(standing) = refusal(&SuspensionRefusal::Suspended { scope, fence: Some(TerminalCut { position: 7, time_micros: None }) })
        else { panic!("Suspended") };
        assert_eq!(standing.fence_cut.map(|cut| cut.position), Some(7));
        assert_eq!(refusal(&SuspensionRefusal::Fenced { epoch: Some(5) }), Reason::Fenced(proto::refusal::Fenced { epoch: Some(5) }));
        assert!(matches!(refusal(&SuspensionRefusal::Retired), Reason::Gone(_)));
        assert_eq!(refusal(&SuspensionRefusal::Nothing), Reason::NoDecision(Empty {}));
        assert_eq!(refusal(&SuspensionRefusal::KeyConflict), Reason::KeyConflict(Empty {}));
        let moved = refusal(&SuspensionRefusal::HeadMoved {
            db: scope.database_id,
            cut: TerminalCut { position: 9, time_micros: Some(900) },
            head_version: 12,
            held: Some(rtdb_store::directory::registers::suspension::HeldSuspension { scope, retry_key: vec![3; 16] }),
        });
        assert_eq!(moved, Reason::HeadMoved(proto::refusal::HeadMoved {
            head: Some(suspended_cut(scope.database_id, &TerminalCut { position: 9, time_micros: Some(900) })),
            head_version: 12,
            held: Some(proto::SuspensionIdentity {
                retry_key: Bytes::from_static(&[3; 16]),
                scope: Some(placed_scope(scope, &Pool::new("p"), &Cell::new("c"))),
            }),
        }));
    }

    #[test]
    fn hosted_fork_filter_decode_rejects_more_than_max_ranges_before_construction() {
        let mut request = proto::ForkRequest::default();
        request.key_ranges = (0..=rtdb_cell::lifecycle::MAX_FORK_FILTER_RANGES)
            .map(|i| proto::ByteRange { start: vec![(i * 2) as u8].into(), end: Some(vec![(i * 2 + 1) as u8].into()) })
            .collect();
        assert_eq!(fork_filter(&request).unwrap_err().code, "rtdb/fork-range");
    }
}

#[cfg(test)]
mod cell_tests;

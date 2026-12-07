mod hosted;

use hosted::LifecycleApi;

use std::sync::Arc;

use bytes::Bytes;
use prost::Message;
use rtdb_cell::control::RETRY_KEY_REUSED;
use rtdb_cell::decide::CLAIMED_ID_TAKEN;
use rtdb_native_api::admin::v1 as admin;
use rtdb_auth::SessionIdentity;
use rtdb_value::error::{Anomaly, AnomalyCategory, Result};
use rtdb_cell::lifecycle_directory::{Caller, CellLifecycle, Pool, serve::request_fingerprint};

use crate::protocol::{LifecycleBackend, Outcome as Reply, SuspensionRead, anomaly_refusal};
use crate::protocol::proto::{self, Empty};
use crate::protocol::proto::refusal::{NameTaken, Reason};

pub(crate) fn census_register(declaration: Option<&proto::CensusRegister>) -> Result<rtdb_format::census::CensusRegister> {
    use rtdb_format::census::{CensusCounter, CensusGroup, CensusRegister};
    use rtdb_value::id::TableRef;

    match declaration {
        Some(declaration) => {
            let groups = declaration.groups.iter().map(|group| CensusGroup {
                name: group.name.clone(), prefix: group.prefix.to_vec(),
            }).collect();
            let counters = declaration.counters.iter().map(|counter| {
                let table = counter.table.as_ref().ok_or_else(|| {
                    Anomaly::incorrect("rtdb.census/register", "A census counter must name a table")
                })?;
                Ok(CensusCounter {
                    name: counter.name.clone(), table: TableRef::new(&table.schema, &table.name),
                    key: counter.key.to_vec(), field: counter.field.clone(),
                })
            }).collect::<Result<_>>()?;
            CensusRegister::with_counters(declaration.version, groups, counters)
        }
        None => Ok(CensusRegister::ungrouped()),
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Verb { Create, Drop, Fork, DiscardFork, Attach, Restore, BindSource, UnbindSource, SealTerminal, Suspend, ReadSuspension, Resume, DeleteDeployment, EditDeadline }

/// One lifecycle request, as the retry record identifies it.
#[derive(Clone, Debug, PartialEq)]
enum Request {
    Create(proto::CreateRequest),
    Drop(proto::DropRequest),
    Fork(proto::ForkRequest),
    DiscardFork(proto::ForkRequest),
    Attach(proto::AttachRequest),
    Restore(proto::RestoreRequest),
    BindSource(proto::BindSourceRequest),
    UnbindSource(proto::UnbindSourceRequest),
    EditDeadline(proto::EditDeadlineRequest),
    SealTerminal(proto::SealTerminalRequest),
    Suspend(proto::SuspendRequest),
    ReadSuspension(proto::ReadSuspensionRequest),
    Resume(proto::ResumeRequest),
}

/// What a lifecycle request did.
#[derive(Clone, Debug, PartialEq)]
enum Done {
    Created(proto::Created),
    Dropped(proto::Dropped),
    Forked(proto::Forked),
    ForkDiscarded(proto::ForkDiscarded),
    Restored(proto::RestoreDone),
    SourceBound(proto::SourceBound),
    SourceUnbound(proto::SourceUnbound),
    DeadlineEdited(proto::DeadlineEdited),
    TerminalSealed(proto::TerminalSealed),
    Suspended(proto::SuspensionReceipt),
    /// A suspension read: the receipt or the placed scope as asked.
    SuspensionRead(SuspensionRead),
    Resumed(proto::ResumptionReceipt),
}

impl Request {
    fn verb(&self) -> Verb {
        match self {
            Self::Create(_) => Verb::Create,
            Self::Drop(_) => Verb::Drop,
            Self::Fork(_) => Verb::Fork,
            Self::DiscardFork(_) => Verb::DiscardFork,
            Self::Attach(_) => Verb::Attach,
            Self::Restore(_) => Verb::Restore,
            Self::BindSource(_) => Verb::BindSource,
            Self::UnbindSource(_) => Verb::UnbindSource,
            Self::EditDeadline(_) => Verb::EditDeadline,
            Self::SealTerminal(_) => Verb::SealTerminal,
            Self::Suspend(_) => Verb::Suspend,
            Self::ReadSuspension(_) => Verb::ReadSuspension,
            Self::Resume(_) => Verb::Resume,
        }
    }

    fn retry_key(&self) -> &[u8] {
        match self {
            Self::Create(request) => &request.retry_key,
            Self::Drop(request) => &request.retry_key,
            Self::Fork(request) | Self::DiscardFork(request) => &request.retry_key,
            Self::Attach(request) => &request.fork_retry_key,
            Self::Restore(request) => &request.retry_key,
            Self::BindSource(request) => &request.retry_key,
            Self::UnbindSource(request) => &request.retry_key,
            Self::EditDeadline(request) => &request.retry_key,
            Self::SealTerminal(request) => &request.retry_key,
            Self::Suspend(request) => &request.retry_key,
            Self::ReadSuspension(_) => &[],
            Self::Resume(request) => &request.retry_key,
        }
    }

    fn encode(&self) -> Vec<u8> {
        match self {
            Self::Create(request) => request.encode_to_vec(),
            Self::Drop(request) => request.encode_to_vec(),
            Self::Fork(request) | Self::DiscardFork(request) => request.encode_to_vec(),
            Self::Attach(request) => request.encode_to_vec(),
            Self::Restore(request) => request.encode_to_vec(),
            Self::BindSource(request) => request.encode_to_vec(),
            Self::UnbindSource(request) => request.encode_to_vec(),
            Self::EditDeadline(request) => request.encode_to_vec(),
            Self::SealTerminal(request) => request.encode_to_vec(),
            Self::Suspend(request) => request.encode_to_vec(),
            Self::ReadSuspension(request) => request.encode_to_vec(),
            Self::Resume(request) => request.encode_to_vec(),
        }
    }

    fn digest(&self) -> String {
        if let Self::DiscardFork(fork) = self { return Self::Fork(fork.clone()).digest(); }
        let mut keyless = self.clone();
        match &mut keyless {
            Self::Create(request) => request.retry_key = Bytes::new(),
            Self::Drop(request) => request.retry_key = Bytes::new(),
            Self::Fork(request) | Self::DiscardFork(request) => {
                request.retry_key = Bytes::new();
                request.mode = proto::LifecycleMode::Order.into();
            }
            Self::Attach(request) => request.fork_retry_key = Bytes::new(),
            Self::Restore(request) => request.retry_key = Bytes::new(),
            Self::BindSource(request) => request.retry_key = Bytes::new(),
            Self::UnbindSource(request) => request.retry_key = Bytes::new(),
            Self::EditDeadline(request) => request.retry_key = Bytes::new(),
            Self::SealTerminal(request) => {
                request.retry_key = Bytes::new();
                request.mode = proto::LifecycleMode::Order.into();
            }
            Self::Suspend(request) => request.retry_key = Bytes::new(),
            Self::ReadSuspension(_) => {}
            Self::Resume(request) => request.retry_key = Bytes::new(),
        }
        request_fingerprint(&format!("{:?}", self.verb()), &keyless.encode())
    }
}

fn protocol_verb(verb: Verb) -> crate::protocol::Verb {
    match verb {
        Verb::Create => crate::protocol::Verb::Create,
        Verb::Drop | Verb::DeleteDeployment => crate::protocol::Verb::Drop,
        Verb::Fork => crate::protocol::Verb::Fork,
        Verb::DiscardFork => crate::protocol::Verb::DiscardFork,
        Verb::Attach => crate::protocol::Verb::Attach,
        Verb::Restore => crate::protocol::Verb::Restore,
        Verb::BindSource => crate::protocol::Verb::BindSource,
        Verb::UnbindSource => crate::protocol::Verb::UnbindSource,
        Verb::SealTerminal => crate::protocol::Verb::SealTerminal,
        Verb::Suspend => crate::protocol::Verb::Suspend,
        Verb::ReadSuspension => crate::protocol::Verb::ReadSuspension,
        Verb::Resume => crate::protocol::Verb::Resume,
        Verb::EditDeadline => crate::protocol::Verb::EditDeadline,
    }
}

/// The verb's reply message for `reply`, encoded: what the retry record keeps and the peer protocol carries.
fn encode_reply(verb: Verb, reply: &Reply<Done>) -> Vec<u8> {
    let refusal = |reason: &Reason| proto::Refusal::for_verb(protocol_verb(verb), reason.clone(), true);
    match verb {
        Verb::Create => proto::CreateReply {
            database_id: Bytes::new(),
            outcome: Some(match reply {
                Ok(Done::Created(created)) => proto::create_reply::Outcome::Created(created.clone()),
                Ok(_) => proto::create_reply::Outcome::Refusal(refusal(&unavailable())),
                Err(reason) => proto::create_reply::Outcome::Refusal(refusal(reason)),
            }),
        }.encode_to_vec(),
        Verb::Drop | Verb::DeleteDeployment => proto::DropReply {
            database_id: Bytes::new(),
            outcome: Some(match reply {
                Ok(Done::Dropped(dropped)) => proto::drop_reply::Outcome::Dropped(dropped.clone()),
                Ok(_) => proto::drop_reply::Outcome::Refusal(refusal(&unavailable())),
                Err(reason) => proto::drop_reply::Outcome::Refusal(refusal(reason)),
            }),
        }.encode_to_vec(),
        Verb::Fork => proto::ForkReply {
            database_id: Bytes::new(),
            outcome: Some(match reply {
                Ok(Done::Forked(forked)) => proto::fork_reply::Outcome::Forked(forked.clone()),
                Ok(_) => proto::fork_reply::Outcome::Refusal(refusal(&unavailable())),
                Err(reason) => proto::fork_reply::Outcome::Refusal(refusal(reason)),
            }),
        }.encode_to_vec(),
        Verb::DiscardFork => proto::ForkDiscardReply {
            database_id: Bytes::new(),
            outcome: Some(match reply {
                Ok(Done::ForkDiscarded(discarded)) => proto::fork_discard_reply::Outcome::Discarded(discarded.clone()),
                Ok(_) => proto::fork_discard_reply::Outcome::Refusal(refusal(&unavailable())),
                Err(reason) => proto::fork_discard_reply::Outcome::Refusal(refusal(reason)),
            }),
        }.encode_to_vec(),
        Verb::Attach => proto::AttachReply {
            database_id: Bytes::new(),
            outcome: Some(match reply {
                Ok(Done::Created(created)) => proto::attach_reply::Outcome::Attached(created.clone()),
                Ok(_) => proto::attach_reply::Outcome::Refusal(refusal(&unavailable())),
                Err(reason) => proto::attach_reply::Outcome::Refusal(refusal(reason)),
            }),
        }.encode_to_vec(),
        Verb::Restore => proto::RestoreReply {
            database_id: Bytes::new(),
            outcome: Some(match reply {
                Ok(Done::Restored(done)) => proto::restore_reply::Outcome::Restored(done.clone()),
                Ok(_) => proto::restore_reply::Outcome::Refusal(refusal(&unavailable())),
                Err(reason) => proto::restore_reply::Outcome::Refusal(refusal(reason)),
            }),
        }.encode_to_vec(),
        Verb::EditDeadline => proto::EditDeadlineReply {
            database_id: Bytes::new(),
            outcome: Some(match reply {
                Ok(Done::DeadlineEdited(edited)) => proto::edit_deadline_reply::Outcome::Edited(edited.clone()),
                Ok(_) => proto::edit_deadline_reply::Outcome::Refusal(refusal(&unavailable())),
                Err(reason) => proto::edit_deadline_reply::Outcome::Refusal(refusal(reason)),
            }),
        }.encode_to_vec(),
        Verb::BindSource => proto::BindSourceReply {
            database_id: Bytes::new(),
            outcome: Some(match reply {
                Ok(Done::SourceBound(bound)) => proto::bind_source_reply::Outcome::Bound(bound.clone()),
                Ok(_) => proto::bind_source_reply::Outcome::Refusal(refusal(&unavailable())),
                Err(reason) => proto::bind_source_reply::Outcome::Refusal(refusal(reason)),
            }),
        }.encode_to_vec(),
        Verb::UnbindSource => proto::UnbindSourceReply {
            database_id: Bytes::new(),
            outcome: Some(match reply {
                Ok(Done::SourceUnbound(unbound)) => proto::unbind_source_reply::Outcome::Unbound(unbound.clone()),
                Ok(_) => proto::unbind_source_reply::Outcome::Refusal(refusal(&unavailable())),
                Err(reason) => proto::unbind_source_reply::Outcome::Refusal(refusal(reason)),
            }),
        }.encode_to_vec(),
        Verb::SealTerminal => proto::SealTerminalReply {
            database_id: Bytes::new(),
            outcome: Some(match reply {
                Ok(Done::TerminalSealed(sealed)) => proto::seal_terminal_reply::Outcome::Sealed(sealed.clone()),
                Ok(_) => proto::seal_terminal_reply::Outcome::Refusal(refusal(&unavailable())),
                Err(reason) => proto::seal_terminal_reply::Outcome::Refusal(refusal(reason)),
            }),
        }.encode_to_vec(),
        Verb::Suspend => proto::SuspendReply {
            database_id: Bytes::new(),
            result: Some(match reply {
                Ok(Done::Suspended(receipt)) => proto::suspend_reply::Result::Suspended(receipt.clone()),
                Ok(_) => proto::suspend_reply::Result::Refusal(refusal(&unavailable())),
                Err(reason) => proto::suspend_reply::Result::Refusal(refusal(reason)),
            }),
        }.encode_to_vec(),
        // The adapter answers `running` with the scope its request asked.
        Verb::ReadSuspension => proto::ReadSuspensionReply {
            database_id: Bytes::new(),
            state: Some(match reply {
                Ok(Done::SuspensionRead(SuspensionRead::Suspended(receipt))) => proto::read_suspension_reply::State::Suspended(receipt.clone()),
                Ok(Done::SuspensionRead(SuspensionRead::Running(scope))) => proto::read_suspension_reply::State::Running(scope.clone()),
                Ok(_) => proto::read_suspension_reply::State::Refusal(refusal(&unavailable())),
                Err(reason) => proto::read_suspension_reply::State::Refusal(refusal(reason)),
            }),
        }.encode_to_vec(),
        Verb::Resume => proto::ResumeReply {
            database_id: Bytes::new(),
            result: Some(match reply {
                Ok(Done::Resumed(receipt)) => proto::resume_reply::Result::Resumed(receipt.clone()),
                Ok(_) => proto::resume_reply::Result::Refusal(refusal(&unavailable())),
                Err(reason) => proto::resume_reply::Result::Refusal(refusal(reason)),
            }),
        }.encode_to_vec(),
    }
}

/// [`encode_reply`] read back; `None` for bytes that are not the verb's reply.
fn decode_reply(verb: Verb, bytes: &[u8]) -> Option<Reply<Done>> {
    let reason = |refusal: proto::Refusal| Err(refusal.reason.unwrap_or_else(unavailable));
    let check_suspension = |receipt: &proto::SuspensionReceipt| {
        let scope = placed_ref(receipt.scope.as_ref())?;
        let cut = receipt.fence_cut.as_ref()?;
        (receipt.fence_head_version != 0 && receipt.fence_head_version >= scope.writer_epoch
            && cut.database_id == scope.database_id).then_some(())
    };
    Some(match verb {
        Verb::Create => match proto::CreateReply::decode(bytes).ok()?.outcome? {
            proto::create_reply::Outcome::Created(created) => {
                require_wire_scope(created.scope.as_ref(), &created.database_id)?;
                require_history(&created.history_id)?;
                let Some(proto::BirthEvidence { birth: Some(proto::birth_evidence::Birth::Created(birth)) }) = &created.birth else {
                    return None;
                };
                let (verified, _) = crate::protocol::seal_evidence::verify_created_birth(birth).ok()?;
                if verified.database.as_bytes() != created.database_id.as_ref()
                    || verified.history.as_bytes() != created.history_id.as_ref()
                {
                    return None;
                }
                Ok(Done::Created(created))
            }
            proto::create_reply::Outcome::Refusal(refusal) => reason(refusal),
        },
        Verb::Drop | Verb::DeleteDeployment => match proto::DropReply::decode(bytes).ok()?.outcome? {
            proto::drop_reply::Outcome::Dropped(dropped) => {
                dropped.caller_label.as_ref().filter(|label| label.len() <= rtdb_store::directory::registers::dropped::MAX_DROP_CALLER_LABEL_BYTES)?;
                Ok(Done::Dropped(dropped))
            }
            proto::drop_reply::Outcome::Refusal(refusal) => reason(refusal),
        },
        Verb::Fork => match proto::ForkReply::decode(bytes).ok()?.outcome? {
            proto::fork_reply::Outcome::Forked(forked) => {
                require_wire_scope(forked.scope.as_ref(), &forked.database_id)?;
                fork_evidence(forked.at.as_ref(), forked.sealed.as_ref()).ok()?;
                crate::protocol::seal_evidence::verify_fork_birth(forked.birth.as_ref()?).ok()?;
                Ok(Done::Forked(forked))
            }
            proto::fork_reply::Outcome::Refusal(refusal) => reason(refusal),
        },
        Verb::DiscardFork => match proto::ForkDiscardReply::decode(bytes).ok()?.outcome? {
            proto::fork_discard_reply::Outcome::Discarded(discarded) => Ok(Done::ForkDiscarded(discarded)),
            proto::fork_discard_reply::Outcome::Refusal(refusal) => reason(refusal),
        },
        Verb::Attach => match proto::AttachReply::decode(bytes).ok()?.outcome? {
            proto::attach_reply::Outcome::Attached(created) => {
                require_wire_scope(created.scope.as_ref(), &created.database_id)?;
                require_history(&created.history_id)?;
                let Some(proto::BirthEvidence { birth: Some(proto::birth_evidence::Birth::Forked(birth)) }) = &created.birth else {
                    return None;
                };
                let verified = crate::protocol::seal_evidence::verify_fork_birth(birth).ok()?;
                if verified.cut.child.as_bytes() != created.database_id.as_ref() {
                    return None;
                }
                Ok(Done::Created(created))
            }
            proto::attach_reply::Outcome::Refusal(refusal) => reason(refusal),
        },
        Verb::Restore => match proto::RestoreReply::decode(bytes).ok()?.outcome? {
            proto::restore_reply::Outcome::Restored(done) => {
                let successor = placed_ref(done.successor.as_ref())?;
                require_wire_scope(done.predecessor.as_ref(), &successor.database_id)?;
                if done.restored.is_some() != done.cut_evidence.is_some()
                    || done.restored.is_some() != done.marker_evidence.is_some()
                { return None; }
                Ok(Done::Restored(done))
            }
            proto::restore_reply::Outcome::Refusal(refusal) => reason(refusal),
        },
        Verb::BindSource => match proto::BindSourceReply::decode(bytes).ok()?.outcome? {
            proto::bind_source_reply::Outcome::Bound(bound) => Ok(Done::SourceBound(bound)),
            proto::bind_source_reply::Outcome::Refusal(refusal) => reason(refusal),
        },
        Verb::EditDeadline => match proto::EditDeadlineReply::decode(bytes).ok()?.outcome? {
            proto::edit_deadline_reply::Outcome::Edited(edited) => Ok(Done::DeadlineEdited(edited)),
            proto::edit_deadline_reply::Outcome::Refusal(refusal) => reason(refusal),
        },
        Verb::UnbindSource => match proto::UnbindSourceReply::decode(bytes).ok()?.outcome? {
            proto::unbind_source_reply::Outcome::Unbound(unbound) => Ok(Done::SourceUnbound(unbound)),
            proto::unbind_source_reply::Outcome::Refusal(refusal) => reason(refusal),
        },
        Verb::SealTerminal => match proto::SealTerminalReply::decode(bytes).ok()?.outcome? {
            proto::seal_terminal_reply::Outcome::Sealed(sealed) => Ok(Done::TerminalSealed(sealed)),
            proto::seal_terminal_reply::Outcome::Refusal(refusal) => reason(refusal),
        },
        Verb::Suspend => match proto::SuspendReply::decode(bytes).ok()?.result? {
            proto::suspend_reply::Result::Suspended(receipt) => {
                check_suspension(&receipt)?;
                Ok(Done::Suspended(receipt))
            }
            proto::suspend_reply::Result::Refusal(refusal) => reason(refusal),
        },
        Verb::ReadSuspension => match proto::ReadSuspensionReply::decode(bytes).ok()?.state? {
            proto::read_suspension_reply::State::Suspended(receipt) => {
                check_suspension(&receipt)?;
                Ok(Done::SuspensionRead(SuspensionRead::Suspended(receipt)))
            }
            proto::read_suspension_reply::State::Running(scope) => {
                placed_ref(Some(&scope))?;
                Ok(Done::SuspensionRead(SuspensionRead::Running(scope)))
            }
            proto::read_suspension_reply::State::Refusal(refusal) => reason(refusal),
        },
        Verb::Resume => match proto::ResumeReply::decode(bytes).ok()?.result? {
            proto::resume_reply::Result::Resumed(receipt) => {
                let successor = placed_ref(receipt.successor.as_ref())?;
                let suspension = receipt.suspension.as_ref()?;
                check_suspension(suspension)?;
                require_wire_scope(suspension.scope.as_ref(), &successor.database_id)?;
                Ok(Done::Resumed(receipt))
            }
            proto::resume_reply::Result::Refusal(refusal) => reason(refusal),
        },
    })
}

fn require_history(history: &[u8]) -> Option<()> {
    let history = <[u8; 16]>::try_from(history).ok()?;
    (history != [0; 16]).then_some(())
}

struct BoundLifecycle {
    api: Arc<LifecycleApi>,
    caller: Caller,
    principal: String,
}

impl BoundLifecycle {
    fn new(api: Arc<LifecycleApi>, caller: Caller, principal: String) -> Self {
        Self { api, caller, principal }
    }
}

#[async_trait::async_trait]
impl LifecycleBackend for BoundLifecycle {
    async fn create(&self, request: proto::CreateRequest) -> Reply<proto::Created> {
        match self.api.dispatch(&self.caller, &self.principal, Request::Create(request)).await? {
            Done::Created(created) => Ok(created),
            _ => Err(unavailable()),
        }
    }

    async fn drop_database(&self, request: proto::DropRequest) -> Reply<proto::Dropped> {
        match self.api.dispatch(&self.caller, &self.principal, Request::Drop(request)).await? {
            Done::Dropped(dropped) => Ok(dropped),
            _ => Err(unavailable()),
        }
    }

    async fn fork(&self, request: proto::ForkRequest) -> Reply<proto::Forked> {
        match self.api.dispatch(&self.caller, &self.principal, Request::Fork(request)).await? {
            Done::Forked(forked) => Ok(forked),
            _ => Err(unavailable()),
        }
    }

    async fn discard_fork(&self, request: proto::ForkRequest) -> Reply<proto::ForkDiscarded> {
        match self.api.dispatch(&self.caller, &self.principal, Request::DiscardFork(request)).await? {
            Done::ForkDiscarded(discarded) => Ok(discarded),
            _ => Err(unavailable()),
        }
    }

    async fn attach(&self, request: proto::AttachRequest) -> Reply<proto::Created> {
        match self.api.dispatch(&self.caller, &self.principal, Request::Attach(request)).await? {
            Done::Created(created) => Ok(created),
            _ => Err(unavailable()),
        }
    }

    async fn restore(&self, request: proto::RestoreRequest) -> Reply<proto::RestoreDone> {
        match self.api.dispatch(&self.caller, &self.principal, Request::Restore(request)).await? {
            Done::Restored(done) => Ok(done),
            _ => Err(unavailable()),
        }
    }

    async fn bind_source(&self, request: proto::BindSourceRequest) -> Reply<proto::SourceBound> {
        match self.api.dispatch(&self.caller, &self.principal, Request::BindSource(request)).await? {
            Done::SourceBound(bound) => Ok(bound),
            _ => Err(unavailable()),
        }
    }

    async fn edit_deadline(&self, request: proto::EditDeadlineRequest) -> Reply<proto::DeadlineEdited> {
        match self.api.dispatch(&self.caller, &self.principal, Request::EditDeadline(request)).await? {
            Done::DeadlineEdited(edited) => Ok(edited),
            _ => Err(unavailable()),
        }
    }

    async fn unbind_source(&self, request: proto::UnbindSourceRequest) -> Reply<proto::SourceUnbound> {
        match self.api.dispatch(&self.caller, &self.principal, Request::UnbindSource(request)).await? {
            Done::SourceUnbound(unbound) => Ok(unbound),
            _ => Err(unavailable()),
        }
    }

    async fn seal_terminal(&self, request: proto::SealTerminalRequest) -> Reply<proto::TerminalSealed> {
        match self.api.dispatch(&self.caller, &self.principal, Request::SealTerminal(request)).await? {
            Done::TerminalSealed(sealed) => Ok(sealed),
            _ => Err(unavailable()),
        }
    }

    async fn suspend(&self, request: proto::SuspendRequest) -> Reply<proto::SuspensionReceipt> {
        match self.api.dispatch(&self.caller, &self.principal, Request::Suspend(request)).await? {
            Done::Suspended(receipt) => Ok(receipt),
            _ => Err(unavailable()),
        }
    }

    async fn read_suspension(&self, request: proto::ReadSuspensionRequest) -> Reply<SuspensionRead> {
        match self.api.dispatch(&self.caller, &self.principal, Request::ReadSuspension(request)).await? {
            Done::SuspensionRead(read) => Ok(read),
            _ => Err(unavailable()),
        }
    }

    async fn resume(&self, request: proto::ResumeRequest) -> Reply<proto::ResumptionReceipt> {
        match self.api.dispatch(&self.caller, &self.principal, Request::Resume(request)).await? {
            Done::Resumed(receipt) => Ok(receipt),
            _ => Err(unavailable()),
        }
    }
}

/// Binds authenticated Flight callers to the lifecycle API of this node's pool.
pub struct PoolLifecycle {
    api: Arc<LifecycleApi>,
    pool: Pool,
}

impl PoolLifecycle {
    pub fn new(cell: Arc<CellLifecycle>, pool: Pool) -> Self {
        Self { api: LifecycleApi::new(cell), pool }
    }
}

impl std::fmt::Debug for PoolLifecycle {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter.debug_struct("PoolLifecycle").field("pool", &self.pool).finish_non_exhaustive()
    }
}

impl crate::AdapterLifecycleRoute for PoolLifecycle {
    fn bind(&self, principal: &rtdb_auth::Principal) -> Option<Box<dyn LifecycleBackend>> {
        let user = principal.user_id().filter(|user| !user.is_empty())?;
        let caller = Caller::Pool(self.pool.clone());
        Some(Box::new(BoundLifecycle::new(Arc::clone(&self.api), caller, user.to_owned())))
    }
}

#[async_trait::async_trait]
impl rtdb_native_api::deployment::DeploymentLifecycle for PoolLifecycle {
    async fn create_deployment(&self, request: admin::CreateDeploymentRequest) -> Result<admin::Deployment> {
        match self.api.create_deployment(&Caller::Pool(self.pool.clone()), &request).await {
            Ok(Done::Created(created)) => deployment(request, created),
            Ok(_) => Err(admin_refusal(&unavailable())),
            Err(reason) => Err(admin_refusal(&reason)),
        }
    }

    async fn delete_deployment(&self, request: admin::DeleteDeploymentRequest) -> Result<admin::ErasureProof> {
        match self.api.delete_deployment(&Caller::Pool(self.pool.clone()), &request).await {
            Ok(Done::Dropped(dropped)) => Ok(erasure_proof(request.deployment, &dropped)),
            Ok(_) => Err(admin_refusal(&unavailable())),
            Err(reason) => Err(admin_refusal(&reason)),
        }
    }
}

/// The `Deployment` a create answers: the database it created, which is the request's id when it named one.
fn deployment(request: admin::CreateDeploymentRequest, created: proto::Created) -> Result<admin::Deployment> {
    if request.database_id.as_deref().is_some_and(|id| id != created.database_id.as_ref()) {
        return Err(Anomaly::fault("rtdb.multi/database-id", "The pool created another database than the id asked"));
    }
    let scope = created.scope.ok_or_else(|| Anomaly::fault("rtdb.multi/create-scope", "The created deployment has no serving scope"))?;
    let reference = scope.r#ref.ok_or_else(|| Anomaly::fault("rtdb.multi/create-scope", "The created deployment has no scope reference"))?;
    Ok(admin::Deployment {
        deployment: request.deployment, basis: None, database_id: created.database_id.to_vec(),
        scope: Some(admin::ServingScope {
            r#ref: Some(admin::ScopeRef { database_id: reference.database_id.to_vec(), writer_epoch: reference.writer_epoch }),
            pool: scope.pool, cell: scope.cell,
        }),
    })
}

/// The `ErasureProof` a delete answers: the recorded `Dropped`, encoded, and its deadline.
fn erasure_proof(deployment: String, dropped: &proto::Dropped) -> admin::ErasureProof {
    admin::ErasureProof { deployment, proof: dropped.encode_to_vec(), unreadable_by_micros: dropped.unreadable_by_micros }
}

/// The anomaly an admin call answers for the control process's refusal.
fn admin_refusal(reason: &Reason) -> Anomaly {
    match reason {
        Reason::NameTaken(taken) => Anomaly::new(AnomalyCategory::Conflict, "rtdb/name-taken", format!("{} binds another database", taken.name))
            .with_context("name", taken.name.clone().into()),
        Reason::KeyConflict(_) => Anomaly::new(AnomalyCategory::Conflict, RETRY_KEY_REUSED, "The database id was asked for another deployment"),
        Reason::Gone(_) => Anomaly::new(AnomalyCategory::NotFound, "rtdb.multi/deployment-gone", "The deployment, or the database its id names, no longer exists"),
        Reason::Forbidden(_) => Anomaly::new(AnomalyCategory::Forbidden, "rtdb.multi/deployment-forbidden", "The database id is another deployment's, or the deployment is in a pool this node may not administer"),
        Reason::Unsupported(unsupported) => Anomaly::incorrect(unsupported.feature.clone(), format!("The pool refused {}", unsupported.feature)),
        Reason::LimitExceeded(limit) => Anomaly::incorrect("rtdb.multi/limit-exceeded", format!("The pool refused limit {:?}", limit.kind())),
        Reason::InvalidRequest(_) => Anomaly::incorrect("rtdb.multi/invalid-request", "The pool refused an invalid request"),
        _ => Anomaly::new(AnomalyCategory::Unavailable, "rtdb.multi/admin-unavailable", "The pool did not decide the request; retry"),
    }
}

/// The adapter refusal for an anomaly a lifecycle request raised.
pub fn refusal(error: &Anomaly) -> Reason {
    if error.code == RETRY_KEY_REUSED { return Reason::KeyConflict(Empty {}); }
    // A node's refusal reaches the control process by its code alone.
    if error.code == "rtdb.multi/fork-evidence" {
        return Reason::InvalidRequest(Empty {});
    }
    if error.code == CLAIMED_ID_TAKEN { return Reason::Forbidden(Empty {}); }
    if let Some(reason) = anomaly_refusal(error) { return reason; }
    if error.code == "rtdb/name-taken" {
        let name = error.context.get("name").and_then(|name| name.as_str()).unwrap_or_default().to_owned();
        return Reason::NameTaken(NameTaken { name });
    }
    match error.category {
        AnomalyCategory::Forbidden => Reason::Forbidden(Empty {}),
        AnomalyCategory::Incorrect => Reason::InvalidRequest(Empty {}),
        _ => unavailable(),
    }
}

fn fork_evidence<'a>(cut: Option<&'a proto::Cut>, evidence: Option<&proto::SealEvidence>) -> Result<(&'a proto::Cut, Vec<u8>)> {
    use crate::protocol::seal_evidence;
    let invalid = || Anomaly::incorrect("rtdb.multi/fork-evidence", "A fork requires an exact parent cut and an Exact seal with inline genesis");
    let cut = cut.filter(|cut| cut.position > 0 && cut.time_micros.is_some()).ok_or_else(invalid)?;
    let evidence = evidence.filter(|evidence| evidence.kind == proto::SealKind::Exact as i32).ok_or_else(invalid)?;
    let (genesis, seal) = seal_evidence::decode(evidence, None).map_err(|_| invalid())?;
    let seal = seal.ok_or_else(invalid)?;
    let verified = rtdb_log::writer_seal::VerifiedSeal::verify(&genesis, &seal).map_err(|_| invalid())?;
    if !verified.holds(logkeeper_contract::Lsn(cut.position)) { return Err(invalid()); }
    let bytes = rtdb_log::writer_seal::WriterSeal { genesis, seal: Some(seal) }.bytes().ok_or_else(invalid)?;
    Ok((cut, bytes))
}

pub fn unavailable() -> Reason { Reason::Unavailable(Empty {}) }

pub fn placed_ref(scope: Option<&proto::ServingScope>) -> Option<&proto::ScopeRef> {
    scope.filter(|scope| !scope.pool.is_empty() && !scope.cell.is_empty())
        .and_then(|scope| scope.r#ref.as_ref())
        .filter(|reference| reference.database_id.len() == 16)
}

pub fn require_wire_scope(scope: Option<&proto::ServingScope>, database: &[u8]) -> Option<()> {
    placed_ref(scope).filter(|reference| reference.database_id.as_ref() == database).map(|_| ())
}

fn hex(bytes: &[u8]) -> String { bytes.iter().map(|byte| format!("{byte:02x}")).collect() }

/// An act's exact seal as a custody reply carries it, its genesis inlined so that it verifies alone.
fn unhex(text: &str) -> Option<Vec<u8>> {
    if !text.len().is_multiple_of(2) { return None; }
    (0..text.len()).step_by(2).map(|at| u8::from_str_radix(text.get(at..at + 2)?, 16).ok()).collect()
}


#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_retry_receipt_with_the_previous_flat_scope_is_refused() {
        #[derive(Message)]
        struct FlatScope {
            #[prost(bytes, tag = "1")]
            database_id: Vec<u8>,
            #[prost(uint64, tag = "2")]
            writer_epoch: u64,
            #[prost(string, tag = "3")]
            pool: String,
            #[prost(string, tag = "4")]
            cell: String,
        }

        #[derive(Message)]
        struct OldCreated {
            #[prost(bytes, tag = "1")]
            database_id: Vec<u8>,
            #[prost(message, optional, tag = "2")]
            scope: Option<FlatScope>,
        }

        #[derive(Message)]
        struct OldReply {
            #[prost(message, optional, tag = "1")]
            created: Option<OldCreated>,
        }

        let database_id = vec![1; 16];
        let scope = FlatScope { database_id: database_id.clone(), writer_epoch: 1, pool: "p".into(), cell: "c".into() };
        let reply = OldReply { created: Some(OldCreated { database_id, scope: Some(scope) }) };
        assert!(decode_reply(Verb::Create, &reply.encode_to_vec()).is_none());
    }

    #[test]
    fn a_restore_retry_receipt_without_a_scope_transition_is_refused() {
        let legacy = Ok(Done::Restored(proto::RestoreDone {
            restored: Some(proto::ChangesRestored { cap: Some(3), at: Some(9), cap_time_micros: None }),
            ..Default::default()
        }));
        assert!(decode_reply(Verb::Restore, &encode_reply(Verb::Restore, &legacy)).is_none());
    }

    #[test]
    fn a_restore_retry_receipt_without_the_marker_evidence_is_refused() {
        let database_id = Bytes::from_static(&[1; 16]);
        let placed = |writer_epoch| proto::ServingScope::placed(
            proto::ScopeRef { database_id: database_id.clone(), writer_epoch }, "p", "c",
        );
        let legacy = Ok(Done::Restored(proto::RestoreDone {
            predecessor: Some(placed(1)),
            successor: Some(placed(2)),
            restored: Some(proto::ChangesRestored { cap: Some(0), at: Some(9), cap_time_micros: None }),
            cut_evidence: Some(proto::RestoreCutEvidence {
                surviving_cut: Some(proto::Cut { database_id: database_id.clone(), position: 0, time_micros: None }),
                source_through: 8, source_root: Bytes::from_static(&[2; 32]),
                proof: Some(proto::restore_cut_evidence::Proof::Exact(proto::ReadCutEvidence {
                    anchor: Some(proto::read_cut_evidence::Anchor::Genesis(Empty {})), sealed: None,
                })),
            }),
            ..Default::default()
        }));
        assert!(decode_reply(Verb::Restore, &encode_reply(Verb::Restore, &legacy)).is_none());
    }

    #[test]
    fn a_create_or_fork_retry_receipt_without_a_serving_scope_is_refused() {
        let database_id = Bytes::from_static(&[1; 16]);
        let created = Ok(Done::Created(proto::Created { database_id: database_id.clone(), history_id: database_id.clone(), scope: None, birth: None }));
        let forked = Ok(Done::Forked(proto::Forked { database_id, ..Default::default() }));
        assert!(decode_reply(Verb::Create, &encode_reply(Verb::Create, &created)).is_none());
        assert!(decode_reply(Verb::Fork, &encode_reply(Verb::Fork, &forked)).is_none());
    }

    #[test]
    fn pre_provisioning_receipts_without_history_or_exact_fork_evidence_are_refused() {
        let database_id = Bytes::from_static(&[1; 16]);
        let scope = Some(proto::ServingScope::placed(
            proto::ScopeRef { database_id: database_id.clone(), writer_epoch: 0 }, "p", "c",
        ));
        let created = Ok(Done::Created(proto::Created { database_id: database_id.clone(), scope: scope.clone(), ..Default::default() }));
        let forked = Ok(Done::Forked(proto::Forked { database_id, scope, ..Default::default() }));
        assert!(decode_reply(Verb::Create, &encode_reply(Verb::Create, &created)).is_none());
        assert!(decode_reply(Verb::Fork, &encode_reply(Verb::Fork, &forked)).is_none());
    }

    #[test]
    fn create_and_attach_receipts_without_signed_birth_evidence_are_refused() {
        let database_id = Bytes::from_static(&[1; 16]);
        let history_id = Bytes::from_static(&[2; 16]);
        let scope = Some(proto::ServingScope::placed(
            proto::ScopeRef { database_id: database_id.clone(), writer_epoch: 2 }, "p", "c",
        ));
        let created = Ok(Done::Created(proto::Created { database_id, history_id, scope, birth: None }));
        assert!(decode_reply(Verb::Create, &encode_reply(Verb::Create, &created)).is_none());
        assert!(decode_reply(Verb::Attach, &encode_reply(Verb::Attach, &created)).is_none());
    }

    #[test]
    fn replies_round_trip_through_their_encoding() {
        let birth = proto::BirthEvidence {
            birth: Some(proto::birth_evidence::Birth::Created(
                crate::protocol::seal_evidence::tests::created_birth_evidence([1; 16], [2; 16], 2, "p", "c"),
            )),
        };
        let created: Reply<Done> = Ok(Done::Created(proto::Created {
            database_id: Bytes::from_static(&[1; 16]),
            history_id: Bytes::from_static(&[2; 16]),
            scope: Some(proto::ServingScope::placed(
                proto::ScopeRef { database_id: Bytes::from_static(&[1; 16]), writer_epoch: 2 }, "p", "c",
            )),
            birth: Some(birth),
        }));
        assert_eq!(decode_reply(Verb::Create, &encode_reply(Verb::Create, &created)), Some(created));
        let refused: Reply<Done> = Err(Reason::KeyConflict(Empty {}));
        assert_eq!(decode_reply(Verb::Drop, &encode_reply(Verb::Drop, &refused)), Some(refused));
        assert_eq!(unhex(&hex(&[0, 255, 16])), Some(vec![0, 255, 16]));
        assert_eq!(unhex("0"), None);
    }

    #[test]
    fn a_request_digest_ignores_the_retry_key_and_sees_every_field() {
        let request = |key: u8, name: &str| Request::Create(proto::CreateRequest {
            name: name.into(), retry_key: Bytes::from(vec![key; 16]), ..Default::default()
        });
        assert_eq!(request(1, "a").digest(), request(2, "a").digest());
        assert_ne!(request(1, "a").digest(), request(1, "b").digest());
    }

}

pub fn custody_seal(sealed: Option<&[u8]>) -> Result<Option<proto::SealEvidence>> {
    let Some(sealed) = sealed else { return Ok(None) };
    let seal = rtdb_log::writer_seal::WriterSeal::decode(sealed)
        .ok_or_else(|| Anomaly::fault("rtdb.multi/custody-seal", "A node's exact seal does not decode"))?;
    Ok(Some(crate::protocol::seal_evidence::seal_evidence(&seal.genesis, seal.seal.as_ref(), proto::SealKind::Exact)))
}


pub fn suspension_receipt(
    suspension: rtdb_cell::head_access::SuspensionEvidence<'_>, pool: &str, cell: &str,
) -> Result<proto::SuspensionReceipt> {
    use proto::read_cut_evidence::{Anchor, Record};
    let sealed = custody_seal(suspension.sealed)?;
    let anchor = match (suspension.position, suspension.frame_digest) {
        (0, _) => Some(Anchor::Genesis(Empty {})),
        (_, Some(digest)) => Some(Anchor::Record(Record { frame_digest: Bytes::copy_from_slice(&digest) })),
        (_, None) => None,
    };
    let database_id = Bytes::copy_from_slice(&suspension.database);
    Ok(proto::SuspensionReceipt {
        scope: Some(proto::ServingScope::placed(
            proto::ScopeRef { database_id: database_id.clone(), writer_epoch: suspension.writer_epoch }, pool, cell,
        )),
        retry_key: Bytes::copy_from_slice(suspension.retry_key),
        fence_cut: Some(proto::Cut { database_id, position: suspension.position, time_micros: suspension.time_micros }),
        fence_head_version: suspension.fence_head_version,
        cut_evidence: anchor.map(|anchor| proto::ReadCutEvidence { anchor: Some(anchor), sealed: sealed.clone() }),
        sealed,
    })
}

pub fn resumption_receipt(
    resume: rtdb_cell::head_access::ResumptionEvidence<'_>, successor_epoch: u64, pool: &str, cell: &str,
) -> Result<proto::ResumptionReceipt> {
    let database_id = Bytes::copy_from_slice(&resume.suspension.database);
    Ok(proto::ResumptionReceipt {
        suspension: Some(suspension_receipt(resume.suspension, pool, cell)?),
        successor: Some(proto::ServingScope::placed(
            proto::ScopeRef { database_id: database_id.clone(), writer_epoch: successor_epoch }, pool, cell,
        )),
        retry_key: Bytes::copy_from_slice(resume.retry_key),
        resumed_cut: Some(proto::Cut { database_id, position: resume.position, time_micros: resume.time_micros }),
        sealed: custody_seal(resume.sealed)?,
    })
}

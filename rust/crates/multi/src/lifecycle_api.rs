//! The adapter's lifecycle actions (`rtdb.adapter.v1.create`, `drop`, `fork`, `attach`, `restore`, `seal_terminal`, `bind_source`,
//! `unbind_source`, `suspend`, `read_suspension`, `resume`) on
//! the control process, as `rtdb_adapter_server::protocol::LifecycleBackend`.
//!
//! **Where it runs.** The control process ([`LifecycleApi`], answering `peer::Request::Lifecycle`). It alone may write
//! `route/`, `named/` and `retry/` (IAM), and it already routes every lifecycle act to a ranked node of the database's
//! pool and follows `Redirect` to the writer. Clients never dial it: the node whose Flight server authenticated the
//! client serves the exchange with `rtdb_adapter_server::protocol::lifecycle_exchange` over a [`LifecycleRelay`] bound to that
//! principal, which forwards each decoded request here under the node's certificate. The node vouches for the
//! principal, and acts only for its own pool ([`Caller`]): a create from it places the database in that pool, and a
//! drop, fork or restore of another pool's database is refused `Forbidden`. The cell's control pool acts for every
//! pool.
//!
//! | Action | Before the act | Act | Answer |
//! | --- | --- | --- | --- |
//! | create | reserve the database and install grants | `CreateReserved` | `Created`, after publishing the route |
//! | drop | resolve the id | `Drop` | `Dropped` |
//! | fork | resolve the parent and reserve the hidden child | `PrepareFork` | `Forked` with the parent cut and Exact evidence |
//! | attach | check the fork decision and install grants | `AttachFork` | `Created`, after publishing the route |
//! | restore | resolve the id; with `keep_undone`, route it | `Restore{keep_as, kept}` | `RestoreDone{marker?, kept}`, after `named/<kept>` |
//! | bind_source | resolve the id | `BindSource{retry_key, source, cursor?}` on the writer | `SourceBound{bound_at}` |
//! | unbind_source | resolve the id | `UnbindSource{retry_key}` on the writer | `SourceUnbound` |
//! | seal_terminal | resolve the id; the decision from the request | `SealTerminal{decision, replay}` on a node of the pool | `TerminalSealed`, or `HeadMoved`, `NotForkedAt`, `Terminal`, `NoDecision` |
//! | suspend | resolve the scope's id | `Suspend{writer_epoch, retry_key}` on a node of the pool | `SuspensionReceipt`, or `Suspended`, `Fenced`, `Gone` |
//! | read_suspension | resolve the scope's id | none: the suspension register, read here | the receipt, the scope as asked when nothing suspends it, or `Suspended`, `Gone` |
//! | resume | resolve the scope's id | `Resume{writer_epoch, retry_key}` on a node of the pool | `ResumptionReceipt`, or `Suspended`, `NoDecision`, `Gone` |
//! | `rtdb.admin.v1` CreateDeployment | refuse an id another name binds | as create, born under the request's id | `Created{db}` |
//! | `rtdb.admin.v1` DeleteDeployment | resolve the name, bound or dropped | as drop | `Dropped{db, unreadable_by}` |
//!
//! A suspend and a resume are keyed by the client's retry key twice over: their retry record here, and the suspension
//! register, which answers a retry under the same key and scope with the decision it holds (`CellLifecycle::suspend`).
//! A refusal `Suspended` leaves the key holding no decision, since the suspension it names may be resumed.
//!
//! A create's `SourceSpec` rides its `Create` act: the new database's writer binds it before the name binds, so the
//! create exists bound or not at all ([`CellLifecycle::create_as`](rtdb_cell::lifecycle::CellLifecycle::create_as)).
//! A source command reaches the writer as an act, as a history-window change does, waking a parked database; the
//! writer appends its own `BindSource` or `UnbindSource` under a key derived from the request's retry record, so a
//! retried request answers from the writer's receipt as well as from its own record. A `SourceSpec` names its
//! credential in the key home and carries no secret.
//!
//! `named/<cell>/<db>` carries a birth name and, for reserved databases, its tenant access.
//! Readers confirm the current binding in `name/<pool>/<name>`.
//! A restore that undoes nothing (at or past the head's time) succeeds with no marker.
//!
//! **The admin verbs.** `rtdb.admin.v1` names a deployment, not a database id, and its caller keeps no retry key, so the
//! control process keeps the retry record under [`ADMIN_PRINCIPAL`], keyed by the database id the request names (the
//! name, for a create that names none). A deployment's id is so claimed for one name across every administrator: a
//! create of another name under it is refused, and a retry answers the first call's decision. A delete's record is
//! keyed by the database it drops, so a retry answers the same `Dropped`, deadline included.
//!
//! Tier and window are fixed at birth, as the admin API fixes them: a create takes [`LifecycleOptions::tier`] and the
//! request's window (else the tier's default); a fork and a kept fork take the parent's tier and window.
//!
//! **Retry keys, per principal.** A node's principal is its pool's: the same principal sent from two pools keeps two
//! records. Before it acts, a request stores the create-only register
//! `retry/<cell>/<hh>/<principal digest>/<key>`, after its expiry timer `due/<cell>/retry/...` (timer before decision).
//! Its value is the request's digest, the database the request planned (a create's, a fork's, a restore's kept fork),
//! and, once known, the outcome. The same key and request answers the recorded outcome, or re-drives an unfinished
//! request with the same planned database, so it finishes its own attempt rather than make another. The same key with
//! another request is refused [`RETRY_KEY_REUSED`] (`KeyConflict` on the wire). The timer expires the key after
//! [`RETRY_FOR`]. Outcomes that leave the request undecided (`Unavailable`, `Overloaded`, `Redirect`, `NotWriter`) are
//! not recorded, so a retry drives the request again.
//!
//! A fork's receipt is replayable until its retry record expires by compare-and-set.
//! Attach installs access and publishes the name for a child admitted under the same principal's retry key.
//!
//! **Outcomes.** `Created` is `Created`; `Redirect{writer}` is `Redirect` to the writer's member; `Elsewhere{pool}` is
//! `Gone{MOVED, rescope.pool}`; `Gone` is `Gone{DROPPED}`, or `Gone{LOST, rescope.database_id = successor}` when the
//! name binds the successor `named/<db>` records for a declared loss (another database bound to the name is
//! `Gone{REBOUND}`). An unknown id is `Gone` with no cause. Anomalies map through `rtdb_adapter_server::protocol::anomaly_refusal`,
//! then: `rtdb/name-taken` is `NameTaken{name}`, never `Forbidden`, and forbidden requests are `Forbidden`; incorrect ones (a window past the tier's cap)
//! are `Unsupported{feature: <code>}`; the rest `Unavailable`.

use std::sync::Arc;
use std::time::Duration;

use bytes::Bytes;
use prost::Message;
use rtdb_adapter_server::protocol::proto::{self, Empty};
use rtdb_adapter_server::protocol::proto::refusal::{Gone, GoneCause, NameTaken, Reason, Redirect, Rescope, Unsupported};
use rtdb_adapter_server::protocol::{LifecycleBackend, Outcome as Reply, SuspensionRead, anomaly_refusal, gone};
use rtdb_store::directory::{Cell, Db, Millis, Pool, Put, Registers, Tagged};
use rtdb_identity::Clock as _;
use rtdb_store::directory::registers::retry::{ForkRetry, RetryId, RetryRecord, RetryTimer};
use rtdb_store::directory::registers::named::{LossRecord, LossStage, NamedRecord, Provisioned};
use rtdb_types::tenant_access::TenantAccess;
use rtdb_store::directory::registers::name::NameRecord;
use rtdb_store::directory::registers::route::Tier;
use logkeeper_contract::KeyDigest;
use rtdb_native_api::admin::v1 as admin;
use rtdb_types::{Anomaly, AnomalyCategory, Result};
use sha2::{Digest, Sha256};
use tokio_util::sync::CancellationToken;

use rtdb_cell::edge::Control;
use rtdb_cell::decide::{CLAIMED_ID_TAKEN, LOSS_SUCCESSOR_ENDED, NOT_LOST, Outcome, PLANNED_ENDED, check_window};
use rtdb_cell::lifecycle::{Planned, millis};
use rtdb_cell::seam::Fut;
use rtdb_cell::seam::SourceDeclaration;
use rtdb_cell::wire::{Act, Acted, LossStep, ServingScope, SuspensionAnswer, SuspensionRefusal, TerminalAnswer};
use rtdb_store::directory::registers::suspension::{Resume, ScopeRef, Suspension, SuspensionRecord};
use rtdb_store::directory::registers::terminal::{TerminalCause, TerminalCut, TerminalDecision, TerminalEvidence};
use rtdb_cell::peer::{self, Answer, Dialer, LifecycleCall, NodeRef, Verb};

/// A retry key reused for another request by the same principal. `KeyConflict` on the wire.
pub const RETRY_KEY_REUSED: &str = "rtdb.multi/retry-key-reused";

/// How long a retry record answers its key.
pub const RETRY_FOR: Duration = Duration::from_secs(24 * 3600);

/// How often the control process fires due retry timers.
pub const EXPIRE_EVERY: Duration = Duration::from_secs(300);

/// The principal every `rtdb.admin.v1` create and delete keeps its retry record under, whoever sent it. No
/// authenticated principal's id holds a NUL.
pub const ADMIN_PRINCIPAL: &str = "\0rtdb.admin.v1";

/// What the lifecycle API needs from the control process: one act sent to a node of a pool (following redirects, as
/// `ControlPlane` does), and the member a writer key names.
pub trait Acts: Send + Sync {
    fn act<'a>(&'a self, pool: &'a Pool, db: Option<Db>, act: &'a Act) -> Fut<'a, Acted>;
    fn writer<'a>(&'a self, pool: &'a Pool, writer: KeyDigest) -> Fut<'a, Option<NodeRef>>;
}

#[derive(Clone, Debug)]
pub struct LifecycleOptions {
    /// The pool a create places its database in. Without one, a create is refused `Unsupported{create.pool}`.
    pub pool: Option<Pool>,
    /// The tier a create is born at.
    pub tier: Tier,
    /// How long a retry record answers its key.
    pub retry_for: Duration,
    /// Who arms the retry timers: the control process's node id.
    pub armed_by: String,
}

impl Default for LifecycleOptions {
    fn default() -> Self { Self { pool: None, tier: Tier::default(), retry_for: RETRY_FOR, armed_by: "control".into() } }
}

/// Whom a lifecycle request acts for, from its sender's certificate: the cell's control pool acts for every pool, a
/// node only for its own.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum Caller {
    Control,
    Pool(Pool),
}

impl Caller {
    pub fn of(scope: &rtdb_identity::Scope) -> Self {
        if scope.is_control() { Caller::Control } else { Caller::Pool(Pool::new(scope.pool())) }
    }

    fn admits(&self, pool: &Pool) -> bool {
        match self {
            Caller::Control => true,
            Caller::Pool(own) => own == pool,
        }
    }

    /// The pool a create places its database in.
    fn create_pool(&self, options: &LifecycleOptions) -> Option<Pool> {
        match self {
            Caller::Control => options.pool.clone(),
            Caller::Pool(own) => Some(own.clone()),
        }
    }

    /// The principal a retry record is kept under.
    fn principal(&self, principal: &str) -> String {
        match self {
            Caller::Control => principal.to_owned(),
            Caller::Pool(pool) => format!("{pool}/{principal}"),
        }
    }
}

/// The control process's lifecycle API.
pub struct LifecycleApi {
    clock: &'static dyn rtdb_types::HostClock,
    control: Control,
    acts: Arc<dyn Acts>,
    options: LifecycleOptions,
}

/// The lifecycle API bound to one authenticated principal: the `LifecycleBackend` an exchange is served with.
pub struct ControlLifecycle {
    api: Arc<LifecycleApi>,
    caller: Caller,
    principal: String,
}

/// One lifecycle request, as the retry record and the peer protocol carry it.
#[derive(Clone, Debug, PartialEq)]
pub enum Request {
    Create(proto::CreateRequest),
    Drop(proto::DropRequest),
    Delete { db: Db, retry_key: Bytes },
    Fork(proto::ForkRequest),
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
pub enum Done {
    Created(proto::Created),
    Dropped(proto::Dropped),
    Forked(proto::Forked),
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
    fn recorded_reply(&self, encoded: &str) -> Reply<Done> {
        let reply = unhex(encoded).and_then(|bytes| decode_reply(self.verb(), &bytes)).ok_or_else(unavailable)?;
        if let (Self::Fork(request), Ok(Done::Forked(forked))) = (self, &reply)
            && forked.filter != request.filter.as_ref().map(proto::forked::Filter::from)
        {
            return Err(unavailable());
        }
        reply
    }

    fn verb(&self) -> Verb {
        match self {
            Self::Create(_) => Verb::Create,
            Self::Drop(_) => Verb::Drop,
            Self::Delete { .. } => Verb::DeleteDeployment,
            Self::Fork(_) => Verb::Fork,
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

    /// Whether the request only replays its key's decision; refuses `Unsupported{mode}` for a mode it does not know.
    fn replays(&self) -> std::result::Result<bool, Reason> {
        match self {
            Self::Fork(request) => match proto::LifecycleMode::try_from(request.mode) {
                Ok(mode) => Ok(mode == proto::LifecycleMode::ReplayOnly),
                Err(_) => Err(Reason::Unsupported(Unsupported { feature: "mode".into() })),
            },
            // A seal_terminal's mode is the terminal register's to answer ([`LifecycleApi::seal_terminal`]).
            Self::Create(_) | Self::Drop(_) | Self::Delete { .. } | Self::Attach(_) | Self::Restore(_) | Self::BindSource(_) | Self::UnbindSource(_) | Self::EditDeadline(_) | Self::SealTerminal(_)
            | Self::Suspend(_) | Self::ReadSuspension(_) | Self::Resume(_) => Ok(false),
        }
    }

    fn retry_key(&self) -> &[u8] {
        match self {
            Self::Create(request) => &request.retry_key,
            Self::Drop(request) => &request.retry_key,
            Self::Delete { retry_key, .. } => retry_key,
            Self::Fork(request) => &request.retry_key,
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
            Self::Delete { db, .. } => db.0.as_bytes().to_vec(),
            Self::Fork(request) => request.encode_to_vec(),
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

    fn decode(verb: Verb, bytes: &[u8]) -> Result<Self> {
        let invalid = |error: prost::DecodeError| Anomaly::incorrect("rtdb.multi/lifecycle-request", error.to_string());
        Ok(match verb {
            Verb::Create => Self::Create(proto::CreateRequest::decode(bytes).map_err(invalid)?),
            Verb::Drop => Self::Drop(proto::DropRequest::decode(bytes).map_err(invalid)?),
            Verb::Fork => Self::Fork(proto::ForkRequest::decode(bytes).map_err(invalid)?),
            Verb::Attach => Self::Attach(proto::AttachRequest::decode(bytes).map_err(invalid)?),
            Verb::Restore => Self::Restore(proto::RestoreRequest::decode(bytes).map_err(invalid)?),
            Verb::BindSource => Self::BindSource(proto::BindSourceRequest::decode(bytes).map_err(invalid)?),
            Verb::UnbindSource => Self::UnbindSource(proto::UnbindSourceRequest::decode(bytes).map_err(invalid)?),
            Verb::EditDeadline => Self::EditDeadline(proto::EditDeadlineRequest::decode(bytes).map_err(invalid)?),
            Verb::SealTerminal => Self::SealTerminal(proto::SealTerminalRequest::decode(bytes).map_err(invalid)?),
            Verb::Suspend => Self::Suspend(proto::SuspendRequest::decode(bytes).map_err(invalid)?),
            Verb::ReadSuspension => Self::ReadSuspension(proto::ReadSuspensionRequest::decode(bytes).map_err(invalid)?),
            Verb::Resume => Self::Resume(proto::ResumeRequest::decode(bytes).map_err(invalid)?),
            Verb::CreateDeployment | Verb::DeleteDeployment => {
                return Err(Anomaly::incorrect("rtdb.multi/lifecycle-request", "An admin verb carries an rtdb.admin.v1 request"));
            }
        })
    }

    /// The hex SHA-256 of the verb and the request, its retry key aside.
    fn digest(&self) -> String {
        let mut keyless = self.clone();
        match &mut keyless {
            Self::Create(request) => request.retry_key = Bytes::new(),
            Self::Drop(request) => request.retry_key = Bytes::new(),
            Self::Delete { .. } => {}
            Self::Fork(request) => {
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
        let mut hash = Sha256::new();
        hash.update(b"rtdb.multi.lifecycle-request.v1");
        hash.update(format!("{:?}", self.verb()).as_bytes());
        hash.update(keyless.encode());
        hex(&hash.finalize())
    }

    fn subject(&self) -> Option<&[u8]> {
        match self {
            Self::Drop(request) => request.scope.as_ref().map(|scope| scope.database_id.as_ref()),
            Self::Delete { db, .. } => Some(db.0.as_bytes()),
            Self::Fork(request) => request.parent_cut.as_ref().map(|cut| cut.database_id.as_ref()),
            Self::Restore(request) => request.scope.as_ref().map(|scope| scope.database_id.as_ref()),
            Self::BindSource(request) => Some(&request.database_id),
            Self::UnbindSource(request) => Some(&request.database_id),
            Self::EditDeadline(request) => Some(&request.database_id),
            Self::SealTerminal(request) => Some(&request.database_id),
            Self::Suspend(request) => request.scope.as_ref().map(|scope| scope.database_id.as_ref()),
            Self::ReadSuspension(request) => request.scope.as_ref().map(|scope| scope.database_id.as_ref()),
            Self::Resume(request) => request.scope.as_ref().map(|scope| scope.database_id.as_ref()),
            Self::Create(_) | Self::Attach(_) => None,
        }
    }

    /// Whether the request makes a database whose id is planned before it acts.
    fn plans(&self) -> bool {
        match self {
            Self::Create(_) | Self::Fork(_) => true,
            Self::Drop(_) | Self::Delete { .. } | Self::Attach(_) | Self::BindSource(_) | Self::UnbindSource(_) | Self::EditDeadline(_) | Self::SealTerminal(_) | Self::Suspend(_) | Self::ReadSuspension(_)
            | Self::Resume(_) => false,
            Self::Restore(request) => request.keep_undone.is_some(),
        }
    }
}

/// The verb's reply message for `reply`, encoded: what the retry record keeps and the peer protocol carries.
pub fn encode_reply(verb: Verb, reply: &Reply<Done>) -> Vec<u8> {
    let refusal = |reason: &Reason| proto::Refusal { reason: Some(reason.clone()), recorded_cut: None };
    match verb {
        Verb::Create | Verb::CreateDeployment => proto::CreateReply {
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
pub fn decode_reply(verb: Verb, bytes: &[u8]) -> Option<Reply<Done>> {
    let reason = |refusal: proto::Refusal| Err(refusal.reason.unwrap_or_else(unavailable));
    Some(match verb {
        Verb::Create | Verb::CreateDeployment => match proto::CreateReply::decode(bytes).ok()?.outcome? {
            proto::create_reply::Outcome::Created(created) => {
                require_wire_scope(created.scope.as_ref(), &created.database_id)?;
                chosen_id(&created.history_id).ok()?;
                Ok(Done::Created(created))
            }
            proto::create_reply::Outcome::Refusal(refusal) => reason(refusal),
        },
        Verb::Drop | Verb::DeleteDeployment => match proto::DropReply::decode(bytes).ok()?.outcome? {
            proto::drop_reply::Outcome::Dropped(dropped) => {
                dropped.caller_label.as_ref().filter(|label| label.len() <= rtdb_types::lineage::MAX_DROP_CALLER_LABEL_BYTES)?;
                Ok(Done::Dropped(dropped))
            }
            proto::drop_reply::Outcome::Refusal(refusal) => reason(refusal),
        },
        Verb::Fork => match proto::ForkReply::decode(bytes).ok()?.outcome? {
            proto::fork_reply::Outcome::Forked(forked) => {
                require_wire_scope(forked.scope.as_ref(), &forked.database_id)?;
                fork_evidence(forked.at.as_ref(), forked.sealed.as_ref()).ok()?;
                Ok(Done::Forked(forked))
            }
            proto::fork_reply::Outcome::Refusal(refusal) => reason(refusal),
        },
        Verb::Attach => match proto::AttachReply::decode(bytes).ok()?.outcome? {
            proto::attach_reply::Outcome::Attached(created) => {
                require_wire_scope(created.scope.as_ref(), &created.database_id)?;
                chosen_id(&created.history_id).ok()?;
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
                placed_ref(receipt.scope.as_ref())?;
                Ok(Done::Suspended(receipt))
            }
            proto::suspend_reply::Result::Refusal(refusal) => reason(refusal),
        },
        Verb::ReadSuspension => match proto::ReadSuspensionReply::decode(bytes).ok()?.state? {
            proto::read_suspension_reply::State::Suspended(receipt) => {
                placed_ref(receipt.scope.as_ref())?;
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
                require_wire_scope(receipt.suspension.as_ref()?.scope.as_ref(), &successor.database_id)?;
                Ok(Done::Resumed(receipt))
            }
            proto::resume_reply::Result::Refusal(refusal) => reason(refusal),
        },
    })
}

/// A retry record as `begin` found or made it.
enum Begun {
    /// The request finished before: its outcome, encoded.
    Recorded(String),
    Expired,
    /// Drive the request; `again` when an earlier attempt may have acted.
    Drive { record: Tagged<RetryRecord>, again: bool },
}

/// The database `name` binds, resolved from an adapter database id.
struct Resolved {
    db: Db,
    name: String,
    pool: Pool,
    tier: Tier,
    named: NamedRecord,
}

impl LifecycleApi {
    pub fn new(registers: Registers, cell: Cell, acts: Arc<dyn Acts>, options: LifecycleOptions, clock: &'static dyn rtdb_types::HostClock) -> Arc<Self> {
        Arc::new(Self { control: Control { registers, cell }, acts, options, clock })
    }

    /// The backend one exchange is served with, for the principal its router authenticated, acting for every pool.
    pub fn bind(self: &Arc<Self>, principal: impl Into<String>) -> ControlLifecycle {
        self.bind_for(Caller::Control, principal)
    }

    /// As [`LifecycleApi::bind`], acting only for what `caller` may.
    pub fn bind_for(self: &Arc<Self>, caller: Caller, principal: impl Into<String>) -> ControlLifecycle {
        ControlLifecycle { api: Arc::clone(self), caller, principal: principal.into() }
    }

    fn registers(&self) -> &Registers { &self.control.registers }
    fn cell(&self) -> &Cell { &self.control.cell }

    /// Answers one `peer::Request::Lifecycle` from `caller`: the verb's reply, encoded.
    pub async fn call(&self, caller: &Caller, call: LifecycleCall) -> Result<Vec<u8>> {
        let bytes = unhex(&call.request).ok_or_else(not_hex)?;
        let invalid = |error: prost::DecodeError| Anomaly::incorrect("rtdb.multi/lifecycle-request", error.to_string());
        let reply = match call.verb {
            Verb::CreateDeployment => self.create_deployment(caller, &admin::CreateDeploymentRequest::decode(bytes.as_slice()).map_err(invalid)?).await,
            Verb::DeleteDeployment => self.delete_deployment(caller, &admin::DeleteDeploymentRequest::decode(bytes.as_slice()).map_err(invalid)?).await,
            verb => self.serve(caller, &call.principal, Request::decode(verb, &bytes)?).await,
        };
        Ok(encode_reply(call.verb, &reply))
    }

    /// `rtdb.admin.v1.CreateDeployment`: the lifecycle create of the deployment, born under the request's database id
    /// when it names one, under [`ADMIN_PRINCIPAL`]'s retry record for that id. The first attempt claims the id
    /// ([`Planned::Claimed`]), so the node refuses `Forbidden` an id anything already holds and `Gone` one that ended,
    /// judged from the id's head, birth root and tombstone, never from `named/`; a chosen id is never planned again.
    pub async fn create_deployment(&self, caller: &Caller, request: &admin::CreateDeploymentRequest) -> Reply<Done> {
        let chosen = match request.database_id.as_deref().map(chosen_id).transpose() {
            Ok(chosen) => chosen,
            Err(error) => return Err(refusal(&error)),
        };
        let retry_key = match chosen {
            Some(db) => admin_key(b"create/id", db.0.as_bytes()),
            None => admin_key(b"create/name", request.deployment.as_bytes()),
        };
        let create = proto::CreateRequest { name: request.deployment.clone(), retry_key, ..Default::default() };
        let planning = chosen.map_or(Planning::Fresh, Planning::Chosen);
        self.decide(caller, &RetryId::new(ADMIN_PRINCIPAL, &create.retry_key), &Request::Create(create), Some(planning)).await
    }

    /// `rtdb.admin.v1.DeleteDeployment`: the lifecycle drop of the database the deployment's name binds, or last bound
    /// when an earlier delete dropped it, under [`ADMIN_PRINCIPAL`]'s retry record for that database.
    pub async fn delete_deployment(&self, caller: &Caller, request: &admin::DeleteDeploymentRequest) -> Reply<Done> {
        let db = match self.deployment_database(caller, &request.deployment).await {
            Ok(Ok(db)) => db,
            Ok(Err(reason)) => return Err(reason),
            Err(error) => return Err(refusal(&error)),
        };
        let retry_key = admin_key(b"delete/id", db.0.as_bytes());
        let id = RetryId::new(ADMIN_PRINCIPAL, &retry_key);
        self.decide(caller, &id, &Request::Delete { db, retry_key }, None).await
    }

    /// The database the deployment `name` binds, with its `named/` record written so the drop resolves it, or the one
    /// its `Dropped` record names; else the `Gone` to answer. A pool `caller` may not act for is `Forbidden`.
    async fn deployment_database(&self, caller: &Caller, name: &str) -> Result<std::result::Result<Db, Reason>> {
        rtdb_types::lineage::validate_deployment_name(name)?;
        let Some(route) = self.registers().routes().route(self.cell(), name).await? else { return Ok(Err(gone(GoneCause::Unspecified))) };
        let pool = route.value.pool;
        if !caller.admits(&pool) { return Ok(Err(Reason::Forbidden(Empty {}))) }
        Ok(match self.registers().names().name(&pool, name).await?.map(|observed| observed.value) {
            Some(NameRecord::Bound { db, .. }) => {
                name_database(self.registers(), self.cell(), &pool, db, name).await?;
                Ok(db)
            }
            Some(NameRecord::Dropped { db }) => Ok(db),
            moved @ Some(NameRecord::Moved { .. }) => Err(gone_for(None, moved)),
            None => Err(gone(GoneCause::Unspecified)),
        })
    }

    /// One lifecycle request under its retry key, for `principal` as `caller` sent it.
    pub async fn serve(&self, caller: &Caller, principal: &str, request: Request) -> Reply<Done> {
        // A terminal seal's decision is the terminal register's, keyed by the decision itself: it keeps no retry record.
        if let Some(subject) = request.subject()
            && let Ok(db) = chosen_id(subject)
            && let Some(provisioned) = self.registers().named_records().named(self.cell(), db).await
                .map_err(|error| refusal(&error))?.and_then(|named| named.value.provisioned)
        {
            if provisioned.access == TenantAccess::Hidden {
                return Err(gone(GoneCause::Unspecified));
            }
            if !provisioned.access.admits(Some(principal)) {
                return Err(Reason::Forbidden(Empty {}));
            }
        }
        if let Request::SealTerminal(request) = &request {
            return self.seal_terminal(caller, request).await.map(Done::TerminalSealed);
        }
        if let Request::ReadSuspension(request) = &request {
            return self.read_suspension(caller, request).await.map(Done::SuspensionRead);
        }
        let id = RetryId::new(&caller.principal(principal), request.retry_key());
        if let Request::Suspend(suspend) = &request {
            self.begin(&id, &request.digest(), None, None).await.map_err(|error| refusal(&error))?;
            return self.suspend(caller, suspend).await.unwrap_or_else(|error| Err(refusal(&error)));
        }
        if let Request::Attach(attach) = &request {
            return self.attach(caller, &id, attach).await.unwrap_or_else(|error| Err(refusal(&error)));
        }
        let planning = match &request {
            Request::Create(create) => {
                chosen_id(&create.history_id).map_err(|error| refusal(&error))?;
                Some(Planning::Chosen(chosen_id(&create.database_id).map_err(|error| refusal(&error))?))
            }
            Request::Fork(fork) => Some(Planning::Chosen(chosen_id(&fork.child_database_id).map_err(|error| refusal(&error))?)),
            _ => request.plans().then_some(Planning::Fresh),
        };
        self.decide(caller, &id, &request, planning).await
    }

    /// Decides `request` under the retry record `id`: answers its recorded outcome, or drives it with the database
    /// `planning` plans and records what it decided.
    async fn decide(&self, caller: &Caller, id: &RetryId, request: &Request, planning: Option<Planning>) -> Reply<Done> {
        let verb = request.verb();
        let fork_pool = if let Request::Fork(fork) = request {
            fork_filter(fork).map_err(|error| refusal(&error))?;
            let evidence = fork_evidence(fork.parent_cut.as_ref(), fork.parent_seal.as_ref()).map_err(|error| refusal(&error))?;
            if evidence.0.database_id == fork.child_database_id {
                return Err(Reason::Forbidden(Empty {}));
            }
            let replay = request.replays()?;
            let recorded = self.fork_retry(id).await.map_err(|error| refusal(&error))?;
            match recorded {
                Some(recorded) => recorded.value.fork.map(|fork| (fork.pool, fork.tier)),
                None if replay => return Err(Reason::NoDecision(Empty {})),
                None => {
                    let parent = self.resolve(caller, &evidence.0.database_id).await.map_err(|error| refusal(&error))??;
                    Some((parent.pool, parent.tier))
                }
            }
        } else {
            None
        };
        let (mut record, again) = match self.begin(id, &request.digest(), planning.map(Planning::db), fork_pool).await {
            Ok(Begun::Recorded(outcome)) => {
                return request.recorded_reply(&outcome);
            }
            Ok(Begun::Expired) => return Err(fork_never_admitted()),
            Ok(Begun::Drive { record, again }) => (record, again),
            Err(error) => return Err(refusal(&error)),
        };
        let planned = record.value.planned.map(|db| match planning {
            Some(Planning::Chosen(_)) if !again => Planned::Claimed(db),
            _ => Planned::Recorded(db),
        });
        let mut driven = self.drive(caller, id, request, planned, &record.value, again).await;
        // The earlier attempt's planned head was ended by its timer before its name bound: it made nothing, so plan
        // another database and drive once more. A chosen id is the caller's, and its database ended.
        if matches!(&driven, Err(error) if error.code == PLANNED_ENDED) {
            driven = match planning {
                Some(Planning::Chosen(_)) => Ok(Err(gone(GoneCause::Dropped))),
                _ => match self.replan(id, &record).await {
                    Ok(replanned) => {
                        record = replanned;
                        self.drive(caller, id, request, record.value.planned.map(Planned::Recorded), &record.value, false).await
                    }
                    Err(error) => Err(error),
                },
            };
        }
        let reply = driven.unwrap_or_else(|error| Err(refusal(&error)));
        if decided(&reply) {
            let value = RetryRecord { outcome: Some(hex(&encode_reply(verb, &reply))), ..record.value.clone() };
            let saved = self.registers().retries().put_retry(self.cell(), id, Some(&record.tag), &value).await;
            if matches!(&reply, Ok(Done::Dropped(_))) || verb == Verb::Fork {
                match saved {
                    Ok(Put::Applied(_)) => {}
                    Ok(Put::Conflict) => return self.replay(id, request).await,
                    Err(error) => return Err(refusal(&error)),
                }
            } else if let Err(error) = saved {
                tracing::debug!(target: "rtdb_multi::lifecycle", code = %error.code, "An outcome was not recorded; a retry drives the request again");
            }
        }
        reply
    }

    /// The decision `id` holds for `request` after applying any witnessed expiry.
    async fn replay(&self, id: &RetryId, request: &Request) -> Reply<Done> {
        let observed = if request.verb() == Verb::Fork {
            self.fork_retry(id).await
        } else {
            self.registers().retries().retry(self.cell(), id).await
        };
        let record = match observed {
            Ok(Some(record)) => record.value,
            Ok(None) => return Err(Reason::NoDecision(Empty {})),
            Err(_) => return Err(unavailable()),
        };
        if record.request != request.digest() { return Err(Reason::KeyConflict(Empty {})); }
        if record.fork.as_ref().is_some_and(|fork| fork.expired) { return Err(fork_never_admitted()); }
        let outcome = record.outcome.ok_or_else(unavailable)?;
        request.recorded_reply(&outcome)
    }

    /// The retry record of `id`: the recorded outcome, an unfinished record to re-drive, or a new one, stored
    /// create-only after its expiry timer. Another request under the key refuses [`RETRY_KEY_REUSED`].
    async fn begin(&self, id: &RetryId, request: &str, planned: Option<Db>, fork_pool: Option<(Pool, Tier)>) -> Result<Begun> {
        for _ in 0..4 {
            match self.registers().retries().retry(self.cell(), id).await? {
                Some(record) if record.value.request != request => {
                    return Err(Anomaly::new(AnomalyCategory::Conflict, RETRY_KEY_REUSED,
                        "This retry key was used for another request by the same principal"));
                }
                Some(record) if record.value.fork.as_ref().is_some_and(|fork| fork.expired) => return Ok(Begun::Expired),
                Some(record) => return Ok(match record.value.outcome.clone() {
                    Some(outcome) => Begun::Recorded(outcome),
                    None => Begun::Drive { record, again: true },
                }),
                None => {
                    let now = match &fork_pool {
                        Some((pool, _)) => self.fork_time(pool).await?.1.saturating_add(999).div_euclid(1_000),
                        None => self.clock.unix_millis(),
                    };
                    let expires_at = now.saturating_add(millis(self.options.retry_for));
                    // Timer before decision: a record never outlives its timer.
                    let timer = RetryTimer { cell: self.cell().clone(), at: expires_at, id: id.clone() };
                    self.registers().retries().arm_retry(&timer, &self.options.armed_by).await?;
                    let fork = fork_pool.clone().map(|(pool, tier)| ForkRetry { pool, tier, expired: false });
                    let value = RetryRecord { request: request.to_owned(), planned, outcome: None, expires_at, fork };
                    match self.registers().retries().put_retry(self.cell(), id, None, &value).await? {
                        Put::Applied(tag) => {
                            if value.fork.is_some() {
                                self.registers().retries().arm_retry(&timer, &self.options.armed_by).await?;
                            }
                            return Ok(Begun::Drive { record: Tagged { value, tag }, again: false });
                        }
                        // A concurrent first attempt stored it: read it as a retry does.
                        Put::Conflict => continue,
                    }
                }
            }
        }
        Err(Anomaly::new(AnomalyCategory::Unavailable, "rtdb.multi/retry-contended", "The retry record kept changing; retry"))
    }

    /// A new planned database for a record whose earlier attempt made nothing.
    async fn replan(&self, id: &RetryId, record: &Tagged<RetryRecord>) -> Result<Tagged<RetryRecord>> {
        let value = RetryRecord { planned: Some(fresh()), ..record.value.clone() };
        match self.registers().retries().put_retry(self.cell(), id, Some(&record.tag), &value).await? {
            Put::Applied(tag) => Ok(Tagged { value, tag }),
            Put::Conflict => Err(Anomaly::new(AnomalyCategory::Unavailable, "rtdb.multi/retry-contended", "The retry record changed; retry")),
        }
    }

    /// Drives one request with its planned database. `again` when an earlier attempt may have acted.
    async fn drive(&self, caller: &Caller, id: &RetryId, request: &Request, planned: Option<Planned>, record: &RetryRecord, again: bool) -> Result<Reply<Done>> {
        match request {
            Request::Create(request) => self.create(caller, id, request, planned, &record.request).await,
            Request::Drop(request) => {
                let scope = scope_ref(request.scope.as_ref())?;
                self.drop_database(caller, &scope.database_id, Some(scope.writer_epoch), &request.caller_label, id, again).await
            }
            Request::Delete { db, .. } => self.drop_database(caller, db.0.as_bytes(), None, &[], id, again).await,
            Request::Fork(request) => self.fork(id, request, planned, record).await,
            Request::Attach(_) => Ok(Err(unavailable())),
            Request::Restore(request) => self.restore(caller, id, request, planned).await,
            Request::BindSource(request) => self.bind_source(caller, id, request).await,
            Request::UnbindSource(request) => self.unbind_source(caller, id, request).await,
            Request::EditDeadline(request) => self.edit_deadline(caller, id, request).await,
            Request::SealTerminal(request) => Ok(self.seal_terminal(caller, request).await.map(Done::TerminalSealed)),
            Request::Suspend(request) => self.suspend(caller, request).await,
            Request::ReadSuspension(request) => Ok(self.read_suspension(caller, request).await.map(Done::SuspensionRead)),
            Request::Resume(request) => self.resume(caller, request).await,
        }
    }

    async fn create(&self, caller: &Caller, id: &RetryId, request: &proto::CreateRequest, planned: Option<Planned>, digest: &str) -> Result<Reply<Done>> {
        let source = request.source.as_ref().map(declaration).transpose()?;
        let Some(pool) = caller.create_pool(&self.options) else {
            return Ok(Err(Reason::Unsupported(Unsupported { feature: "create.pool".into() })));
        };
        rtdb_types::lineage::validate_deployment_name(&request.name)?;
        let window_secs = window_secs(request.window_micros)?;
        if let Some(secs) = window_secs { check_window(self.options.tier, Duration::from_secs(secs))?; }
        let planned = planned.ok_or_else(unplanned)?;
        let db = planned.db();
        let claimed = matches!(planned, Planned::Claimed(_));
        let history = if request.history_id.is_empty() { db } else { chosen_id(&request.history_id)? };
        let act = if request.database_id.is_empty() {
            if claimed && self.registers().named_records().named(self.cell(), db).await?
                .is_some_and(|named| named.value.provisioned.is_some())
            {
                return Ok(Err(Reason::Forbidden(Empty {})));
            }
            let records = self.registers().named_records();
            let feed_key = rtdb_types::feed_key::at_birth(&request.feed_key, db.0);
            let birth = NamedRecord { feed_key: feed_key.clone(), ..NamedRecord::new(&request.name) };
            if records.put_named(self.cell(), db, None, &birth).await? == Put::Conflict
                && records.named(self.cell(), db).await?.is_none_or(|record| record.value.feed_key != feed_key)
            {
                return Ok(Err(Reason::KeyConflict(Empty {})));
            }
            self.control.route_new(&request.name, &pool, self.options.tier).await?;
            Act::Create { name: request.name.clone(), window_secs, db: Some(db), source, claimed }
        } else {
            let access = granted(&request.grants)?;
            let provisioned = Provisioned {
                owner: id.clone(), request: digest.to_owned(), pool: pool.clone(), tier: self.options.tier,
                history: history.0, access, is_fork: false,
            };
            self.reserve(db, &request.name, &request.feed_key, provisioned).await?;
            Act::CreateReserved { name: request.name.clone(), db, tier: self.options.tier, window_secs, source, claimed: false }
        };
        let acted = self.acts.act(&pool, None, &act).await?;
        Ok(match self.answer(&pool, &request.name, None, &acted).await? {
            Ok(Some(created)) if created == db => {
                name_database(self.registers(), self.cell(), &pool, created, &request.name).await?;
                self.control.route_new(&request.name, &pool, self.options.tier).await?;
                Ok(Done::Created(proto::Created {
                    database_id: wire(created), scope: Some(scope_proto(acted.require_scope(created)?)), history_id: wire(history),
                }))
            }
            Ok(Some(_)) => Err(unavailable()),
            Ok(None) => Err(unavailable()),
            Err(reason) => Err(reason),
        })
    }

    async fn drop_database(
        &self, caller: &Caller, database_id: &[u8], scope_epoch: Option<u64>, caller_label: &[u8], id: &RetryId, again: bool,
    ) -> Result<Reply<Done>> {
        use rtdb_store::directory::registers::dropped::DropOrigin;

        if caller_label.len() > rtdb_types::lineage::MAX_DROP_CALLER_LABEL_BYTES {
            return Err(Anomaly::incorrect("rtdb.multi/drop-caller-label", "A drop caller label may contain at most 256 bytes"));
        }
        let origin = DropOrigin { caller_label: caller_label.to_vec(), retry: Some(id.clone()), scope_epoch };
        let resolved = match self.resolve(caller, database_id).await? {
            Ok(resolved) => resolved,
            Err(reason @ Reason::Gone(Gone { cause, .. }))
                if cause == GoneCause::Dropped as i32 || cause == GoneCause::Rebound as i32 =>
            {
                let db = chosen_id(database_id)?;
                if again
                    && let Some(pool) = self.routed_pool(db).await?.filter(|pool| caller.admits(pool))
                    && let Some(dropped) = self.dropped(&pool, db, &origin).await?
                {
                    return Ok(Ok(dropped));
                }
                return Ok(Err(reason));
            }
            Err(reason) => return Ok(Err(reason)),
        };
        let act = Act::DropBound {
            name: resolved.name.clone(), db: resolved.db,
            origin: origin.clone(),
        };
        let acted = self.acts.act(&resolved.pool, Some(resolved.db), &act).await?;
        Ok(match self.answer(&resolved.pool, &resolved.name, Some((resolved.db, &resolved.named)), &acted).await? {
            Ok(_) => self.dropped(&resolved.pool, resolved.db, &origin).await?.ok_or_else(|| gone(GoneCause::Dropped)),
            Err(reason) => Err(reason),
        })
    }

    /// Reads the first drop's reply only for its original authenticated request.
    async fn dropped(&self, pool: &Pool, db: Db, origin: &rtdb_store::directory::registers::dropped::DropOrigin) -> Result<Option<Done>> {
        self.registers().quarantines().require_clear(self.cell(), db).await?;
        Ok(self.registers().drops().dropped(pool, db).await?
            .filter(|record| record.origin == *origin)
            .map(|record| Done::Dropped(proto::Dropped {
                database_id: wire(db), unreadable_by_micros: record.unreadable_by_micros,
                caller_label: Some(record.origin.caller_label.into()),
            })))
    }

    /// The pool the name `db`'s `named/` record names routes to.
    async fn routed_pool(&self, db: Db) -> Result<Option<Pool>> {
        let Some(named) = self.registers().named_records().named(self.cell(), db).await? else { return Ok(None) };
        Ok(self.registers().routes().route(self.cell(), &named.value.name).await?.map(|route| route.value.pool))
    }

    async fn reserve(&self, db: Db, name: &str, requested_key: &[u8], provisioned: Provisioned) -> Result<()> {
        let taken = || Anomaly::new(AnomalyCategory::Forbidden, CLAIMED_ID_TAKEN, "The database UUID has already been used");
        let records = self.registers().named_records();
        let feed_key = rtdb_types::feed_key::at_birth(requested_key, db.0);
        if let Some(existing) = records.named(self.cell(), db).await? {
            return if existing.value.feed_key == feed_key && existing.value.provisioned.as_ref().is_some_and(|prior| {
                prior.owner == provisioned.owner && prior.request == provisioned.request && prior.pool == provisioned.pool
            }) { Ok(()) } else { Err(taken()) };
        }
        let check = self.acts.act(&provisioned.pool, Some(db), &Act::CheckUnclaimed { name: name.to_owned(), db }).await;
        if let Err(error) = check {
            let current = records.named(self.cell(), db).await?;
            return if current.is_some_and(|current| current.value.feed_key == feed_key && current.value.provisioned.as_ref() == Some(&provisioned)) {
                Ok(())
            } else {
                Err(error)
            };
        }
        let value = NamedRecord { provisioned: Some(provisioned.clone()), feed_key: feed_key.clone(), ..NamedRecord::new(name) };
        match records.put_named(self.cell(), db, None, &value).await? {
            Put::Applied(_) => Ok(()),
            Put::Conflict => {
                if records.named(self.cell(), db).await?.is_some_and(|current| current.value.feed_key == feed_key && current.value.provisioned.as_ref() == Some(&provisioned)) {
                    Ok(())
                } else {
                    Err(taken())
                }
            }
        }
    }

    async fn fork(&self, id: &RetryId, request: &proto::ForkRequest, planned: Option<Planned>, record: &RetryRecord) -> Result<Reply<Done>> {
        let (parent, evidence) = fork_evidence(request.parent_cut.as_ref(), request.parent_seal.as_ref())?;
        let parent_db = chosen_id(&parent.database_id)?;
        let child = planned.ok_or_else(unplanned)?.db();
        let retry = record.fork.as_ref().ok_or_else(unplanned)?;
        let pool = &retry.pool;
        let tier = retry.tier;
        let provisioned = Provisioned {
            owner: id.clone(), request: record.request.clone(), pool: pool.clone(), tier,
            history: child.0, access: TenantAccess::Hidden, is_fork: true,
        };
        self.reserve(child, &child.to_string(), &request.feed_key, provisioned).await?;
        let cut = TerminalCut { position: parent.position, time_micros: parent.time_micros };
        let expires_at = record.expires_at;
        let act = match fork_filter(request)? {
            None => Act::PrepareFork { parent: parent_db, child, cut, evidence, tier, expires_at },
            Some(filter) => Act::PrepareFilteredFork { parent: parent_db, child, cut, evidence, tier, expires_at, filter },
        };
        let acted = self.acts.act(pool, Some(parent_db), &act).await?;
        Ok(match self.answer(pool, "", None, &acted).await? {
            Ok(Some(db)) if db == child => Ok(Done::Forked(proto::Forked {
                database_id: wire(child), at: Some(parent.clone()), sealed: request.parent_seal.clone(),
                scope: Some(scope_proto(acted.require_scope(child)?)),
                filter: request.filter.as_ref().map(proto::forked::Filter::from),
            })),
            Ok(_) => Err(unavailable()),
            Err(reason) => Err(reason),
        })
    }

    async fn attach(&self, caller: &Caller, id: &RetryId, request: &proto::AttachRequest) -> Result<Reply<Done>> {
        let db = chosen_id(&request.child_database_id)?;
        rtdb_types::lineage::validate_deployment_name(&request.name)?;
        let access = granted(&request.grants)?;
        let records = self.registers().named_records();
        let Some(mut observed) = records.named(self.cell(), db).await? else { return Ok(Err(fork_never_admitted())); };
        let Some(provisioned) = observed.value.provisioned.as_mut() else { return Ok(Err(fork_never_admitted())); };
        if &provisioned.owner != id || !provisioned.is_fork || !caller.admits(&provisioned.pool) {
            return Ok(Err(Reason::Forbidden(Empty {})));
        }
        let pool = provisioned.pool.clone();
        let tier = provisioned.tier;
        let history = provisioned.history;
        if provisioned.access == TenantAccess::Hidden {
            let admitted = self.fork_retry(id).await?
                .filter(|record| record.value.fork.as_ref().is_some_and(|fork| !fork.expired))
                .and_then(|record| record.value.outcome)
                .and_then(|outcome| decode_reply(Verb::Fork, &unhex(&outcome)?));
            if !matches!(admitted, Some(Ok(Done::Forked(forked))) if forked.database_id == request.child_database_id) {
                return Ok(Err(fork_never_admitted()));
            }
            provisioned.access = access;
            observed.value.name.clone_from(&request.name);
            if matches!(records.put_named(self.cell(), db, Some(&observed.tag), &observed.value).await?, Put::Conflict) {
                return Ok(Err(unavailable()));
            }
        } else if provisioned.access != access || observed.value.name != request.name {
            return Ok(Err(Reason::KeyConflict(Empty {})));
        }
        let act = Act::AttachFork { name: request.name.clone(), db };
        let acted = self.acts.act(&pool, Some(db), &act).await?;
        Ok(match self.answer(&pool, &request.name, None, &acted).await? {
            Ok(Some(child)) if child == db => {
                self.control.route_new(&request.name, &pool, tier).await?;
                Ok(Done::Created(proto::Created {
                    database_id: wire(child), history_id: wire(Db(history)), scope: Some(scope_proto(acted.require_scope(child)?)),
                }))
            }
            Ok(_) => Err(unavailable()),
            Err(reason) => Err(reason),
        })
    }

    async fn restore(&self, caller: &Caller, id: &RetryId, request: &proto::RestoreRequest, planned: Option<Planned>) -> Result<Reply<Done>> {
        let planned = planned.map(Planned::db);
        let scope = scope_ref(request.scope.as_ref())?;
        let to = request.to.as_ref().filter(|to| to.database_id == scope.database_id)
            .ok_or_else(|| Anomaly::incorrect("rtdb.multi/restore-cut", "Restore requires a cut of the scoped database"))?;
        let resolved = match self.resolve(caller, &scope.database_id).await? {
            Ok(resolved) => resolved,
            Err(reason) => return Ok(Err(reason)),
        };
        let keep_as = request.keep_undone.as_ref().map(|keep| keep.keep_as.clone());
        let kept = match &keep_as {
            Some(keep_as) => {
                rtdb_types::lineage::validate_deployment_name(keep_as)?;
                let kept = planned.ok_or_else(unplanned)?;
                if let Some(mut provisioned) = resolved.named.provisioned.clone() {
                    provisioned.owner = id.clone();
                    provisioned.history = kept.0;
                    provisioned.is_fork = false;
                    update_named(self.registers(), self.cell(), kept, keep_as, |record| {
                        record.provisioned = Some(provisioned.clone());
                    }).await?;
                }
                self.control.route_new(keep_as, &resolved.pool, resolved.tier).await?;
                Some(kept)
            }
            None => None,
        };
        let retry_digest = Sha256::new().chain_update(writer_key(id)).chain_update(request.encode_to_vec()).finalize().into();
        let act = Act::Restore {
            name: resolved.name.clone(), scope: ScopeRef { database_id: resolved.db, writer_epoch: scope.writer_epoch },
            to: TerminalCut { position: to.position, time_micros: to.time_micros }, retry_digest: Some(retry_digest),
            keep_as: keep_as.clone(), kept,
        };
        let acted = match self.acts.act(&resolved.pool, Some(resolved.db), &act).await {
            Ok(acted) => acted,
            Err(error) => return Ok(Err(match error.code.as_str() {
                rtdb_types::CUT_RETIRED => Reason::CutRetired(proto::refusal::CutRetired { cut: Some(to.clone()) }),
                rtdb_types::CUT_UNSEALABLE => Reason::CutUnsealable(proto::refusal::CutUnsealable { cut: Some(to.clone()) }),
                "rtdb.adapter/seal-unavailable" => Reason::SealUnavailable(proto::refusal::SealUnavailable { cut: Some(to.clone()) }),
                _ => refusal(&error),
            })),
        };
        Ok(match self.answer(&resolved.pool, &resolved.name, Some((resolved.db, &resolved.named)), &acted).await? {
            Ok(_) => {
                if let (Some(keep_as), Some(kept)) = (&keep_as, acted.kept) {
                    name_database(self.registers(), self.cell(), &resolved.pool, kept, keep_as).await?;
                }
                let Some(receipt) = acted.restored else { return Ok(Err(unavailable())) };
                let (restored, cut_evidence, marker_evidence) = match receipt.restored {
                    Some(cut) => (
                        Some(proto::ChangesRestored {
                            cap: Some(cut.mark.cap), at: Some(cut.mark.at), cap_time_micros: cut.mark.cap_time_micros,
                        }),
                        Some(proto::RestoreCutEvidence {
                            surviving_cut: Some(proto::Cut {
                                database_id: wire(resolved.db), position: cut.mark.cap, time_micros: cut.mark.cap_time_micros,
                            }),
                            source_through: cut.source_through, source_root: Bytes::copy_from_slice(&cut.source_root),
                            exact: restore_cut_anchor(cut.mark.cap, cut.exact.as_ref())?,
                        }),
                        Some(proto::RestoreMarkerEvidence {
                            cut: Some(proto::Cut {
                                database_id: wire(resolved.db), position: cut.mark.at, time_micros: cut.mark.cap_time_micros,
                            }),
                            exact: restore_cut_anchor(cut.mark.at, Some(&cut.marker))?,
                        }),
                    ),
                    None => (None, None, None),
                };
                Ok(Done::Restored(proto::RestoreDone {
                    restored, cut_evidence, marker_evidence, kept_database_id: acted.kept.map(wire),
                    predecessor: Some(scope_proto(&receipt.predecessor)), successor: Some(scope_proto(&receipt.successor)),
                }))
            }
            Err(reason) => Err(reason),
        })
    }

    async fn bind_source(&self, caller: &Caller, id: &RetryId, request: &proto::BindSourceRequest) -> Result<Reply<Done>> {
        let spec = request.source.as_ref().ok_or_else(|| Anomaly::incorrect("rtdb.multi/source-spec", "A bind_source names its source"))?;
        let source = declaration(spec)?;
        let cursor = request.cursor.as_ref().map(source_cursor).transpose()?;
        let resolved = match self.resolve(caller, &request.database_id).await? {
            Ok(resolved) => resolved,
            Err(reason) => return Ok(Err(reason)),
        };
        let act = Act::BindSource { name: resolved.name.clone(), retry_key: writer_key(id), source, cursor };
        let acted = self.acts.act(&resolved.pool, Some(resolved.db), &act).await?;
        Ok(match self.answer(&resolved.pool, &resolved.name, Some((resolved.db, &resolved.named)), &acted).await? {
            Ok(_) => match acted.bound_at {
                Some(bound_at) => Ok(Done::SourceBound(proto::SourceBound { database_id: request.database_id.clone(), bound_at })),
                None => Err(unavailable()),
            },
            Err(reason) => Err(reason),
        })
    }

    async fn unbind_source(&self, caller: &Caller, id: &RetryId, request: &proto::UnbindSourceRequest) -> Result<Reply<Done>> {
        let resolved = match self.resolve(caller, &request.database_id).await? {
            Ok(resolved) => resolved,
            Err(reason) => return Ok(Err(reason)),
        };
        let act = Act::UnbindSource { name: resolved.name.clone(), retry_key: writer_key(id) };
        let acted = self.acts.act(&resolved.pool, Some(resolved.db), &act).await?;
        Ok(match self.answer(&resolved.pool, &resolved.name, Some((resolved.db, &resolved.named)), &acted).await? {
            Ok(_) => Ok(Done::SourceUnbound(proto::SourceUnbound { database_id: request.database_id.clone() })),
            Err(reason) => Err(reason),
        })
    }

    async fn edit_deadline(&self, caller: &Caller, id: &RetryId, request: &proto::EditDeadlineRequest) -> Result<Reply<Done>> {
        use proto::edit_deadline_request::Edit;
        use rtdb_store::directory::registers::deadline::{DeadlineCommand, DeadlineEdit};
        let edit = match &request.edit {
            Some(Edit::SetAtMillis(at)) => DeadlineEdit::Set(*at),
            Some(Edit::MoveAtMillis(at)) => DeadlineEdit::Move(*at),
            Some(Edit::Cancel(_)) => DeadlineEdit::Cancel,
            None => return Err(Anomaly::incorrect("rtdb.multi/deadline", "A deadline request names an edit")),
        };
        let resolved = match self.resolve(caller, &request.database_id).await? {
            Ok(resolved) => resolved,
            Err(reason) => return Ok(Err(reason)),
        };
        let digest = Sha256::digest(writer_key(id));
        let token = uuid::Uuid::from_bytes(digest[..16].try_into().expect("a SHA-256 digest has sixteen bytes"));
        let act = Act::EditDeadline {
            name: resolved.name.clone(), db: resolved.db, command: DeadlineCommand { slot: request.slot.clone(), token, edit },
        };
        let acted = self.acts.act(&resolved.pool, Some(resolved.db), &act).await?;
        Ok(self.answer(&resolved.pool, &resolved.name, Some((resolved.db, &resolved.named)), &acted).await?.map(|_| {
            let event_id = if edit == DeadlineEdit::Cancel { Bytes::new() } else { Bytes::copy_from_slice(token.as_bytes()) };
            Done::DeadlineEdited(proto::DeadlineEdited { database_id: request.database_id.clone(), slot: request.slot.clone(), event_id })
        }))
    }

    /// The serving cell orders the terminal decision at the expected head and retains its evidence for replay.
    async fn seal_terminal(&self, caller: &Caller, request: &proto::SealTerminalRequest) -> Reply<proto::TerminalSealed> {
        let replay = match proto::LifecycleMode::try_from(request.mode) {
            Ok(mode) => mode == proto::LifecycleMode::ReplayOnly,
            Err(_) => return Err(Reason::Unsupported(Unsupported { feature: "mode".into() })),
        };
        let decision = terminal_decision(request).map_err(|error| refusal(&error))?;
        let (resolved, act) = match self.resolve(caller, &request.database_id).await {
            Ok(Ok(resolved)) => {
                let act = Act::SealTerminal { name: resolved.name.clone(), decision, replay };
                (resolved, act)
            }
            Ok(Err(reason @ Reason::Gone(_))) => {
                let db = chosen_id(&request.database_id).map_err(|error| refusal(&error))?;
                let named = self.registers().named_records().named(self.cell(), db).await.map_err(|error| refusal(&error))?
                    .ok_or_else(|| reason.clone())?.value;
                let name = named.name.clone();
                let route = self.registers().routes().route(self.cell(), &name).await.map_err(|error| refusal(&error))?
                    .filter(|route| caller.admits(&route.value.pool)).ok_or_else(|| reason.clone())?;
                if !self.registers().terminals().terminal(self.cell(), db).await.map_err(|error| refusal(&error))?
                    .is_some_and(|record| record.value.replay().is_some())
                {
                    return Err(reason);
                }
                let act = Act::ReplayTerminal { name: name.clone(), db, decision };
                (Resolved { db, name, pool: route.value.pool, tier: route.value.tier, named }, act)
            }
            Ok(Err(reason)) => return Err(reason),
            Err(error) => return Err(refusal(&error)),
        };
        let acted = self.acts.act(&resolved.pool, Some(resolved.db), &act).await.map_err(|error| refusal(&error))?;
        let cut = |position: u64, time_micros: Option<i64>| proto::Cut { database_id: request.database_id.clone(), position, time_micros };
        match acted.terminal {
            Some(TerminalAnswer::Sealed { decision: sealed, evidence }) => {
                use proto::terminal_sealed::Evidence;
                let final_cut = cut(sealed.expected.position, sealed.expected.time_micros);
                let cause = match &sealed.cause {
                    TerminalCause::Successor(successor) => proto::terminal_sealed::Cause::SuccessorDatabaseId(wire(*successor)),
                    TerminalCause::Split { children } => proto::terminal_sealed::Cause::Split(terminal_split(children)),
                };
                let (evidence, writer_epoch, fenced_chain) = match evidence {
                    Some(TerminalEvidence::Exact(sealed)) => (
                        custody_seal(Some(&sealed)).map_err(|error| refusal(&error))?.map(Evidence::Exact), None, Bytes::new(),
                    ),
                    Some(TerminalEvidence::FenceBacked { writer_epoch, chain, parked }) => (
                        Some(Evidence::FenceBacked(rtdb_adapter_server::protocol::seal_evidence::fence_backed(parked))),
                        Some(writer_epoch), Bytes::copy_from_slice(&chain),
                    ),
                    None => (None, None, Bytes::new()),
                };
                Ok(proto::TerminalSealed {
                    database_id: request.database_id.clone(), cause: Some(cause), r#final: Some(final_cut),
                    capture_digest: Bytes::copy_from_slice(&sealed.capture_digest), evidence, writer_epoch, fenced_chain,
                })
            }
            Some(TerminalAnswer::Terminal(stands)) => {
                let TerminalCause::Successor(successor) = stands.cause else { return Err(gone(GoneCause::Ended)); };
                let final_cut = cut(stands.expected.position, stands.expected.time_micros);
                Err(Reason::Terminal(proto::refusal::Terminal { successor_database_id: wire(successor), r#final: Some(final_cut) }))
            }
            Some(TerminalAnswer::HeadMoved { position, time_micros }) => {
                Err(Reason::HeadMoved(proto::refusal::HeadMoved { head: Some(cut(position, time_micros)) }))
            }
            Some(TerminalAnswer::NotForkedAt { fork_cut }) => Err(Reason::NotForkedAt(proto::refusal::NotForkedAt {
                fork_cut: fork_cut.map(|at| cut(at.position, at.time_micros)),
            })),
            Some(TerminalAnswer::SplitChildRejected { child, cause }) => {
                use proto::refusal::split_child_rejected::Cause;
                use rtdb_cell::wire::SplitChildRefusal;
                let cause = match cause {
                    SplitChildRefusal::NotReserved => Cause::NotReserved,
                    SplitChildRefusal::WrongCut => Cause::WrongCut,
                    SplitChildRefusal::WrongFilter => Cause::WrongFilter,
                };
                Err(Reason::SplitChildRejected(proto::refusal::SplitChildRejected { child_database_id: wire(child), cause: cause.into() }))
            }
            Some(TerminalAnswer::Ended) => Err(gone(GoneCause::Ended)),
            Some(TerminalAnswer::Gone) => Err(gone(GoneCause::Unspecified)),
            Some(TerminalAnswer::NoDecision) => Err(Reason::NoDecision(Empty {})),
            // The act did not reach the decision: a redirect, a move, a drop, as any act answers them.
            None => match self.answer(&resolved.pool, &resolved.name, Some((resolved.db, &resolved.named)), &acted).await {
                Ok(Err(reason)) => Err(reason),
                Ok(Ok(_)) => Err(unavailable()),
                Err(error) => Err(refusal(&error)),
            },
        }
    }

    /// `rtdb.adapter.v1.suspend`: the database's node suspends it on its suspension register and parks it
    /// ([`rtdb_cell::lifecycle::CellLifecycle::suspend`]).
    async fn suspend(&self, caller: &Caller, request: &proto::SuspendRequest) -> Result<Reply<Done>> {
        let scope = scope_ref(request.scope.as_ref())?;
        let resolved = match self.resolve(caller, &scope.database_id).await? {
            Ok(resolved) => resolved,
            Err(reason) => return Ok(Err(reason)),
        };
        let act = Act::Suspend { name: resolved.name.clone(), scope: ScopeRef { database_id: resolved.db, writer_epoch: scope.writer_epoch }, retry_key: request.retry_key.to_vec() };
        let acted = self.acts.act(&resolved.pool, Some(resolved.db), &act).await?;
        Ok(match acted.suspension {
            Some(SuspensionAnswer::Suspended { suspension }) => Ok(Done::Suspended(suspension_receipt(&suspension, &resolved.pool, self.cell())?)),
            Some(SuspensionAnswer::Refused { refusal }) => Err(suspension_refusal(&refusal, &resolved.pool, self.cell())),
            Some(SuspensionAnswer::Resumed { .. }) => Err(unavailable()),
            None => self.answer(&resolved.pool, &resolved.name, Some((resolved.db, &resolved.named)), &acted).await?.and(Err(unavailable())),
        })
    }

    /// `rtdb.adapter.v1.resume`: the database's node clears its suspension and wakes it under a new writer epoch
    /// ([`rtdb_cell::lifecycle::CellLifecycle::resume`]).
    async fn resume(&self, caller: &Caller, request: &proto::ResumeRequest) -> Result<Reply<Done>> {
        let scope = scope_ref(request.scope.as_ref())?;
        let resolved = match self.resolve(caller, &scope.database_id).await? {
            Ok(resolved) => resolved,
            Err(reason) => return Ok(Err(reason)),
        };
        let act = Act::Resume { name: resolved.name.clone(), scope: ScopeRef { database_id: resolved.db, writer_epoch: scope.writer_epoch }, retry_key: request.retry_key.to_vec() };
        let acted = self.acts.act(&resolved.pool, Some(resolved.db), &act).await?;
        Ok(match acted.suspension {
            Some(SuspensionAnswer::Resumed { resume, successor_epoch }) => Ok(Done::Resumed(resumption_receipt(&resume, successor_epoch, &resolved.pool, self.cell())?)),
            Some(SuspensionAnswer::Refused { refusal }) => Err(suspension_refusal(&refusal, &resolved.pool, self.cell())),
            Some(SuspensionAnswer::Suspended { .. }) => Err(unavailable()),
            None => self.answer(&resolved.pool, &resolved.name, Some((resolved.db, &resolved.named)), &acted).await?.and(Err(unavailable())),
        })
    }

    /// `rtdb.adapter.v1.read_suspension`: the suspension register, read here, waking nothing.
    async fn read_suspension(&self, caller: &Caller, request: &proto::ReadSuspensionRequest) -> Reply<SuspensionRead> {
        let scope = scope_ref(request.scope.as_ref()).map_err(|error| refusal(&error))?;
        let resolved = match self.resolve(caller, &scope.database_id).await {
            Ok(Ok(resolved)) => resolved,
            Ok(Err(reason)) => return Err(reason),
            Err(error) => return Err(refusal(&error)),
        };
        let record = self.registers().suspensions().suspension(self.cell(), resolved.db).await.map_err(|error| refusal(&error))?;
        let record = record.map(|record| record.value);
        let reference = ScopeRef { database_id: resolved.db, writer_epoch: scope.writer_epoch };
        let pool = &resolved.pool;
        let cell = self.cell();
        match &record {
            Some(SuspensionRecord::Suspended { suspension, .. }) if suspension.scope == reference => {
                suspension_receipt(suspension, pool, cell).map(SuspensionRead::Suspended).map_err(|error| refusal(&error))
            }
            Some(record) if reference.writer_epoch <= record.retired_through() => Err(gone(GoneCause::Unspecified)),
            Some(SuspensionRecord::Suspending { scope, .. }) if *scope == reference => Err(unavailable()),
            Some(SuspensionRecord::Suspending { scope, .. }) => {
                Err(suspension_refusal(&SuspensionRefusal::Suspended { scope: *scope, fence: None }, pool, cell))
            }
            Some(SuspensionRecord::Suspended { suspension, .. }) => {
                Err(suspension_refusal(&SuspensionRefusal::Suspended { scope: suspension.scope, fence: Some(suspension.fence) }, pool, cell))
            }
            None | Some(SuspensionRecord::Resuming { .. } | SuspensionRecord::Resumed { .. }) => {
                Ok(SuspensionRead::Running(placed_scope(reference, pool, cell)))
            }
        }
    }

    /// The name, pool and tier an adapter database id names, if the name still binds it; else the `Gone` to answer.
    /// A database of a pool `caller` may not act for is `Forbidden`, whether or not the name still binds it.
    async fn resolve(&self, caller: &Caller, database_id: &[u8]) -> Result<std::result::Result<Resolved, Reason>> {
        let db = Db(uuid::Uuid::from_slice(database_id)
            .map_err(|_| Anomaly::incorrect("rtdb.multi/database-id", "A database id is 16 bytes"))?);
        let Some(named) = self.registers().named_records().named(self.cell(), db).await? else { return Ok(Err(gone(GoneCause::Unspecified))) };
        let name = named.value.name.clone();
        let Some(route) = self.registers().routes().route(self.cell(), &name).await? else { return Ok(Err(gone(GoneCause::Dropped))) };
        if !caller.admits(&route.value.pool) { return Ok(Err(Reason::Forbidden(Empty {}))) }
        let state = self.registers().names().name(&route.value.pool, &name).await?.map(|observed| observed.value);
        if state.as_ref().and_then(NameRecord::serving) != Some(db) {
            return Ok(Err(gone_for(Some((db, &named.value)), state)));
        }
        Ok(Ok(Resolved { db, name, pool: route.value.pool, tier: route.value.tier, named: named.value }))
    }

    /// An act's outcome as the adapter answers it: the database it made, if any, or the refusal. `subject` is the
    /// database the act was about and its `named/` record.
    async fn answer(&self, pool: &Pool, name: &str, subject: Option<(Db, &NamedRecord)>, acted: &Acted) -> Result<Reply<Option<Db>>> {
        Ok(match acted.outcome.outcome()? {
            Outcome::Created { db } => Ok(Some(db)),
            Outcome::Done => Ok(None),
            Outcome::Writing { .. } => Err(unavailable()),
            Outcome::Redirect { writer } => {
                let member = self.acts.writer(pool, writer).await?;
                Err(Reason::Redirect(Redirect {
                    node: member.as_ref().map(|member| member.node.clone()),
                    addr: member.and_then(|member| member.addr),
                }))
            }
            Outcome::Elsewhere { pool } => Err(Reason::Gone(Gone {
                current_scope: None,
                cause: GoneCause::Moved.into(),
                rescope: Some(Rescope { pool: Some(pool.to_string()), database_id: None, surviving_prefix: None }),
            })),
            Outcome::Gone => {
                let state = self.registers().names().name(pool, name).await?.map(|observed| observed.value);
                Err(gone_for(subject, state))
            }
        })
    }

    async fn fork_time(&self, pool: &Pool) -> Result<(i64, i64)> {
        let acted = self.acts.act(pool, None, &Act::ReadForkTime).await?;
        acted.fork_time_micros.ok_or_else(unplanned)
    }

    async fn fork_retry(&self, id: &RetryId) -> Result<Option<Tagged<RetryRecord>>> {
        for _ in 0..4 {
            let observed = self.registers().retries().retry(self.cell(), id).await?;
            let Some(record) = &observed else { return Ok(None); };
            let Some(fork) = &record.value.fork else { return Ok(observed); };
            if fork.expired || self.fork_time(&fork.pool).await?.0.div_euclid(1_000) < record.value.expires_at {
                return Ok(observed);
            }
            let timer = RetryTimer { cell: self.cell().clone(), at: record.value.expires_at, id: id.clone() };
            self.registers().retries().expire_retry(&timer, observed).await?;
        }
        Err(Anomaly::new(AnomalyCategory::Unavailable, "rtdb.multi/retry-contended", "The fork decision kept changing"))
    }

    async fn replay_fork(&self, timer: &RetryTimer, observed: Option<Tagged<RetryRecord>>) -> Result<bool> {
        if let Some(record) = observed.as_ref()
            && record.value.expires_at == timer.at
            && let Some(fork) = record.value.fork.as_ref()
            && !fork.expired
            && self.fork_time(&fork.pool).await?.0.div_euclid(1_000) < timer.at
        {
            return Ok(false);
        }
        self.registers().retries().expire_retry(timer, observed).await
    }

    /// Fires every due retry timer of the cell: the record, then the timer. Answers how many expired.
    pub async fn expire_due(&self, now: Millis) -> Result<usize> {
        let mut expired = 0;
        for prefix in 0..=u8::MAX {
            for timer in self.registers().retries().due_retries(self.cell(), prefix, now, 1_000).await? {
                let observed = self.registers().retries().retry(self.cell(), &timer.id).await?;
                expired += usize::from(self.replay_fork(&timer, observed).await?);
            }
        }
        Ok(expired)
    }

    /// Fires due retry timers every `every` until cancelled.
    pub async fn run_expiry(self: Arc<Self>, every: Duration, cancellation: CancellationToken) {
        loop {
            tokio::select! {
                () = cancellation.cancelled() => return,
                () = tokio::time::sleep(every) => {}
            }
            if let Err(error) = self.expire_due(self.clock.unix_millis()).await {
                tracing::warn!(target: "rtdb_multi::lifecycle", code = %error.code, "Retry records did not expire; the next pass tries again");
            }
        }
    }
}

#[async_trait::async_trait]
impl LifecycleBackend for ControlLifecycle {
    async fn create(&self, request: proto::CreateRequest) -> Reply<proto::Created> {
        match self.api.serve(&self.caller, &self.principal, Request::Create(request)).await? {
            Done::Created(created) => Ok(created),
            _ => Err(unavailable()),
        }
    }

    async fn drop_database(&self, request: proto::DropRequest) -> Reply<proto::Dropped> {
        match self.api.serve(&self.caller, &self.principal, Request::Drop(request)).await? {
            Done::Dropped(dropped) => Ok(dropped),
            _ => Err(unavailable()),
        }
    }

    async fn fork(&self, request: proto::ForkRequest) -> Reply<proto::Forked> {
        match self.api.serve(&self.caller, &self.principal, Request::Fork(request)).await? {
            Done::Forked(forked) => Ok(forked),
            _ => Err(unavailable()),
        }
    }

    async fn attach(&self, request: proto::AttachRequest) -> Reply<proto::Created> {
        match self.api.serve(&self.caller, &self.principal, Request::Attach(request)).await? {
            Done::Created(created) => Ok(created),
            _ => Err(unavailable()),
        }
    }

    async fn restore(&self, request: proto::RestoreRequest) -> Reply<proto::RestoreDone> {
        match self.api.serve(&self.caller, &self.principal, Request::Restore(request)).await? {
            Done::Restored(done) => Ok(done),
            _ => Err(unavailable()),
        }
    }

    async fn bind_source(&self, request: proto::BindSourceRequest) -> Reply<proto::SourceBound> {
        match self.api.serve(&self.caller, &self.principal, Request::BindSource(request)).await? {
            Done::SourceBound(bound) => Ok(bound),
            _ => Err(unavailable()),
        }
    }

    async fn edit_deadline(&self, request: proto::EditDeadlineRequest) -> Reply<proto::DeadlineEdited> {
        match self.api.serve(&self.caller, &self.principal, Request::EditDeadline(request)).await? {
            Done::DeadlineEdited(edited) => Ok(edited),
            _ => Err(unavailable()),
        }
    }

    async fn unbind_source(&self, request: proto::UnbindSourceRequest) -> Reply<proto::SourceUnbound> {
        match self.api.serve(&self.caller, &self.principal, Request::UnbindSource(request)).await? {
            Done::SourceUnbound(unbound) => Ok(unbound),
            _ => Err(unavailable()),
        }
    }

    async fn seal_terminal(&self, request: proto::SealTerminalRequest) -> Reply<proto::TerminalSealed> {
        match self.api.serve(&self.caller, &self.principal, Request::SealTerminal(request)).await? {
            Done::TerminalSealed(sealed) => Ok(sealed),
            _ => Err(unavailable()),
        }
    }

    async fn suspend(&self, request: proto::SuspendRequest) -> Reply<proto::SuspensionReceipt> {
        match self.api.serve(&self.caller, &self.principal, Request::Suspend(request)).await? {
            Done::Suspended(receipt) => Ok(receipt),
            _ => Err(unavailable()),
        }
    }

    async fn read_suspension(&self, request: proto::ReadSuspensionRequest) -> Reply<SuspensionRead> {
        match self.api.serve(&self.caller, &self.principal, Request::ReadSuspension(request)).await? {
            Done::SuspensionRead(read) => Ok(read),
            _ => Err(unavailable()),
        }
    }

    async fn resume(&self, request: proto::ResumeRequest) -> Reply<proto::ResumptionReceipt> {
        match self.api.serve(&self.caller, &self.principal, Request::Resume(request)).await? {
            Done::Resumed(receipt) => Ok(receipt),
            _ => Err(unavailable()),
        }
    }
}

/// The node's end: a `LifecycleBackend` for one authenticated principal that forwards each request to the control
/// process at `control` as `peer::Request::Lifecycle`. A Flight router serves the lifecycle verbs with
/// `rtdb_adapter_server::protocol::lifecycle_exchange(relay.bind(principal), first, requests)`.
#[derive(Clone)]
pub struct LifecycleRelay {
    dialer: Dialer,
    control: String,
}

/// A [`LifecycleRelay`] bound to one principal.
pub struct BoundRelay {
    relay: LifecycleRelay,
    principal: String,
}

impl LifecycleRelay {
    pub fn new(dialer: Dialer, control: impl Into<String>) -> Self { Self { dialer, control: control.into() } }

    pub fn bind(&self, principal: impl Into<String>) -> BoundRelay { BoundRelay { relay: self.clone(), principal: principal.into() } }
}

impl std::fmt::Debug for LifecycleRelay {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter.debug_struct("LifecycleRelay").field("control", &self.control).finish_non_exhaustive()
    }
}

/// The node's Flight route for the lifecycle verbs: each call is relayed under the authenticated principal's user id.
impl rtdb_adapter_server::AdapterLifecycleRoute for LifecycleRelay {
    fn bind(&self, principal: &rtdb_session::auth::Principal) -> Option<Box<dyn LifecycleBackend>> {
        let user = principal.user_id().filter(|user| !user.is_empty())?;
        Some(Box::new(LifecycleRelay::bind(self, user)))
    }
}

impl LifecycleRelay {
    /// One `verb` call to the control process for `principal`, `request` encoded.
    async fn relay(&self, principal: &str, verb: Verb, request: &[u8]) -> Reply<Done> {
        let call = LifecycleCall { principal: principal.to_owned(), verb, request: hex(request) };
        match self.dialer.request(&self.control, &peer::Request::Lifecycle(call)).await {
            Ok((Answer::Lifecycle(reply), _, answered)) if answered.scope.is_control() => {
                unhex(&reply).and_then(|bytes| decode_reply(verb, &bytes)).unwrap_or_else(|| Err(unavailable()))
            }
            Ok((Answer::Refused { code, .. }, _, _)) => {
                tracing::debug!(target: "rtdb_multi::lifecycle", %code, "The control process refused a lifecycle call");
                Err(unavailable())
            }
            _ => Err(unavailable()),
        }
    }
}

impl BoundRelay {
    async fn call(&self, request: Request) -> Reply<Done> {
        self.relay.relay(&self.principal, request.verb(), &request.encode()).await
    }
}

/// The node's end of `rtdb.admin.v1` CreateDeployment and DeleteDeployment, which the host's
/// `DeploymentAdminAuthority` or the caller's workload grant admitted: relayed to the control process, which keys
/// them under [`ADMIN_PRINCIPAL`].
#[async_trait::async_trait]
impl rtdb_native_api::deployment::DeploymentLifecycle for LifecycleRelay {
    async fn create_deployment(&self, request: admin::CreateDeploymentRequest) -> Result<admin::Deployment> {
        match self.relay(ADMIN_PRINCIPAL, Verb::CreateDeployment, &request.encode_to_vec()).await {
            Ok(Done::Created(created)) => deployment(request, created),
            Ok(_) => Err(admin_refusal(&unavailable())),
            Err(reason) => Err(admin_refusal(&reason)),
        }
    }

    async fn delete_deployment(&self, request: admin::DeleteDeploymentRequest) -> Result<admin::ErasureProof> {
        match self.relay(ADMIN_PRINCIPAL, Verb::DeleteDeployment, &request.encode_to_vec()).await {
            Ok(Done::Dropped(dropped)) => Ok(erasure_proof(request.deployment, &dropped)),
            Ok(_) => Err(admin_refusal(&unavailable())),
            Err(reason) => Err(admin_refusal(&reason)),
        }
    }
}

/// The `Deployment` a create answers: the database it created, which is the request's id when it named one.
fn deployment(request: admin::CreateDeploymentRequest, created: proto::Created) -> Result<admin::Deployment> {
    if request.database_id.as_deref().is_some_and(|id| id != created.database_id.as_ref()) {
        return Err(Anomaly::fault("rtdb.multi/database-id", "The control process created another database than the id asked"));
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
        Reason::Unsupported(unsupported) => Anomaly::incorrect(unsupported.feature.clone(), format!("The control process refused {}", unsupported.feature)),
        _ => Anomaly::new(AnomalyCategory::Unavailable, "rtdb.multi/admin-unavailable", "The control process did not decide the request; retry"),
    }
}

#[async_trait::async_trait]
impl LifecycleBackend for BoundRelay {
    async fn create(&self, request: proto::CreateRequest) -> Reply<proto::Created> {
        match self.call(Request::Create(request)).await? { Done::Created(created) => Ok(created), _ => Err(unavailable()) }
    }

    async fn drop_database(&self, request: proto::DropRequest) -> Reply<proto::Dropped> {
        match self.call(Request::Drop(request)).await? { Done::Dropped(dropped) => Ok(dropped), _ => Err(unavailable()) }
    }

    async fn fork(&self, request: proto::ForkRequest) -> Reply<proto::Forked> {
        match self.call(Request::Fork(request)).await? { Done::Forked(forked) => Ok(forked), _ => Err(unavailable()) }
    }

    async fn attach(&self, request: proto::AttachRequest) -> Reply<proto::Created> {
        match self.call(Request::Attach(request)).await? {
            Done::Created(created) => Ok(created),
            _ => Err(unavailable()),
        }
    }

    async fn restore(&self, request: proto::RestoreRequest) -> Reply<proto::RestoreDone> {
        match self.call(Request::Restore(request)).await? { Done::Restored(done) => Ok(done), _ => Err(unavailable()) }
    }

    async fn bind_source(&self, request: proto::BindSourceRequest) -> Reply<proto::SourceBound> {
        match self.call(Request::BindSource(request)).await? { Done::SourceBound(bound) => Ok(bound), _ => Err(unavailable()) }
    }

    async fn edit_deadline(&self, request: proto::EditDeadlineRequest) -> Reply<proto::DeadlineEdited> {
        match self.call(Request::EditDeadline(request)).await? { Done::DeadlineEdited(edited) => Ok(edited), _ => Err(unavailable()) }
    }

    async fn unbind_source(&self, request: proto::UnbindSourceRequest) -> Reply<proto::SourceUnbound> {
        match self.call(Request::UnbindSource(request)).await? { Done::SourceUnbound(unbound) => Ok(unbound), _ => Err(unavailable()) }
    }

    async fn seal_terminal(&self, request: proto::SealTerminalRequest) -> Reply<proto::TerminalSealed> {
        match self.call(Request::SealTerminal(request)).await? { Done::TerminalSealed(sealed) => Ok(sealed), _ => Err(unavailable()) }
    }

    async fn suspend(&self, request: proto::SuspendRequest) -> Reply<proto::SuspensionReceipt> {
        match self.call(Request::Suspend(request)).await? { Done::Suspended(receipt) => Ok(receipt), _ => Err(unavailable()) }
    }

    async fn read_suspension(&self, request: proto::ReadSuspensionRequest) -> Reply<SuspensionRead> {
        match self.call(Request::ReadSuspension(request)).await? { Done::SuspensionRead(read) => Ok(read), _ => Err(unavailable()) }
    }

    async fn resume(&self, request: proto::ResumeRequest) -> Reply<proto::ResumptionReceipt> {
        match self.call(Request::Resume(request)).await? { Done::Resumed(receipt) => Ok(receipt), _ => Err(unavailable()) }
    }
}

/// Records the hint `named/<cell>/<db> = name`, only once `name/<pool>/<name>` binds `db`: a name that does not bind
/// it writes nothing. A record naming another name is stale (the database was never bound there) and is repaired.
pub(crate) async fn name_database(registers: &Registers, cell: &Cell, pool: &Pool, db: Db, name: &str) -> Result<()> {
    if registers.names().name(pool, name).await?.and_then(|observed| observed.value.serving()) != Some(db) {
        tracing::debug!(target: "rtdb_multi::lifecycle", %db, name, "The name does not bind the database; named/ is not written");
        return Ok(());
    }
    for _ in 0..4 {
        let observed = registers.named_records().named(cell, db).await?;
        if observed.as_ref().is_some_and(|observed| observed.value.name == name) { return Ok(()); }
        let mut record = observed.as_ref().map_or_else(|| NamedRecord::new(name), |record| record.value.clone());
        record.name = name.to_owned();
        if let Put::Applied(_) = registers.named_records().put_named(cell, db, observed.as_ref().map(|observed| &observed.tag), &record).await? {
            return Ok(());
        }
    }
    Err(Anomaly::new(AnomalyCategory::Unavailable, "rtdb.multi/named", format!("{db}'s named record kept changing; retry")))
}

pub(crate) async fn drop_named(registers: &Registers, acts: &dyn Acts, pool: &Pool, name: &str) -> Result<Outcome> {
    let state = registers.names().name(pool, name).await?.map(|observed| observed.value);
    acts.act(pool, state.as_ref().and_then(NameRecord::serving), &Act::Drop { name: name.to_owned() }).await?.outcome.outcome()
}

/// The operator's evidence for a declared loss, as an admin request carries it (see [`Act::DeclareLost`]).
#[derive(Clone, Debug)]
pub struct LossClaim {
    pub keepers: Vec<String>,
    pub terminated: Vec<String>,
    pub statement: String,
    pub confirmed: bool,
}

/// A declared loss of the database `name` binds in `pool`, driven by the control process, which alone writes `named/`:
/// 1. the node makes `D′` and answers the prefix it shares with `D` (`LossStep::Prepare`), deciding nothing;
/// 2. `D`'s `named/` record keeps the loss `Pending`, and `D′`'s names `D` as the database it succeeds;
/// 3. the node seals `D` lost to `D′` and moves the name (`LossStep::Seal`);
/// 4. the loss is `Decided`, and `D`'s kept fork decision moves to `D′`, which its drop then deletes.
///
/// A crash anywhere leaves a record a reader answers correctly ([`gone_for`]), and the declaration retried completes
/// it: a `Pending` loss is prepared and sealed again with the same `D′`, which both steps repeat, and a name already on
/// `D′` finds `D` through `D′`'s record. A loss the seal refuses (`NOT_LOST`, or a `D′` ended first) is forgotten.
pub(crate) async fn declare_loss(registers: &Registers, cell: &Cell, acts: &dyn Acts, pool: &Pool, name: &str, claim: &LossClaim) -> Result<(Outcome, Option<ServingScope>)> {
    let act = |successor: Db, step: LossStep| Act::DeclareLost {
        name: name.to_owned(), keepers: claim.keepers.clone(), terminated: claim.terminated.clone(),
        statement: claim.statement.clone(), confirmed: claim.confirmed, successor, step,
    };
    let Some(db) = registers.names().name(pool, name).await?.and_then(|observed| observed.value.serving()) else {
        let acted = acts.act(pool, None, &act(Db(uuid::Uuid::new_v4()), LossStep::Prepare)).await?;
        return Ok((acted.outcome.outcome()?, acted.scope));
    };
    if let Some(lost) = registers.named_records().named(cell, db).await?.and_then(|observed| observed.value.succeeds)
        && registers.named_records().named(cell, lost).await?.and_then(|observed| observed.value.loss)
            .is_some_and(|loss| loss.successor == db && loss.stage == LossStage::Pending)
    {
        let acted = acts.act(pool, Some(db), &Act::ReadServingScope { name: name.to_owned(), db }).await?;
        let scope = acted.require_scope(db)?.clone();
        decide_loss(registers, cell, lost, name).await?;
        return Ok((Outcome::Created { db }, Some(scope)));
    }
    let pending = registers.named_records().named(cell, db).await?.and_then(|observed| observed.value.loss).filter(|loss| loss.stage == LossStage::Pending);
    let successor = pending.map_or_else(|| Db(uuid::Uuid::new_v4()), |loss| loss.successor);
    let prepared = acts.act(pool, Some(db), &act(successor, LossStep::Prepare)).await?;
    match prepared.outcome.outcome()? {
        Outcome::Created { db: made } if made == successor => {}
        other => return Ok((other, None)),
    }
    let surviving = prepared.surviving
        .ok_or_else(|| Anomaly::fault("rtdb.multi/loss-prefix", "A prepared loss answered no surviving prefix"))?;
    let loss = LossRecord { successor, surviving, stage: LossStage::Pending };
    update_named(registers, cell, db, name, |record| record.loss = Some(loss)).await?;
    let access = registers.named_records().named(cell, db).await?.and_then(|named| named.value.provisioned)
        .map(|mut provisioned| {
            provisioned.is_fork = false;
            provisioned
        });
    update_named(registers, cell, successor, name, |record| {
        record.succeeds = Some(db);
        record.provisioned.clone_from(&access);
    }).await?;
    let scope = match acts.act(pool, Some(db), &act(successor, LossStep::Seal)).await {
        Ok(acted) => match acted.outcome.outcome()? {
            Outcome::Created { db: sealed } if sealed == successor => acted.require_scope(successor)?.clone(),
            other => return Ok((other, None)),
        },
        // The node ended `D′` and armed its disposal; nothing names it once its record goes.
        Err(error) if error.code == NOT_LOST || error.code == LOSS_SUCCESSOR_ENDED => {
            update_named(registers, cell, db, name, |record| record.loss = None).await?;
            registers.named_records().forget_named(cell, successor).await?;
            return Err(error);
        }
        Err(error) => return Err(error),
    };
    decide_loss(registers, cell, db, name).await?;
    Ok((Outcome::Created { db: successor }, Some(scope)))
}

/// Step 4 of [`declare_loss`]: the loss is `Decided`.
async fn decide_loss(registers: &Registers, cell: &Cell, lost: Db, name: &str) -> Result<()> {
    let Some(record) = registers.named_records().named(cell, lost).await?.map(|observed| observed.value) else { return Ok(()) };
    let Some(loss) = record.loss else { return Ok(()) };
    update_named(registers, cell, lost, name, |record| record.loss = Some(LossRecord { stage: LossStage::Decided, ..loss })).await
}

/// Applies `change` to `db`'s `named/` record, created for `name` when absent, by compare-and-set.
async fn update_named(registers: &Registers, cell: &Cell, db: Db, name: &str, change: impl Fn(&mut NamedRecord)) -> Result<()> {
    for _ in 0..4 {
        let observed = registers.named_records().named(cell, db).await?;
        let mut record = observed.as_ref().map_or_else(|| NamedRecord::new(name), |observed| observed.value.clone());
        change(&mut record);
        if observed.as_ref().is_some_and(|observed| observed.value == record) { return Ok(()); }
        if let Put::Applied(_) = registers.named_records().put_named(cell, db, observed.as_ref().map(|observed| &observed.tag), &record).await? {
            return Ok(());
        }
    }
    Err(Anomaly::new(AnomalyCategory::Unavailable, "rtdb.multi/named", format!("{db}'s named record kept changing; retry")))
}

/// The `Gone` for a database the name no longer binds, or that ended while the name binds it: `LOST` to the successor
/// and the surviving prefix of a declared loss its `named/` record keeps, once the loss is `Decided`, or while
/// `Pending` when the name binds the successor (only the seal moves it there) or the ended database itself (only the
/// seal ends a database the name still binds); then, read from `state`, the authoritative `name/<pool>/<name>`,
/// `REBOUND` to any other database the name binds, `MOVED` to the pool a moved name names, else `DROPPED`.
pub(crate) fn gone_for(subject: Option<(Db, &NamedRecord)>, state: Option<NameRecord>) -> Reason {
    let rescoped = |cause: GoneCause, pool: Option<String>, db: Option<Db>| Reason::Gone(Gone {
        current_scope: None,
        cause: cause.into(),
        rescope: Some(Rescope { pool, database_id: db.map(wire), surviving_prefix: None }),
    });
    let bound = state.as_ref().and_then(NameRecord::serving);
    match (subject, state) {
        (Some((db, NamedRecord { loss: Some(loss), .. })), _)
            if loss.stage == LossStage::Decided || bound == Some(loss.successor) || bound == Some(db) => Reason::Gone(Gone {
            current_scope: None,
            cause: GoneCause::Lost.into(),
            rescope: Some(Rescope {
                pool: None,
                database_id: Some(wire(loss.successor)),
                surviving_prefix: Some(proto::Cut {
                    database_id: wire(db),
                    position: loss.surviving.position,
                    time_micros: loss.surviving.time_micros,
                }),
            }),
        }),
        (Some((db, _)), Some(NameRecord::Bound { db: other, .. })) if other != db => rescoped(GoneCause::Rebound, None, Some(other)),
        (_, Some(NameRecord::Moved { pool })) => rescoped(GoneCause::Moved, Some(pool.to_string()), None),
        _ => gone(GoneCause::Dropped),
    }
}

/// The adapter refusal for an anomaly a lifecycle request raised.
pub fn refusal(error: &Anomaly) -> Reason {
    if error.code == RETRY_KEY_REUSED { return Reason::KeyConflict(Empty {}); }
    // A node's refusal reaches the control process by its code alone.
    if error.code == "rtdb.multi/fork-evidence" {
        return Reason::Unsupported(Unsupported { feature: error.code.to_string() });
    }
    if error.code == CLAIMED_ID_TAKEN { return Reason::Forbidden(Empty {}); }
    if let Some(reason) = anomaly_refusal(error) { return reason; }
    if error.code == "rtdb/name-taken" {
        let name = error.context.get("name").and_then(|name| name.as_str()).unwrap_or_default().to_owned();
        return Reason::NameTaken(NameTaken { name });
    }
    match error.category {
        AnomalyCategory::Forbidden => Reason::Forbidden(Empty {}),
        AnomalyCategory::Incorrect => Reason::Unsupported(Unsupported { feature: error.code.to_string() }),
        _ => unavailable(),
    }
}

/// Whether a reply decides the request, so its retry record keeps it.
fn decided(reply: &Reply<Done>) -> bool {
    !matches!(reply, Err(Reason::Unavailable(_) | Reason::Overloaded(_) | Reason::Redirect(_) | Reason::NotWriter(_)
        | Reason::Suspended(_) | Reason::WriterQuarantined(_) | Reason::SealUnavailable(_)))
}

fn fork_never_admitted() -> Reason { Reason::ForkNeverAdmitted(Empty {}) }

fn granted(principals: &[String]) -> Result<TenantAccess> {
    if principals.len() > 64 || principals.iter().any(|id| id.is_empty() || id.len() > 256 || id.chars().any(char::is_control) || id == "*") {
        return Err(Anomaly::incorrect("rtdb.multi/provisioning-grants", "Provisioning grants name up to 64 exact principal IDs"));
    }
    Ok(TenantAccess::Granted { principals: principals.iter().cloned().collect() })
}

fn fork_filter(request: &proto::ForkRequest) -> Result<Option<rtdb_types::lineage::ForkFilter>> {
    use proto::fork_request::Filter;
    use rtdb_types::lineage::ForkFilter;
    request.filter.as_ref().map(|filter| {
        let selection = match filter {
            Filter::KeyPrefix(prefix) => ForkFilter::Prefix(prefix.to_vec()),
            Filter::KeyRange(range) => ForkFilter::Range { start: range.start.to_vec(), end: range.end.as_ref().map(|end| end.to_vec()) },
        };
        selection.check()?;
        Ok(selection)
    }).transpose()
}

fn fork_evidence<'a>(cut: Option<&'a proto::Cut>, evidence: Option<&proto::SealEvidence>) -> Result<(&'a proto::Cut, Vec<u8>)> {
    use rtdb_adapter_server::protocol::seal_evidence;
    let invalid = || Anomaly::incorrect("rtdb.multi/fork-evidence", "A fork requires an exact parent cut and an Exact seal with inline genesis");
    let cut = cut.filter(|cut| cut.position > 0 && cut.time_micros.is_some()).ok_or_else(invalid)?;
    let evidence = evidence.filter(|evidence| evidence.kind == proto::SealKind::Exact as i32).ok_or_else(invalid)?;
    let (genesis, seal) = seal_evidence::decode(evidence, None).map_err(|_| invalid())?;
    let seal = seal.ok_or_else(invalid)?;
    let verified = seal_evidence::verify(&genesis, &seal).map_err(|_| invalid())?;
    if !verified.holds(logkeeper_contract::Lsn(cut.position)) { return Err(invalid()); }
    let bytes = rtdb_types::writer_seal::WriterSeal { genesis, seal: Some(seal) }.bytes().ok_or_else(invalid)?;
    Ok((cut, bytes))
}

fn unavailable() -> Reason { Reason::Unavailable(Empty {}) }

fn terminal_split(children: &[(Db, rtdb_types::lineage::ForkFilter)]) -> proto::TerminalSplit {
    proto::TerminalSplit {
        children: children.iter().map(|(db, filter)| proto::SplitChild {
            database_id: wire(*db), filter: Some(proto::split_child::Filter::from(filter)),
        }).collect(),
    }
}

fn terminal_decision(request: &proto::SealTerminalRequest) -> Result<TerminalDecision> {
    use proto::seal_terminal_request::Cause;
    use rtdb_types::lineage::ForkFilter;

    let incorrect = |message: &str| Anomaly::incorrect("rtdb.multi/seal-terminal", message.to_owned());
    let expected = request.expected_head.as_ref().filter(|cut| cut.database_id == request.database_id)
        .ok_or_else(|| incorrect("A terminal seal names the expected head of the same database"))?;
    let capture_digest = <[u8; 32]>::try_from(request.capture_digest.as_ref()).map_err(|_| incorrect("A capture digest is 32 bytes"))?;
    let cause = match &request.cause {
        Some(Cause::SuccessorDatabaseId(successor)) => {
            let successor = chosen_id(successor)?;
            if wire(successor) == request.database_id { return Err(incorrect("A successor is a distinct database")); }
            TerminalCause::Successor(successor)
        }
        Some(Cause::Split(split)) => {
            if expected.position == 0 || expected.time_micros.is_none()
                || !(1..=logkeeper_contract::MAX_SPLIT_SUCCESSORS).contains(&split.children.len())
            {
                return Err(incorrect("A split requires a positive timed cut and a bounded list of children"));
            }
            let mut ids = std::collections::BTreeSet::new();
            let children = split.children.iter().map(|child| {
                let db = chosen_id(&child.database_id)?;
                if child.database_id == request.database_id || !ids.insert(db) {
                    return Err(incorrect("The split children must be distinct from the parent and from one another"));
                }
                let filter = child.filter.as_ref().map(ForkFilter::from).ok_or_else(|| incorrect("A split child requires a filter"))?;
                if filter.split_bytes()?.len() > logkeeper_contract::MAX_SPLIT_FILTER_BYTES {
                    return Err(incorrect("A split child's filter exceeds the Logkeeper bound"));
                }
                Ok((db, filter))
            }).collect::<Result<Vec<_>>>()?;
            TerminalCause::Split { children }
        }
        None => return Err(incorrect("A terminal seal requires a cause")),
    };
    Ok(TerminalDecision { cause, expected: TerminalCut { position: expected.position, time_micros: expected.time_micros }, capture_digest })
}

fn unplanned() -> Anomaly { Anomaly::fault("rtdb.multi/unplanned", "A create or fork reached its act with no planned database") }

fn fresh() -> Db { Db(uuid::Uuid::new_v4()) }

/// How a request that makes a database chooses its id.
#[derive(Clone, Copy, Debug)]
enum Planning {
    /// A new random id, and another if the planned database ended before its name bound.
    Fresh,
    /// The caller's id, never replaced.
    Chosen(Db),
}

impl Planning {
    fn db(self) -> Db {
        match self {
            Planning::Fresh => fresh(),
            Planning::Chosen(db) => db,
        }
    }
}

/// An admin create's database id: 16 nonzero bytes.
fn chosen_id(bytes: &[u8]) -> Result<Db> {
    uuid::Uuid::from_slice(bytes).ok().filter(|id| !id.is_nil()).map(Db)
        .ok_or_else(|| Anomaly::incorrect("rtdb.multi/database-id", "A deployment's database id is 16 nonzero bytes"))
}

/// An admin verb's retry key: the SHA-256 of what it is derived from, under the verb's own domain.
fn admin_key(kind: &[u8], from: &[u8]) -> Bytes {
    let mut hash = Sha256::new();
    hash.update(b"rtdb.admin.v1.retry-key\0");
    hash.update(kind);
    hash.update(b"\0");
    hash.update(from);
    Bytes::copy_from_slice(&hash.finalize())
}

fn wire(db: Db) -> Bytes { Bytes::copy_from_slice(db.0.as_bytes()) }

fn placed_ref(scope: Option<&proto::ServingScope>) -> Option<&proto::ScopeRef> {
    scope.filter(|scope| !scope.pool.is_empty() && !scope.cell.is_empty())
        .and_then(|scope| scope.r#ref.as_ref())
        .filter(|reference| reference.database_id.len() == 16)
}

fn require_wire_scope(scope: Option<&proto::ServingScope>, database: &[u8]) -> Option<()> {
    placed_ref(scope).filter(|reference| reference.database_id.as_ref() == database).map(|_| ())
}

fn placed_scope(reference: ScopeRef, pool: &Pool, cell: &Cell) -> proto::ServingScope {
    proto::ServingScope::placed(
        proto::ScopeRef { database_id: wire(reference.database_id), writer_epoch: reference.writer_epoch },
        pool.as_str(), cell.as_str(),
    )
}

fn scope_proto(scope: &ServingScope) -> proto::ServingScope {
    placed_scope(scope.r#ref, &scope.pool, &scope.cell)
}

/// A `SourceSpec` as the writer folds it: the kind, its settings, and its credential's key-home name, never a secret.
fn declaration(spec: &proto::SourceSpec) -> Result<SourceDeclaration> {
    if spec.kind.is_empty() {
        return Err(Anomaly::incorrect("rtdb.multi/source-spec", "A source names its kind"));
    }
    Ok(SourceDeclaration { kind: spec.kind.clone(), settings: spec.settings.to_vec(), credential: rtdb_types::source::CredentialRef::new(spec.credential.clone())? })
}

/// An explicit `SourceCursor` as the fold holds it.
fn source_cursor(cursor: &proto::SourceCursor) -> Result<rtdb_types::source::SourceCursor> {
    use proto::source_cursor::Position;
    use rtdb_types::source::{PgPosition, SourceCursor};
    Ok(match cursor.position.as_ref().ok_or_else(|| Anomaly::incorrect("rtdb.multi/source-cursor", "An explicit cursor names a position"))? {
        Position::PgSnapshot(at) => SourceCursor::Pg(PgPosition::Snapshot { lsn: at.lsn, batch_seq: at.batch_seq }),
        Position::PgStream(at) => SourceCursor::Pg(PgPosition::Stream { lsn: at.lsn }),
        Position::Partitions(partitions) => SourceCursor::Partitions(partitions.next.iter().map(|(partition, next)| (*partition, *next)).collect()),
    })
}

/// The key a source command's writer appends it under: the request's retry record's, so two principals' keys never
/// meet in the writer's receipts.
fn writer_key(id: &RetryId) -> Vec<u8> { format!("{}.{}", id.principal, id.key).into_bytes() }

/// A window in whole seconds, as the act carries it.
fn window_secs(micros: Option<u64>) -> Result<Option<u64>> {
    match micros {
        Some(micros) if micros == 0 || micros % 1_000_000 != 0 => Err(Anomaly::incorrect(
            "rtdb.multi/history-window", format!("A history window is a positive whole number of seconds; {micros} µs was asked"),
        )),
        Some(micros) => Ok(Some(micros / 1_000_000)),
        None => Ok(None),
    }
}

fn hex(bytes: &[u8]) -> String { bytes.iter().map(|byte| format!("{byte:02x}")).collect() }

/// An act's exact seal as a custody reply carries it, its genesis inlined so that it verifies alone.
fn custody_seal(sealed: Option<&[u8]>) -> Result<Option<proto::SealEvidence>> {
    let Some(sealed) = sealed else { return Ok(None) };
    let seal = rtdb_types::writer_seal::WriterSeal::decode(sealed)
        .ok_or_else(|| Anomaly::fault("rtdb.multi/custody-seal", "A node's exact seal does not decode"))?;
    Ok(Some(rtdb_adapter_server::protocol::seal_evidence::seal_evidence(&seal.genesis, seal.seal.as_ref(), proto::SealKind::Exact)))
}

fn restore_cut_anchor(position: u64, exact: Option<&rtdb_types::applied_cut::RestoredCutSeal>) -> Result<Option<proto::ReadCutEvidence>> {
    use proto::read_cut_evidence::{Anchor, Record};
    if position == 0 {
        return Ok(Some(proto::ReadCutEvidence { anchor: Some(Anchor::Genesis(Empty {})), sealed: None }));
    }
    exact.map(|exact| Ok(proto::ReadCutEvidence {
        anchor: Some(Anchor::Record(Record { frame_digest: Bytes::copy_from_slice(&exact.frame_digest) })),
        sealed: custody_seal(Some(&exact.sealed))?,
    })).transpose()
}

/// The scope of a lifecycle request: a 16-byte database id and its writer epoch.
fn scope_ref(scope: Option<&proto::ScopeRef>) -> Result<&proto::ScopeRef> {
    scope.filter(|scope| scope.database_id.len() == 16 && scope.writer_epoch > 0)
        .ok_or_else(|| Anomaly::incorrect("rtdb.multi/serving-scope", "A scoped request names its database and writer epoch"))
}

fn suspended_cut(db: Db, cut: &TerminalCut) -> proto::Cut {
    proto::Cut { database_id: wire(db), position: cut.position, time_micros: cut.time_micros }
}

/// The receipt a suspension's every answer carries: its scope and key, its fence cut with the frame digest there (the
/// genesis anchor at position zero), and the exact seal of the fence kept with it.
pub(crate) fn suspension_receipt(suspension: &Suspension, pool: &Pool, cell: &Cell) -> Result<proto::SuspensionReceipt> {
    use proto::read_cut_evidence::{Anchor, Record};
    let sealed = custody_seal(suspension.sealed.as_deref())?;
    let anchor = match (suspension.fence.position, suspension.frame_digest) {
        (0, _) => Some(Anchor::Genesis(Empty {})),
        (_, Some(digest)) => Some(Anchor::Record(Record { frame_digest: Bytes::copy_from_slice(&digest) })),
        (_, None) => None,
    };
    Ok(proto::SuspensionReceipt {
        scope: Some(placed_scope(suspension.scope, pool, cell)),
        retry_key: Bytes::copy_from_slice(&suspension.retry_key),
        fence_cut: Some(suspended_cut(suspension.scope.database_id, &suspension.fence)),
        cut_evidence: anchor.map(|anchor| proto::ReadCutEvidence { anchor: Some(anchor), sealed: sealed.clone() }),
        sealed,
    })
}

pub(crate) fn resumption_receipt(resume: &Resume, successor_epoch: u64, pool: &Pool, cell: &Cell) -> Result<proto::ResumptionReceipt> {
    let db = resume.suspension.scope.database_id;
    Ok(proto::ResumptionReceipt {
        suspension: Some(suspension_receipt(&resume.suspension, pool, cell)?),
        successor: Some(placed_scope(ScopeRef { database_id: db, writer_epoch: successor_epoch }, pool, cell)),
        retry_key: Bytes::copy_from_slice(&resume.retry_key),
        resumed_cut: Some(suspended_cut(db, &resume.resumed)),
        sealed: custody_seal(resume.sealed.as_deref())?,
    })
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
    }
}

fn unhex(text: &str) -> Option<Vec<u8>> {
    if !text.len().is_multiple_of(2) { return None; }
    (0..text.len()).step_by(2).map(|at| u8::from_str_radix(text.get(at..at + 2)?, 16).ok()).collect()
}

fn not_hex() -> Anomaly { Anomaly::incorrect("rtdb.multi/lifecycle-request", "A lifecycle call's request is not hex") }

#[cfg(test)]
mod tests {
    use super::*;
    use rtdb_store::directory::registers::named::SurvivingCut;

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
                exact: Some(proto::ReadCutEvidence { anchor: Some(proto::read_cut_evidence::Anchor::Genesis(Empty {})), sealed: None }),
            }),
            ..Default::default()
        }));
        assert!(decode_reply(Verb::Restore, &encode_reply(Verb::Restore, &legacy)).is_none());
    }

    #[test]
    fn a_create_or_fork_retry_receipt_without_a_serving_scope_is_refused() {
        let database_id = Bytes::from_static(&[1; 16]);
        let created = Ok(Done::Created(proto::Created { database_id: database_id.clone(), history_id: database_id.clone(), scope: None }));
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
    fn replies_round_trip_through_their_encoding() {
        let created: Reply<Done> = Ok(Done::Created(proto::Created {
            database_id: Bytes::from_static(&[1; 16]),
            history_id: Bytes::from_static(&[2; 16]),
            scope: Some(proto::ServingScope::placed(
                proto::ScopeRef { database_id: Bytes::from_static(&[1; 16]), writer_epoch: 1 }, "p", "c",
            )),
        }));
        assert_eq!(decode_reply(Verb::Create, &encode_reply(Verb::Create, &created)), Some(created));
        let refused: Reply<Done> = Err(Reason::KeyConflict(Empty {}));
        assert_eq!(decode_reply(Verb::Drop, &encode_reply(Verb::Drop, &refused)), Some(refused));
        assert_eq!(unhex(&hex(&[0, 255, 16])), Some(vec![0, 255, 16]));
        assert_eq!(unhex("0"), None);
    }

    fn suspension(fence: u64) -> Suspension {
        Suspension {
            scope: ScopeRef { database_id: Db(uuid::Uuid::from_u128(1)), writer_epoch: 4 },
            retry_key: vec![9; 16], fence: TerminalCut { position: fence, time_micros: (fence > 0).then_some(fence as i64) },
            frame_digest: (fence > 0).then_some([3; 32]), sealed: None,
        }
    }

    #[test]
    fn a_suspension_receipt_anchors_its_fence_and_round_trips_with_its_resumption() {
        let pool = Pool::new("p");
        let cell = Cell::new("c");
        let receipt = suspension_receipt(&suspension(0), &pool, &cell).unwrap();
        assert!(matches!(receipt.cut_evidence.as_ref().and_then(|evidence| evidence.anchor.as_ref()),
            Some(proto::read_cut_evidence::Anchor::Genesis(_))), "no frame holds position zero");
        let receipt = suspension_receipt(&suspension(7), &pool, &cell).unwrap();
        assert_eq!(receipt.fence_cut.as_ref().map(|cut| (cut.position, cut.time_micros)), Some((7, Some(7))));
        assert!(matches!(receipt.cut_evidence.as_ref().and_then(|evidence| evidence.anchor.as_ref()),
            Some(proto::read_cut_evidence::Anchor::Record(record)) if record.frame_digest.as_ref() == [3; 32]));
        let suspended: Reply<Done> = Ok(Done::Suspended(receipt.clone()));
        assert_eq!(decode_reply(Verb::Suspend, &encode_reply(Verb::Suspend, &suspended)), Some(suspended));
        let resume = Resume { suspension: suspension(7), retry_key: vec![8; 16], resumed: TerminalCut { position: 9, time_micros: Some(9) }, sealed: None };
        let resumed = resumption_receipt(&resume, 11, &pool, &cell).unwrap();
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
    fn a_suspension_refusal_is_suspended_fenced_gone_or_no_decision_and_suspended_is_never_recorded() {
        let scope = ScopeRef { database_id: Db(uuid::Uuid::from_u128(1)), writer_epoch: 4 };
        let refusal = |reason| suspension_refusal(reason, &Pool::new("p"), &Cell::new("c"));
        let Reason::Suspended(standing) = refusal(&SuspensionRefusal::Suspended { scope, fence: Some(TerminalCut { position: 7, time_micros: None }) })
        else { panic!("Suspended") };
        assert_eq!(standing.fence_cut.map(|cut| cut.position), Some(7));
        assert_eq!(refusal(&SuspensionRefusal::Fenced { epoch: Some(5) }), Reason::Fenced(proto::refusal::Fenced { epoch: Some(5) }));
        assert!(matches!(refusal(&SuspensionRefusal::Retired), Reason::Gone(_)));
        assert_eq!(refusal(&SuspensionRefusal::Nothing), Reason::NoDecision(Empty {}));
        assert!(!decided(&Err(Reason::Suspended(standing))), "a resume may lift the suspension a refusal names");
    }

    #[test]
    fn a_request_digest_ignores_the_retry_key_and_sees_every_field() {
        let request = |key: u8, name: &str| Request::Create(proto::CreateRequest {
            name: name.into(), retry_key: Bytes::from(vec![key; 16]), ..Default::default()
        });
        assert_eq!(request(1, "a").digest(), request(2, "a").digest());
        assert_ne!(request(1, "a").digest(), request(1, "b").digest());
    }

    #[test]
    fn windows_are_whole_seconds() {
        assert_eq!(window_secs(Some(86_400_000_000)).unwrap(), Some(86_400));
        assert_eq!(window_secs(None).unwrap(), None);
        assert_eq!(window_secs(Some(1)).unwrap_err().code, "rtdb.multi/history-window");
        assert_eq!(window_secs(Some(0)).unwrap_err().code, "rtdb.multi/history-window");
    }

    #[test]
    fn gone_tells_a_drop_a_loss_a_rebind_and_a_move_apart() {
        let (db, successor, other) = (Db(uuid::Uuid::from_u128(1)), Db(uuid::Uuid::from_u128(2)), Db(uuid::Uuid::from_u128(3)));
        let surviving = SurvivingCut { position: 7, time_micros: Some(70) };
        let lost = NamedRecord { loss: Some(LossRecord { successor, surviving, stage: LossStage::Decided }), ..NamedRecord::new("n") };
        let pending = NamedRecord { loss: Some(LossRecord { successor, surviving, stage: LossStage::Pending }), ..NamedRecord::new("n") };
        let named = NamedRecord::new("n");
        let gone_with = |cause: GoneCause, pool: Option<&str>, database: Option<Db>| Reason::Gone(Gone {
            current_scope: None,
            cause: cause.into(),
            rescope: Some(Rescope { pool: pool.map(str::to_owned), database_id: database.map(wire), surviving_prefix: None }),
        });
        let lost_to = Reason::Gone(Gone {
            current_scope: None,
            cause: GoneCause::Lost.into(),
            rescope: Some(Rescope {
                pool: None,
                database_id: Some(wire(successor)),
                surviving_prefix: Some(proto::Cut { database_id: wire(db), position: 7, time_micros: Some(70) }),
            }),
        });
        assert_eq!(gone_for(Some((db, &named)), Some(NameRecord::Dropped { db })), gone(GoneCause::Dropped));
        assert_eq!(gone_for(Some((db, &named)), None), gone(GoneCause::Dropped));
        assert_eq!(gone_for(Some((db, &named)), Some(NameRecord::bound(other))), gone_with(GoneCause::Rebound, None, Some(other)));
        assert_eq!(gone_for(Some((db, &named)), Some(NameRecord::bound(db))), gone(GoneCause::Dropped), "an ended head the name still binds");
        for state in [Some(NameRecord::bound(successor)), Some(NameRecord::bound(other)), Some(NameRecord::Dropped { db: successor }), None] {
            assert_eq!(gone_for(Some((db, &lost)), state.clone()), lost_to, "a loss is its End's decision, whatever the name binds since: {state:?}");
        }
        assert_eq!(gone_for(Some((db, &pending)), Some(NameRecord::bound(successor))), lost_to, "only the seal moves the name to the successor");
        assert_eq!(gone_for(Some((db, &pending)), Some(NameRecord::bound(db))), lost_to, "only the seal ends a database its name binds");
        assert_eq!(gone_for(Some((db, &pending)), Some(NameRecord::bound(other))), gone_with(GoneCause::Rebound, None, Some(other)),
            "a pending loss the name never reached proves nothing");
        assert_eq!(gone_for(Some((db, &pending)), Some(NameRecord::Dropped { db })), gone(GoneCause::Dropped));
        assert_eq!(gone_for(None, Some(NameRecord::Moved { pool: Pool::new("b") })), gone_with(GoneCause::Moved, Some("b"), None));
    }

    #[test]
    fn anomalies_map_to_adapter_refusals() {
        assert_eq!(refusal(&Anomaly::new(AnomalyCategory::Conflict, RETRY_KEY_REUSED, "")), Reason::KeyConflict(Empty {}));
        let taken = Anomaly::new(AnomalyCategory::Conflict, "rtdb/name-taken", "").with_context("name", "ledger".into());
        assert_eq!(refusal(&taken), Reason::NameTaken(NameTaken { name: "ledger".into() }), "a taken name is not an authorization refusal");
        assert_eq!(refusal(&Anomaly::incorrect("rtdb.multi/history-window", "")),
            Reason::Unsupported(Unsupported { feature: "rtdb.multi/history-window".into() }));
        assert_eq!(refusal(&Anomaly::new(AnomalyCategory::Unavailable, "rtdb.multi/no-node", "")), unavailable());
        assert!(!decided(&Err(unavailable())));
        assert!(decided(&Err(gone(GoneCause::Dropped))));
    }
}

#[cfg(test)]
mod cell_tests;

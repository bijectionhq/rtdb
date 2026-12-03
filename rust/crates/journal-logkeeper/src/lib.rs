//! RTDB's adapter over Logkeeper's virtual logs (`CONTRACT.md` revision 2,
//! SPEC §2 P1).
//!
//! A [`Keepers`] handle belongs to one node: it opens mutually authenticated
//! connections with the node's certificate, so keepers authorize every call
//! by the node's `{cell, pool, role}` and by the key that sealed a tenure.
//! There is no per-database credential, no root stream and no writer grant.
//! Authority over a log is its tenure: one claim kind, admitted by keepers
//! after a release or after the genesis `q_W` of quiet; a release ends the
//! tenure; `end` ends the log.
//!
//! [`LogHandle`] binds a handle to one log. It also implements the tenure
//! port (`rtdb_tenure::FencedLog`, `TerminalLog`) for the writer session.

use std::{io, sync::Arc, time::Duration};

use bytes::Bytes;
use signed_logkeeper::stream::{transport, writer};

pub use journal_contract::{
    BoxFuture, CellId, Durability, Epoch, ForkBasis, Genesis, GenesisSpec, Journal, JournalError,
    JournalId, KeyDigest, Lsn, MAX_APPEND_RECORDS, Mode, NodeId, Page, Placement, PoolId, Reader, Result,
    Scope, ShareKey, StreamConfig, StreamId, Tenure, View,
};
pub use rtdb_tenure::{Classification, HeadView};

mod port;
pub mod proof;
#[cfg(feature = "system-trace")]
pub mod system_trace;
pub mod text;

#[cfg(any(test, feature = "testing"))]
pub mod testing;

/// The one claim's kind. RTDB nodes claim `Writer`; `Custody` belongs to
/// Logkeeper's steward and is listed so a head can report it.
pub use journal_contract::Tenure as ClaimKind;

/// The cell's constants every genesis of the cell must satisfy.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct CellLimits {
    /// `Q_cell`: the floor of every genesis `q_W` (a deploy gate keeps
    /// `Q_cell ≥ Λ/(1−ρ)`). Keepers refuse a genesis below it.
    pub q_cell_ms: u64,
    /// Must satisfy `K·U + overhead ≤ quota_bytes` (SPEC §11.1).
    pub quota_bytes: u64,
    pub max_record_bytes: u32,
    pub max_batch_bytes: u32,
}

/// What RTDB chooses for a new incarnation's log. Keepers fill in the
/// ensemble, the roster position and `base = 0`.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct LogSpec {
    /// Unique per incarnation: see [`nonce`].
    pub nonce: u128,
    /// Who may claim Writer tenures and append: the incarnation's pool.
    pub writer_scope: Scope,
    /// Who may read besides `writer_scope`.
    pub reader_scope: Scope,
    /// `q_W`. `None` takes `Q_cell`; a value below `Q_cell` is refused.
    pub quiet_ms: Option<u64>,
    /// `{share, read_fanout}`, changed later by a holder-committed `Config` record.
    pub config: StreamConfig,
    pub durability: Durability,
    /// SPEC §5.7: a fork or restore child's basis `{parent log, at, image}`;
    /// `None` for a log created empty. It is part of the root genesis and so
    /// of the log id: a redo must give the same basis to land on the same
    /// log. Keepers check only its shape (`ForkBasis::well_formed`).
    pub fork: Option<ForkBasis>,
}

/// The genesis nonce of an incarnation: the first 16 bytes of its id.
/// Incarnation ids are never reused, so neither is a log id.
pub fn nonce(incarnation: &[u8; 32]) -> u128 {
    let mut bytes = [0; 16];
    bytes.copy_from_slice(&incarnation[..16]);
    u128::from_be_bytes(bytes)
}

/// Converts a pool identity's scope into the contract's scope. Only node and
/// worker identities open keepers handles: a cell-wide scope (`ingress`,
/// `reconcile`, `steward`; `rtdb_identity::CELL_WIDE`) names no pool, so it is
/// refused with `PermissionDenied` rather than mapped to one.
pub fn scope(scope: &rtdb_identity::Scope) -> io::Result<Scope> {
    let invalid = || io::Error::new(io::ErrorKind::InvalidInput, "invalid cell or pool name");
    let pool = scope.pool().ok_or_else(|| {
        io::Error::new(
            io::ErrorKind::PermissionDenied,
            "a cell-wide identity names no pool and cannot open a keepers handle",
        )
    })?;
    Ok(Scope {
        cell: CellId::new(scope.cell.to_string()).ok_or_else(invalid)?,
        pool: PoolId::new(pool.to_owned()).ok_or_else(invalid)?,
    })
}

/// The contract's id for an identity-lane node: the UUID its certificate
/// names in the `urn:logkeeper:node:<uuid>` SAN.
pub fn node_id(node: rtdb_identity::NodeId) -> NodeId {
    NodeId(node.0.as_u128())
}

/// Parses a node id as member and route items write it (the hyphenated UUID).
pub fn parse_node(text: &str) -> Option<NodeId> {
    uuid::Uuid::try_parse(text).ok().map(|uuid| NodeId(uuid.as_u128()))
}

/// The text form member and route items use for a node id, the same as
/// `rtdb_identity::NodeId`'s `Display`.
pub fn node_name(node: &NodeId) -> String {
    uuid::Uuid::from_u128(node.0).to_string()
}

/// The keepers' transport identity for an identity-lane node identity: its
/// chain and key as they stand now, and the cell's trust anchors.
fn transport_identity(identity: &rtdb_identity::NodeIdentity) -> io::Result<transport::NodeIdentity> {
    transport::NodeIdentity::new(
        identity.chain(),
        identity.private_key(),
        identity.trust().root_store(),
    )
}

/// A signed time interval verified against one ensemble in the journal anchor set.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct KeeperStamp(journal_contract::Stamp);

impl KeeperStamp {
    pub fn challenge(&self) -> &[u8; 32] {
        &self.0.challenge
    }

    /// The lower and upper bounds enclosing every share's interval,
    /// in microseconds since the Unix epoch.
    pub fn bound(&self) -> (i64, i64) {
        (self.0.lower_micros, self.0.upper_micros)
    }

    /// Each keeper's authenticated bound and signature.
    pub fn shares(&self) -> &[journal_contract::StampShare] {
        &self.0.shares
    }
}

#[cfg(test)]
#[test]
fn keeper_stamp_retains_the_challenge_and_signed_bounds() {
    use journal_history::{KeeperId, Signer, stamp::Stamp};

    let challenge = [17; 32];
    let first = Stamp::sign(&Signer::from_seed(&[1; 32]), challenge, KeeperId(1), 10, 12);
    let second = Stamp::sign(&Signer::from_seed(&[2; 32]), challenge, KeeperId(2), 11, 13);
    let shares = [first, second]
        .map(|stamp| journal_contract::StampShare {
            keeper: stamp.keeper.0,
            lower_micros: stamp.lower_micros,
            upper_micros: stamp.upper_micros,
            signature: stamp.signature,
        })
        .to_vec();
    let stamp = KeeperStamp(journal_contract::Stamp {
        challenge,
        lower_micros: 10,
        upper_micros: 13,
        shares: shares.clone(),
    });

    assert_eq!(stamp.challenge(), &challenge);
    assert_eq!(stamp.bound(), (10, 13));
    assert_eq!(stamp.shares(), shares);
}

/// One node's handle on the keepers of one journal. Clones share the
/// connections and the per-log sessions.
#[derive(Clone)]
pub struct Keepers {
    journal: Arc<dyn Journal>,
    keepers: Option<Arc<writer::Keepers>>,
    home: JournalId,
    node: NodeId,
    scope: Scope,
    limits: CellLimits,
}

impl Keepers {
    /// Opens the node's handle: mutually authenticated TLS with the node's
    /// certificate, discovery and anchors from the deployment environment.
    pub async fn connect(
        journal: JournalId,
        identity: &rtdb_identity::NodeIdentity,
        limits: CellLimits,
    ) -> io::Result<Self> {
        let node = node_id(identity.node());
        let scope = scope(&identity.scope())?;
        // The keepers' transport copies the chain and key as they stand now; a
        // renewed certificate reaches it through [`Keepers::renew`].
        let keepers = Arc::new(writer::Keepers::connect(journal, transport_identity(identity)?).await?);
        Ok(Self {
            journal: keepers.clone(),
            keepers: Some(keepers),
            home: journal,
            node,
            scope,
            limits,
        })
    }

    /// SPEC P6: installs a renewed certificate in place, over the same key and
    /// the same names (Logkeeper's `Keepers::renew`). Calls in flight finish
    /// on their connections; new connections present the renewed chain.
    /// Ballot identities, tenures and sessions are untouched, so a holder never
    /// releases because of a renewal. A different key or different names are
    /// refused with `InvalidInput`, and the current chain stays in use. A
    /// handle without a transport (`over`) has no certificate to renew.
    pub fn renew(&self, identity: &rtdb_identity::NodeIdentity) -> io::Result<()> {
        match &self.keepers {
            Some(keepers) => keepers.renew(transport_identity(identity)?),
            None => Ok(()),
        }
    }

    /// A handle over any contract implementation, acting as `node` in `scope`:
    /// the reference journals and the testing cluster. It has no signed time.
    pub fn over(
        journal: Arc<dyn Journal>,
        home: JournalId,
        node: NodeId,
        scope: Scope,
        limits: CellLimits,
    ) -> Self {
        Self {
            journal,
            keepers: None,
            home,
            node,
            scope,
            limits,
        }
    }

    /// The journal new logs are created on.
    pub fn journal(&self) -> JournalId {
        self.home
    }

    /// This node's id, as its certificate names it.
    pub fn node(&self) -> &NodeId {
        &self.node
    }

    /// This node's `{cell, pool}`.
    pub fn scope(&self) -> &Scope {
        &self.scope
    }

    pub fn limits(&self) -> CellLimits {
        self.limits
    }

    /// The genesis of a new log. Its id is known before any I/O; write the
    /// name intent before `create` (SPEC §5.7).
    pub fn genesis(&self, spec: LogSpec) -> io::Result<Genesis> {
        let quiet_ms = spec.quiet_ms.unwrap_or(self.limits.q_cell_ms);
        if quiet_ms < self.limits.q_cell_ms {
            return Err(io::Error::new(
                io::ErrorKind::InvalidInput,
                "q_W is below the cell floor Q_cell",
            ));
        }
        if spec.fork.is_some_and(|fork| !fork.well_formed()) {
            return Err(io::Error::new(
                io::ErrorKind::InvalidInput,
                "a fork basis names a nonzero parent log and a position of at least 1",
            ));
        }
        Ok(Genesis::new(
            self.home,
            GenesisSpec {
                nonce: spec.nonce,
                writer_scope: spec.writer_scope,
                reader_scope: spec.reader_scope,
                quota_bytes: self.limits.quota_bytes,
                quiet_ms,
                config: spec.config,
                max_record_bytes: self.limits.max_record_bytes,
                max_batch_bytes: self.limits.max_batch_bytes,
                durability: spec.durability,
                fork: spec.fork,
            },
        ))
    }

    /// Creates the log named by `genesis`. Idempotent until the log ends.
    pub async fn create(&self, genesis: Genesis) -> Result<LogHandle> {
        let stream = self.journal.create(genesis).await?;
        Ok(self.log(stream))
    }

    /// Binds this handle to one log.
    pub fn log(&self, stream: StreamId) -> LogHandle {
        LogHandle {
            keepers: self.clone(),
            stream,
        }
    }

    /// Signed time (L1-T): `f + 1` members of a verified anchor-set ensemble
    /// sign the fresh challenge.
    pub async fn stamp(&self, challenge: [u8; 32]) -> Result<KeeperStamp> {
        match &self.keepers {
            Some(keepers) => keepers.stamp(challenge).await.map(KeeperStamp),
            None => Err(JournalError::Unavailable),
        }
    }

    /// The contract implementation under this handle.
    pub fn contract(&self) -> &Arc<dyn Journal> {
        &self.journal
    }
}

/// A linearizable head (`head_lin`, SPEC §6.6). `End` and `Release` both
/// withdraw serving authority. `holder_node`, `released_to` and
/// `writer_scope` inform redirects.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct HeadLin {
    pub head: Lsn,
    /// The highest position at or below `head` whose record is masking (CONTRACT §5a); `Lsn(0)` if none. It is read
    /// in the same probe as `head`, and over-reports rather than misses.
    pub last_masking: Lsn,
    pub floor: Lsn,
    pub epoch: Option<Epoch>,
    pub kind: Option<ClaimKind>,
    /// The keeper view attributes the tenure to this session.
    /// Check [`HeadLin::holds`] before serving.
    pub mine: bool,
    pub ended: bool,
    pub holder_node: Option<NodeId>,
    /// SHA-256 of the SPKI that sealed the current tenure (the ballot identity): what a holder's signed grants verify
    /// against.
    pub writer: Option<[u8; 32]>,
    pub released: bool,
    pub released_to: Option<NodeId>,
    pub writer_scope: Scope,
    /// The highest position confirmed on object storage. Monotone.
    pub archived: Lsn,
    pub retained_bytes: Option<u64>,
    /// The root genesis's fork basis (SPEC §5.7), read from the log: what a
    /// fork or restore child starts from. `None` for a log created empty.
    pub fork: Option<ForkBasis>,
}

/// One record of an append (CONTRACT §5a): its bytes, and whether it changes what a cut below its own position reads.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Record {
    pub bytes: Bytes,
    pub masking: bool,
}

// CONTRACT §5a's `Record` and `View::last_masking` are not in the pinned Logkeeper's code yet. Until they are, the
// masking bit stops at these two functions, and every position up to the head counts as masking, which keeps every
// reader off the mirrored head whenever the journal is past it.
fn contract_records(records: Vec<Record>) -> Vec<Bytes> {
    records.into_iter().map(|record| record.bytes).collect()
}

fn last_masking(view: &View) -> Lsn {
    view.head
}

impl From<View> for HeadLin {
    fn from(view: View) -> Self {
        Self {
            last_masking: last_masking(&view),
            head: view.head,
            floor: view.floor,
            epoch: view.epoch,
            kind: view.tenure,
            mine: view.mine,
            ended: view.ended,
            holder_node: view.holder_node,
            writer: view.writer,
            released: view.released,
            released_to: view.released_to,
            writer_scope: view.writer_scope,
            archived: view.archived,
            retained_bytes: view.retained_bytes,
            fork: view.fork,
        }
    }
}

impl HeadLin {
    /// This session holds the Writer tenure at `epoch` of a live log.
    pub fn holds(&self, epoch: Epoch) -> bool {
        !self.ended
            && !self.released
            && self.mine
            && self.epoch == Some(epoch)
            && self.kind == Some(ClaimKind::Writer)
    }

    /// The tenure port's view of this head, relative to `epoch`.
    pub fn view(&self, epoch: Epoch) -> HeadView<NodeId> {
        HeadView {
            head: rtdb_tenure::port::Head {
                head: rtdb_tenure::port::Pos(self.head.0),
                epoch: rtdb_tenure::port::Epoch(self.epoch.map_or(0, |epoch| epoch.0)),
                tenure: self.kind.map(port::tenure_kind),
                mine: self.holds(epoch),
                ended: self.ended,
            },
            holder_node: self.holder_node.clone(),
            released: self.released,
            released_to: self.released_to.clone(),
        }
    }

    /// Activation classification (SPEC §5.1 A6) for the candidate `me`.
    pub fn classify(
        &self,
        epoch: Epoch,
        me: &NodeId,
        reachable: impl FnOnce(&NodeId) -> bool,
    ) -> Classification<NodeId> {
        rtdb_tenure::plan(&self.view(epoch), me, reachable)
    }
}

/// One node's handle on one log. Every position is virtual: segment
/// boundaries, keeper loss and custody extends stay inside Logkeeper.
#[derive(Clone)]
pub struct LogHandle {
    keepers: Keepers,
    stream: StreamId,
}

impl LogHandle {
    pub fn stream(&self) -> StreamId {
        self.stream
    }

    pub fn keepers(&self) -> &Keepers {
        &self.keepers
    }

    fn journal(&self) -> &dyn Journal {
        self.keepers.journal.as_ref()
    }

    /// The one claim. Keepers grant it at once after a release (to this node
    /// or to nobody), after `q_W` of quiet otherwise, and refuse `Active`.
    /// Returns the head, including adopted records, or `Ended{size}` for a
    /// terminal log. An ambiguous claim can recover the latter from a
    /// terminal linearizable view. Use [`LogHandle::claim_serving`] to
    /// confirm a serving claim.
    pub async fn claim(&self, epoch: Epoch, kind: ClaimKind) -> Result<Lsn> {
        let result = self.journal().claim(self.stream, epoch, kind).await;
        if matches!(result, Err(JournalError::Unavailable))
            && let Ok(head) = self.head_lin().await
            && head.ended
        {
            return Err(JournalError::Ended { size: head.head });
        }
        result
    }

    /// Claims a Writer tenure and confirms that this session holds it on a
    /// live log. `Ended{size}` if the log ended.
    pub async fn claim_serving(&self, epoch: Epoch) -> Result<(Lsn, HeadLin)> {
        let adopted = self.claim(epoch, ClaimKind::Writer).await?;
        let head = self.head_lin().await?;
        confirm_serving(epoch, adopted, head).map(|head| (adopted, head))
    }

    /// The tenure's own end, addressed to `to` or to nobody. Irrevocable: close
    /// the serving view and stop appending before calling it, and never serve
    /// again under `epoch`, even on an ambiguous outcome.
    pub async fn release(&self, epoch: Epoch, to: Option<NodeId>) -> Result<()> {
        self.journal().release(self.stream, epoch, to).await
    }

    /// Appends a contiguous batch at `at` under the caller's tenure. Under
    /// `Durability::Archived` it returns once the archive cut covers it.
    pub async fn append(&self, epoch: Epoch, at: Lsn, records: Vec<Record>) -> Result<Lsn> {
        self.journal().append(self.stream, epoch, at, contract_records(records)).await
    }

    /// Advances the retained floor through `through`: the older of the two
    /// newest `Announce` positions (SPEC §5.5).
    pub async fn trim(&self, epoch: Epoch, through: Lsn) -> Result<()> {
        self.journal().trim(self.stream, epoch, through).await
    }

    /// Ends the log at `size`, which must be the head. `dispose` is the final
    /// deletion grant for the incarnation (SPEC §5.8). To end a log whose
    /// holder is gone, claim it first.
    pub async fn end(&self, epoch: Epoch, size: Lsn, dispose: bool) -> Result<()> {
        self.journal().end(self.stream, epoch, size, dispose).await
    }

    /// Under this node's Writer tenure, continues the log on `to`: a pool
    /// move or a cross-cell move (SPEC §5.12). Returns the boundary head.
    pub async fn extend(&self, epoch: Epoch, to: Placement) -> Result<Lsn> {
        self.journal().extend(self.stream, epoch, to).await
    }

    /// `head_lin`.
    pub async fn head_lin(&self) -> Result<HeadLin> {
        self.journal()
            .head(self.stream, Mode::Linearizable)
            .await
            .map(HeadLin::from)
    }

    /// A committed cut covering previous acknowledgements, without
    /// contacting the holder.
    pub async fn head_acknowledged(&self) -> Result<HeadLin> {
        self.journal()
            .head(self.stream, Mode::Acknowledged)
            .await
            .map(HeadLin::from)
    }

    /// The archive cut: the highest position confirmed on object storage.
    pub async fn archived(&self) -> Result<Lsn> {
        self.head_acknowledged().await.map(|head| head.archived)
    }

    /// Reads a committed slice from keepers or the verified archive.
    /// A position below available coverage returns `Trimmed`.
    /// A serving caller checks [`HeadLin::holds`] on its [`LogHandle::head_lin`] result.
    pub async fn read(&self, from: Lsn, max: usize, wait: Duration) -> Result<Page> {
        self.journal().read(self.stream, from, max, wait).await
    }
}

fn confirm_serving(epoch: Epoch, adopted: Lsn, head: HeadLin) -> Result<HeadLin> {
    if head.ended {
        return Err(JournalError::Ended { size: head.head });
    }
    if head.head < adopted {
        return Err(JournalError::Corrupted);
    }
    if head.holds(epoch) {
        return Ok(head);
    }
    match (head.epoch, head.kind) {
        (Some(current), Some(tenure)) if current > epoch => {
            Err(JournalError::Fenced { current, tenure })
        }
        _ => Err(JournalError::Unavailable),
    }
}

#[cfg(test)]
mod tests {
    use journal_contract::next::{MemoryJournal, Principal};
    use rtdb_tenure::port::{ClaimRefusal, Epoch as TenureEpoch, FencedLog, Pos};

    use super::*;

    #[test]
    fn only_a_live_attributed_writer_view_can_confirm_serving() {
        let epoch = Epoch(5);
        let head = HeadLin {
            head: Lsn(13),
            last_masking: Lsn(0),
            floor: Lsn(2),
            epoch: Some(epoch),
            kind: Some(ClaimKind::Writer),
            mine: true,
            ended: false,
            holder_node: None,
            writer: Some([1; 32]),
            released: false,
            released_to: None,
            writer_scope: test_scope("writers"),
            archived: Lsn(12),
            retained_bytes: None,
            fork: None,
        };
        assert_eq!(
            confirm_serving(epoch, Lsn(12), head.clone()),
            Ok(head.clone())
        );
        let released = HeadLin {
            released: true,
            ..head.clone()
        };
        assert!(!released.view(epoch).head.mine);
        assert_eq!(
            confirm_serving(epoch, Lsn(12), released),
            Err(JournalError::Unavailable)
        );
        let unattributed = HeadLin {
            mine: false,
            ..head
        };
        assert_eq!(
            confirm_serving(epoch, Lsn(12), unattributed.clone()),
            Err(JournalError::Unavailable)
        );
        let successor = HeadLin {
            epoch: Some(Epoch(6)),
            ..unattributed
        };
        assert_eq!(
            confirm_serving(epoch, Lsn(12), successor),
            Err(JournalError::Fenced {
                current: Epoch(6),
                tenure: Tenure::Writer,
            })
        );
    }

    #[tokio::test]
    async fn active_and_unauthorized_claims_leave_the_writer_serving() {
        let journal = MemoryJournal::default();
        let keepers = |id, pool| {
            let node = NodeId(u128::from(id));
            let scope = test_scope(pool);
            let principal = Principal::node([id; 32], node, scope.clone());
            Keepers::over(
                Arc::new(journal.handle(principal)),
                JournalId(1),
                node,
                scope,
                CellLimits {
                    q_cell_ms: 60_000,
                    quota_bytes: 1_048_576,
                    max_record_bytes: 4096,
                    max_batch_bytes: 65_536,
                },
            )
        };
        let owner = keepers(1, "writers");
        let contender = keepers(2, "writers");
        let reader = keepers(3, "readers");
        let genesis = owner
            .genesis(LogSpec {
                nonce: 31,
                writer_scope: owner.scope().clone(),
                reader_scope: reader.scope().clone(),
                quiet_ms: None,
                config: StreamConfig::default(),
                durability: Durability::Quorum,
                fork: None,
            })
            .unwrap();
        let log = owner.create(genesis).await.unwrap();
        assert_eq!(FencedLog::claim(&log, TenureEpoch(1)).await, Ok(Pos(0)));
        let contender = contender.log(log.stream());
        assert_eq!(
            contender.claim(Epoch(2), Tenure::Writer).await,
            Err(JournalError::Active { quiet_ms: 60_000 })
        );
        assert_eq!(
            FencedLog::claim(&contender, TenureEpoch(2)).await,
            Err(ClaimRefusal::Active)
        );
        let reader = reader.log(log.stream());
        assert_eq!(
            FencedLog::claim(&reader, TenureEpoch(2)).await,
            Err(ClaimRefusal::Unauthorized)
        );
        assert_eq!(
            log.append(
                Epoch(1),
                Lsn(1),
                vec![Record {
                    bytes: Bytes::from_static(b"record"),
                    masking: false,
                }],
            )
            .await,
            Ok(Lsn(1))
        );
    }

    #[tokio::test]
    async fn an_ambiguous_claim_recovers_the_size_only_from_a_terminal_head() {
        use crate::testing::{Call, Fault, FaultJournal};

        let scope = test_scope("writers");
        let node = NodeId(1);
        let reference = MemoryJournal::default();
        let caller = Principal::node([1; 32], node, scope.clone());
        let journal = Arc::new(FaultJournal::new(Arc::new(reference.handle(caller))));
        let keepers = Keepers::over(
            journal.clone(),
            JournalId(1),
            node,
            scope.clone(),
            CellLimits {
                q_cell_ms: 60_000,
                quota_bytes: 1_048_576,
                max_record_bytes: 4096,
                max_batch_bytes: 65_536,
            },
        );
        let genesis = keepers
            .genesis(LogSpec {
                nonce: 31,
                writer_scope: scope.clone(),
                reader_scope: scope,
                quiet_ms: None,
                config: StreamConfig {
                    read_fanout: 1,
                    ..StreamConfig::default()
                },
                durability: Durability::Quorum,
                fork: None,
            })
            .unwrap();
        let log = keepers.create(genesis).await.unwrap();
        log.claim(Epoch(1), Tenure::Writer).await.unwrap();
        let record = Record {
            bytes: Bytes::from_static(b"record"),
            masking: false,
        };
        let size = log.append(Epoch(1), Lsn(1), vec![record]).await.unwrap();

        journal.inject(Call::Claim, Fault::Unavailable);
        assert_eq!(
            log.claim(Epoch(2), Tenure::Writer).await,
            Err(JournalError::Unavailable)
        );

        log.end(Epoch(1), size, false).await.unwrap();
        journal.inject(Call::Claim, Fault::Unavailable);
        assert_eq!(
            log.claim(Epoch(2), Tenure::Writer).await,
            Err(JournalError::Ended { size })
        );
    }

    fn test_scope(pool: &str) -> Scope {
        Scope {
            cell: CellId::new("cell").unwrap(),
            pool: PoolId::new(pool).unwrap(),
        }
    }
}

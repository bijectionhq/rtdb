use std::{cmp::Reverse, net::SocketAddr, sync::Arc, time::Duration};

use logkeeper_contract::KeyDigest;
use rtdb_identity::{Clock as _, NodeIdentity, Standing};
use rtdb_store::directory::Db;
use {rtdb_value::{error::{Anomaly, AnomalyCategory, Result}, lineage::LineageDbId}, rtdb_budget::runtime::HostClock};
use tokio_util::sync::CancellationToken;

use crate::{decide::Outcome, peer::{self, Answer, Dialer, NodeRef, Request, Verdict}, wire::parse_writer};

use super::{member::MemberPresence, residency::{InUse, Residency, WakeKind, not_held}};

const TAKEOVER_WITHIN: Duration = Duration::from_secs(30);

pub enum AdapterOrigin {
    Client { certificate: Option<[u8; 32]>, remote: Option<SocketAddr> },
    Relay,
}

pub enum AdapterWriter {
    Local { catalog: String, hold: InUse },
    Peer(Box<dyn peer::Transport>),
}

pub struct Mover {
    clock: &'static dyn HostClock,
    residency: Arc<Residency>,
    presence: Arc<MemberPresence>,
    dialer: Dialer,
    pace: Duration,
    exit: CancellationToken,
}

impl Mover {
    pub(super) fn new(
        identity: NodeIdentity, clock: &'static dyn HostClock, residency: Arc<Residency>,
        presence: Arc<MemberPresence>, drain_per_second: u32, exit: CancellationToken,
    ) -> Result<Self> {
        Ok(Self {
            clock, residency, presence, exit,
            dialer: Dialer::new(identity, TAKEOVER_WITHIN, Arc::new(clock))?,
            pace: Duration::from_secs(1) / drain_per_second.max(1),
        })
    }

    pub async fn adapter_writer(
        &self, db_id: LineageDbId, origin: AdapterOrigin,
    ) -> Result<AdapterWriter> {
        let local = || self.residency.use_holding(db_id).map(|hold| AdapterWriter::Local {
            catalog: peer::catalog_name(db_id),
            hold,
        });
        if let Some(target) = local() { return Ok(target); }
        let AdapterOrigin::Client { certificate, remote } = origin else { return Err(not_held()); };
        let verdict = if let Some(writer) = self.residency.cell().remote_writer(Db(db_id.0)).await?
            && let Some(to) = self.presence.node_of(writer).await
        {
            Verdict::Redirect { to: Some(to) }
        } else {
            self.residency.wake(db_id, WakeKind::Demand).await?
        };
        match verdict {
            Verdict::Accept { .. } => local().ok_or_else(not_held),
            Verdict::Redirect { to: Some(NodeRef { node, addr: Some(addr) }) } => {
                let (answer, stream, peer) = self.dialer.request(&addr, &Request::Adapter {
                    client_certificate: certificate, client_addr: remote,
                }).await?;
                if !peer.scope.same_pool(&self.dialer.identity().scope()) || peer.node.to_string() != node
                    || answer != Answer::AdapterReady
                {
                    return Err(peer::unauthenticated());
                }
                Ok(AdapterWriter::Peer(Box::new(stream)))
            }
            Verdict::Gone { .. } => Err(Anomaly::gone("The database no longer serves in this pool")),
            _ => Err(not_held()),
        }
    }

    pub async fn move_to(&self, db_id: LineageDbId, node: &str) -> Result<()> {
        let (key, addr) = self.presence.member_named(node).await.ok_or_else(|| {
            Anomaly::incorrect("rtdb.multi/move-to", format!("{node} advertises no member record"))
        })?;
        self.hand_over(db_id, key, &addr).await
    }

    /// A planned move to the member `to` at `addr`: this node stops, drains and fences its segment, then asks `to` to
    /// seal the head to itself. If `to` does not, the database waits for the `awake` timer's failover.
    async fn hand_over(&self, db_id: LineageDbId, to: KeyDigest, addr: &str) -> Result<()> {
        if self.residency.cell().move_writer(Db(db_id.0), to).await? != (Outcome::Redirect { writer: to }) { return Ok(()); }
        match self.dialer.request(addr, &Request::Takeover { db_id }).await?.0 {
            Answer::Verdict(Verdict::Accept { .. }) => Ok(()),
            Answer::Refused { code, message } => Err(Anomaly::new(AnomalyCategory::Unavailable, code, message)),
            other => Err(Anomaly::new(AnomalyCategory::Unavailable, "rtdb.multi/takeover",
                format!("{addr} did not take {db_id} over ({other:?}); it fails over after q"))),
        }
    }

    /// Drain: member `draining`, then each database moves to its `rank` successor at the drain rate; then the member
    /// record goes. Databases left at the stop timeout fail over after `q`.
    pub async fn drain(&self) {
        let held = self.residency.holding_count();
        let key = self.presence.begin_drain(held).await;
        self.move_all().await;
        self.presence.withdraw(key).await;
        self.exit.cancel();
    }

    fn successor(&self, db_id: LineageDbId) -> Option<(KeyDigest, String)> {
        self.presence.membership().pool(self.residency.cell().pool())?
            .rank(&Db(db_id.0).to_string(), self.clock.unix_millis(), None)
            .into_iter()
            .filter(|candidate| &candidate.key.node != self.presence.node())
            .find_map(|candidate| Some((parse_writer(&candidate.record.key_digest)?, candidate.record.addr)))
    }

    async fn move_all(&self) {
        const PAGE: usize = 32;
        let mut cursor = None;
        loop {
            let mut page = self.residency.held_page(cursor, PAGE);
            let Some(last) = prioritize_move_page(&mut page) else { return };
            cursor = Some(last);
            for (db_id, _) in page {
                let moved = match self.successor(db_id) {
                    Some((to, addr)) => self.hand_over(db_id, to, &addr).await,
                    None => self.residency.park(db_id).await,
                };
                if let Err(error) = moved {
                    tracing::warn!(%db_id, code = %error.code, "A drain move failed; the database fails over after q");
                }
                tokio::time::sleep(self.pace).await;
            }
        }
    }
}

/// The cursor advances by database ID even when the last ID moves first in the page.
fn prioritize_move_page(page: &mut [(LineageDbId, u64)]) -> Option<LineageDbId> {
    let &(last, _) = page.last()?;
    page.sort_unstable_by_key(|&(id, bytes)| (Reverse(bytes), id));
    Some(last)
}

/// Follows the certificate standing that gates residency admission.
pub(super) async fn watch_standing(mover: &Mover, cancellation: CancellationToken) {
    let mut standing = mover.residency.standing();
    loop {
        let current = *standing.borrow_and_update();
        match current {
            Standing::Serving { .. } | Standing::Overdue { .. } => {}
            Standing::Expiring { .. } => {
                tracing::error!("The node certificate is due to expire unrenewed; handing off every holding");
                mover.move_all().await;
            }
            Standing::Expired => {
                tracing::error!("The node certificate expired; the node exits");
                mover.exit.cancel();
                return;
            }
        }
        tokio::select! {
            _ = cancellation.cancelled() => return,
            _ = mover.exit.cancelled() => return,
            changed = standing.changed() => if changed.is_err() { return },
        }
    }
}

#[cfg(test)]
#[test]
fn prioritizing_a_drain_page_advances_past_its_last_id() {
    let [first, second, third] = [1, 2, 3].map(|id| LineageDbId(uuid::Uuid::from_u128(id)));
    let mut page = [(first, 1), (second, 1), (third, 5)];
    assert_eq!(prioritize_move_page(&mut page), Some(third));
    assert_eq!(page, [(third, 5), (first, 1), (second, 1)]);
    assert_eq!(prioritize_move_page(&mut []), None);
}

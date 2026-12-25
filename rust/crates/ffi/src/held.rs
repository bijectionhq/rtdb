#![forbid(unsafe_code)]
//! What a region keeps for callers that are not calling: the read of each session's open transaction and of each cursor.
//! A caller of the C ABI may never call again, so one task of the region judges them all, and a row that an erase removed
//! leaves without another call. It holds the handles weakly: no handle, and so no region, ends on the runtime it ends.

use std::sync::{Arc, Weak};
use parking_lot::Mutex;
use rtdb_session::{HeldWatch, session::Session};
use tokio_util::sync::CancellationToken;

use crate::statement::CursorState;

pub(crate) type SessionState = tokio::sync::Mutex<Option<Session>>;
pub(crate) type CursorCell = Mutex<rtdb_value::error::Result<CursorState>>;

#[derive(Default)]
pub(crate) struct HeldReads(Mutex<Vec<Held>>);

#[derive(Clone)]
enum Held {
    Session(Weak<SessionState>, HeldWatch),
    /// The token ends a pull under way.
    Cursor(Weak<CursorCell>, CancellationToken),
}

impl Held {
    fn is_open(&self) -> bool {
        match self {
            Self::Session(state, _) => state.strong_count() > 0,
            Self::Cursor(state, _) => state.strong_count() > 0,
        }
    }

    async fn judge(self) {
        match self {
            Self::Session(state, watch) => {
                let Some(state) = state.upgrade() else { return };
                // A call that uses the session is stopped once its transaction must let the read go, and the next round
                // lets it go.
                let Ok(mut session) = state.try_lock() else {
                    if watch.judge().await.is_err() { watch.stop(); }
                    return;
                };
                if let Some(session) = session.as_mut() { session.state_mut().judge_held_read().await; }
            }
            Self::Cursor(state, token) => {
                let Some(state) = state.upgrade() else { return };
                let Some(read) = state.lock().as_ref().ok().map(|cursor| cursor.read.clone()) else { return };
                if let Err(refusal) = read.judge_held().await {
                    CursorState::end(&state, refusal);
                    token.cancel();
                }
            }
        }
    }
}

impl HeldReads {
    pub(crate) fn keep_session(&self, state: &Arc<SessionState>, watch: HeldWatch) {
        self.0.lock().push(Held::Session(Arc::downgrade(state), watch));
    }

    pub(crate) fn keep_cursor(&self, state: &Arc<CursorCell>, token: CancellationToken) {
        self.0.lock().push(Held::Cursor(Arc::downgrade(state), token));
    }

    fn open(&self) -> Vec<Held> {
        let mut held = self.0.lock();
        held.retain(Held::is_open);
        held.clone()
    }

    /// One judgement of each handle that is still open.
    pub(crate) fn judgements(&self) -> Vec<impl Future<Output = ()> + use<>> {
        self.open().into_iter().map(Held::judge).collect()
    }
}

#[cfg(test)]
mod tests {
    use std::time::Duration;

    use rtdb_effects::deterministic::{DeterministicEffects, FaultPlan, Seed};
    use rtdb_host::{assemble::assemble, memory::MemoryMedia};
    use rtdb_session::{HeldJudgement, StatementOptions, restart::Snapshot, session::TransactionStatus};

    use super::*;

    /// How long after an erase a read may still hold its rows, where no configuration says otherwise.
    const INFLIGHT: Duration = Duration::from_secs(3600);

    async fn write(session: &mut Session, sql: &str) {
        let (database, token) = (session.state().database().to_owned(), CancellationToken::new());
        let read = session.prepare_statement_read_for(&database, &token).await.unwrap();
        let prepared = read.binding().prepare(StatementOptions::in_public(), sql, session.shared_plans()).unwrap();
        session.state_mut().schedule_uploaded_dml(&prepared, None, false).unwrap().await.unwrap();
    }

    /// The region itself has a runtime of its own on the system's clock, so this runs what it keeps for idle callers over a
    /// whole cell on virtual time: Control, a node, its keepers and an erase that waits its real time.
    #[test]
    fn an_erase_that_runs_out_while_an_embedded_caller_is_idle_takes_its_transaction_and_its_cursor() {
        let det = DeterministicEffects::new(Seed(15), FaultPlan::empty()).unwrap();
        let effects = det.effects();
        det.block_on(Box::pin(async move {
            let clock = Arc::clone(effects.monotonic());
            let now = effects.wall().now().to_system_time().unwrap();
            let media = MemoryMedia::simulated(effects, Default::default()).unwrap();
            let cache = rtdb_scratch::LocalDirectory::create().unwrap();
            let (control, driver) = assemble(media.embedded_control_spec(), media.control_providers().await.unwrap()).await.unwrap();
            let controls = tokio::spawn(driver.run());
            control.lifecycle().serving().await.unwrap();
            let spec = media.embedded_node_spec(cache.path(), 512 << 20, now).unwrap();
            let (node, driver) = assemble(spec, media.providers("local").await.unwrap()).await.unwrap();
            let serves = tokio::spawn(driver.run());
            let attachment = node.attach("held").await.unwrap();
            let server = attachment.session().clone();
            let open = || {
                let principal = server.authenticator().authenticate_default_trust().unwrap();
                let mut session = server.node().session(attachment.catalog(), principal).unwrap();
                session.state_mut().finish_opening();
                session
            };

            let held = Arc::new(HeldReads::default());
            let judged = Arc::clone(&held);
            let judges = tokio::spawn(rtdb_session::judge_in_rounds(server.node().monotonic(), move || judged.judgements()));
            let mut eraser = open();
            write(&mut eraser, "INSERT INTO docs (_id, v) VALUES (1, 'one'), (2, 'two')").await;

            let mut session = open();
            session.state_mut().begin().unwrap();
            drop(session.query_sql("SELECT v FROM docs", Vec::new()).await.unwrap());
            assert_eq!(session.state().status(), TransactionStatus::Reading);
            let watch = session.state().held_watch();
            let transaction = Arc::new(SessionState::new(Some(session)));
            held.keep_session(&transaction, watch);
            let mut reader = open();
            let (cursor, token) = (CursorState::open(reader.query_sql("SELECT v FROM docs", Vec::new()).await.unwrap().into(), Snapshot::Renewed), CancellationToken::new());
            let of_transaction = CursorState::open(reader.query_sql("SELECT v FROM docs", Vec::new()).await.unwrap().into(), Snapshot::Kept);
            held.keep_cursor(&of_transaction, CancellationToken::new());
            held.keep_cursor(&cursor, token.clone());

            write(&mut eraser, "ERASE FROM docs WHERE _id = 1").await;
            let erased = clock.now();
            clock.sleep_until(erased.saturating_add(INFLIGHT / 2)).await;
            assert_eq!(transaction.lock().await.as_ref().unwrap().state().status(), TransactionStatus::Reading, "the erase has not run out");
            assert!(cursor.lock().is_ok() && !token.is_cancelled());

            clock.sleep_until(erased.saturating_add(INFLIGHT)).await;
            assert_eq!(transaction.lock().await.as_ref().unwrap().state().status(), TransactionStatus::Failed);
            assert!(token.is_cancelled());
            let refusal = cursor.lock().as_ref().err().cloned().expect("the cursor let its rows go");
            assert_eq!(refusal.code.name, "rtdb/erased-since-basis");
            assert_eq!(of_transaction.lock().as_ref().err().unwrap().code, rtdb_session::errors::SERIALIZATION_FAILURE);
            clock.sleep(HeldJudgement::EVERY * 2).await;
            assert_eq!(cursor.lock().as_ref().err().unwrap().code, refusal.code, "it keeps its first reason");

            {
                let mut session = transaction.lock().await;
                let session = session.as_mut().unwrap();
                assert_eq!(session.require_told().unwrap_err().code, rtdb_session::errors::SERIALIZATION_FAILURE, "no SHOW is answered first");
                for _ in 0..2 {
                    assert_eq!(session.state_mut().read_basis().await.unwrap_err().code, rtdb_session::errors::SERIALIZATION_FAILURE);
                }
                assert_eq!(session.state_mut().commit_tx(None).await.unwrap_err().code, rtdb_session::errors::SERIALIZATION_FAILURE);
                session.state_mut().begin().unwrap();
                drop(session.query_sql("SELECT v FROM docs", Vec::new()).await.unwrap());
                assert_eq!(session.state().status(), TransactionStatus::Reading, "a new transaction reads on");
            }
            judges.abort();
            drop((transaction, cursor, reader, eraser, server, attachment));
            node.shutdown();
            serves.await.unwrap().unwrap();
            control.shutdown();
            controls.await.unwrap().unwrap();
        }));
    }
}

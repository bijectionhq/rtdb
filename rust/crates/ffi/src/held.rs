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

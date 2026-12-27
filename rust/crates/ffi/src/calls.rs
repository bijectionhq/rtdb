//! The calls of a region that run under an operation, so that `cancel` of the object they were made on ends them.
//!
//! An operation ends every call that ever names it. A session, a statement and a database only end those that run now, and
//! their next call runs.
#![forbid(unsafe_code)]

use std::{collections::BTreeMap, sync::Arc};
use parking_lot::Mutex;
use tokio_util::sync::CancellationToken;
use crate::statement::{SessionHandle, StatementHandle};

/// Which object a call was made on, by its address. The call holds the object, so no other one has the address meanwhile.
struct Site { session: usize, statement: Option<usize> }

struct Entry { site: Site, token: CancellationToken }

#[derive(Default)]
struct Table { next: u64, running: BTreeMap<u64, Entry> }

#[derive(Default)]
pub(crate) struct Calls(Mutex<Table>);

/// One call, until it is dropped.
pub(crate) struct Running { calls: Arc<Calls>, id: u64, token: CancellationToken }

impl Running {
    /// Ends with the operation of the call, and when the call is cancelled through its object.
    pub(crate) fn token(&self) -> &CancellationToken { &self.token }
}
impl Drop for Running { fn drop(&mut self) { self.calls.0.lock().running.remove(&self.id); } }

fn address<T>(object: &T) -> usize { std::ptr::from_ref(object).addr() }

impl Calls {
    /// Begins a call under `operation`.
    pub(crate) fn enter(
        self: &Arc<Self>, operation: &CancellationToken, session: &SessionHandle, statement: Option<&StatementHandle>,
    ) -> Running {
        self.begin(operation, Site { session: address(session), statement: statement.map(address) })
    }

    fn begin(self: &Arc<Self>, operation: &CancellationToken, site: Site) -> Running {
        let token = operation.child_token();
        let mut table = self.0.lock();
        let id = table.next;
        table.next += 1;
        table.running.insert(id, Entry { site, token: token.clone() });
        Running { calls: Arc::clone(self), id, token }
    }

    pub(crate) fn cancel_all(&self) { self.cancel(|_| true); }
    /// Ends the calls on a session and on its statements.
    pub(crate) fn cancel_of_session(&self, session: &SessionHandle) { self.cancel(|site| site.session == address(session)); }
    pub(crate) fn cancel_of_statement(&self, statement: &StatementHandle) {
        self.cancel(|site| site.statement == Some(address(statement)));
    }

    #[cfg(test)]
    pub(crate) fn running(&self) -> usize { self.0.lock().running.len() }

    fn cancel(&self, named: impl Fn(&Site) -> bool) {
        let tokens: Vec<_> = self.0.lock().running.values().filter(|call| named(&call.site)).map(|call| call.token.clone()).collect();
        // Outside the lock: a token wakes whoever waits for it.
        for token in tokens { token.cancel(); }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_cancel_ends_the_calls_of_its_object_that_run_and_no_later_one() {
        let (calls, operation) = (Arc::<Calls>::default(), CancellationToken::new());
        let begin = |session, statement| calls.begin(&operation, Site { session, statement });
        let ended = |running: &[&Running]| running.iter().map(|running| running.token().is_cancelled()).collect::<Vec<_>>();

        let (session, statement, sibling, other) = (begin(1, None), begin(1, Some(10)), begin(1, Some(11)), begin(2, Some(20)));
        calls.cancel(|site| site.statement == Some(10));
        assert_eq!(ended(&[&session, &statement, &sibling, &other]), [false, true, false, false]);
        calls.cancel(|site| site.session == 1);
        assert_eq!(ended(&[&session, &statement, &sibling, &other]), [true, true, true, false]);
        let later = begin(1, Some(10));
        assert!(!later.token().is_cancelled() && !operation.is_cancelled());

        calls.cancel_all();
        assert_eq!(ended(&[&other, &later]), [true, true]);
        drop((session, statement, sibling, other, later));
        assert_eq!(calls.running(), 0);

        let next = begin(1, None);
        operation.cancel();
        assert!(next.token().is_cancelled(), "an operation still ends the calls that name it");
    }
}

//! How long the act of a due may run.
//!
//! The runner renews the claim on a due while its act runs, so without a limit an act that hangs would keep its due from
//! every node for ever. An act gets three limits:
//!
//! - After [`ASKED_AFTER`] it is asked to stop at its next step, and its due is taken up again at once. No work is lost.
//! - After [`STOPPED_AFTER`] it is dropped at the await where it stands, and its due fails under [`DUE_STOPPED`].
//! - A wait for the turn of a database ends after [`TURN_WITHIN`], and the due goes back as one whose time has not come.
//!
//! # Why an act may be dropped
//!
//! A drop at an await is what a crash of the node there is, and each kind survives that: an act already stops so when its
//! claim is lost. One thing is left, which a crash has too. A request that was sent before the drop can land up to one request
//! timeout later, beside the next act of the same due. That is safe for these reasons:
//!
//! - A create writes only where nothing is stored, and a replace only over the version that was read. The late one loses.
//! - A register of the control plane, a root register and the row of key leases carry an identity of their write (`WriteId`), so a delete
//!   by tag cannot hit a value that was written again. Such a delete is every delete of a register.
//! - The other records have no such identity, and a store can give the same tag to the same bytes. So each of them is deleted
//!   only after a fact that is permanent, and none is written again after it: the index entries of a lineage after the child
//!   is spent, unlinked or disposed; a claim after a root holds its object or the name of the object is closed; the record
//!   of a retirement after its objects are gone; a staged payload after its key is destroyed; the journal of a segment after
//!   the disposal, and the release of its keepers after each of them showed that it is gone; the lease of a stream after its id is spent; a birth record after the
//!   disposal. The cursors of the key sweep and of the segment drops can come again, and one that is lost begins its sweep
//!   from the start.
//! - An object is deleted only after its name is closed for ever, or after its database has ended. A held answer is deleted
//!   below a floor that was raised first, and no write below the floor is accepted. The destruction of a key is final.
//! - An append to a log is fenced by the segment and the epoch of its writer.
//!
//! By kind: an erasure writes creates, replaces over a read version, closed names and destroyed keys. A disposal and a
//! collection add the deletes above. The kinds of a fork (`Fork`, `ForkEdge`, `ForkStaging`, `LateBirth`, `Unbound`) write
//! registers with a write identity, lineage records of a spent or unlinked child, and one seal of a head by its version. The
//! kinds that go to a writer only ask it. So every kind has the hard limit.
//!
//! An act that a kind started beside itself, so that it runs to its end (`StartedActs`), is not dropped. Only the wait for it
//! ends. An erase job in the task of a writer has no limit either, and no upload compares the lease of its job before it is
//! sent. Neither needs repair: a job that wakes late, whatever its lease says, stores no row that collection or disposal
//! misses, because it claims first and asks for the mark of its database after that (`rtdb_unit_store::publication::ending`),
//! a claim is given up only once its name is closed and its key is gone, and a late swap finds its generation closed.
//!
//! # What follows for the claim
//!
//! A claim is renewed for at most [`STOPPED_AFTER`], and stands for one escalation ceiling after the last renewal. The premise
//! of the law about owed promises (`Served.claimed`) is therefore [`claimed_at_most`].

use std::{pin::pin, sync::atomic::{AtomicU64, Ordering}, time::Duration};

use logkeeper_effects::{Monotonic, Tick};
use rtdb_cell_registers::errors::{DUE_STOPPED, TURN_KEPT};
use rtdb_effects::act::{ActWatch, Turns};
use rtdb_value::error::{Anomaly, Result};

use crate::maintenance::due_queue::DueKind;

#[path = "limits_step.rs"]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod limits_step;
use limits_step::{self as step, Ending};

/// When an act is asked to stop. Most acts end within seconds. One that works for longer than this has a long list to go
/// through, and holds one of the few wakes of the node and the one standby of its shard meanwhile.
pub const ASKED_AFTER: Duration = Duration::from_secs(5 * 60);

/// When an act is dropped. It has to be longer than the longest single step, because a step that is always dropped never
/// ends. The longest known step rewrites or replays one database. `rtdb_due_longest_step_seconds` measures the steps, so that
/// this can be corrected by facts.
pub const STOPPED_AFTER: Duration = Duration::from_secs(60 * 60);

/// How long an act waits for the turn of a database. The one that has the turn may work lawfully for longer, and nothing is
/// gained by waiting beside it.
pub const TURN_WITHIN: Duration = Duration::from_secs(30);

const _: () = assert!(step::are_ordered(TURN_WITHIN.as_secs(), ASKED_AFTER.as_secs(), STOPPED_AFTER.as_secs()));

/// The longest time for which one act keeps its due from every other node, on this node's clock: the due is indexed no later
/// than this after the claim was sent. One request that renews can be on its way when the act is stopped, and lands in it.
pub const fn claimed_at_most(ceiling: Duration) -> Duration { STOPPED_AFTER.saturating_add(ceiling) }

const KINDS: usize = DueKind::ALL.len();

/// The longest time from the request to stop until the act ended, by kind, in milliseconds. For the acts of every runner of
/// this process, and for the passes that it runs for other nodes.
static LONGEST_STEPS: [AtomicU64; KINDS] = [const { AtomicU64::new(0) }; KINDS];

/// The longest step seen of each kind that was asked to stop at all, in milliseconds. A kind without a place to stop counts
/// its whole rest as one step.
pub fn longest_steps() -> impl Iterator<Item = (&'static str, u64)> {
    DueKind::ALL.into_iter().zip(&LONGEST_STEPS)
        .map(|(kind, longest)| (kind.as_str(), longest.load(Ordering::Relaxed)))
        .filter(|(_, longest)| step::is_seen(*longest))
}

#[allow(clippy::indexing_slicing, reason = "A kind numbers its place in `DueKind::ALL`, which the build checks.")]
fn measure(kind: DueKind, rest: Duration) {
    LONGEST_STEPS[kind as usize].fetch_max(step::step_ms(rest.as_millis()), Ordering::Relaxed);
}

/// How an act under the limits ended.
pub struct Ended<T> {
    pub result: Result<T>,
    /// It stopped at a step as it was asked, so the rest is owed whatever it answered.
    pub stopped_short: bool,
}

/// The end of an act of `kind` that was asked to stop at `asked`, with its last step measured.
fn ended<T>(clock: &dyn Monotonic, kind: DueKind, ending: &Ending, asked: Option<Tick>, short: bool, result: Result<T>) -> Ended<T> {
    if let Some(asked) = step::measured_from(ending, asked) { measure(kind, clock.now().saturating_duration_since(asked)); }
    Ended { result, stopped_short: step::stopped_short(ending, short) }
}

/// Runs `act`, which serves a due of `kind`, under the limits of this module. `subject` names the due in the log.
///
/// The act is dropped when this returns or is dropped.
pub async fn within_limits<T>(
    clock: &dyn Monotonic, kind: DueKind, subject: &str, act: impl std::future::Future<Output = Result<T>>,
) -> Ended<T> {
    let watch = ActWatch::default();
    let mut act = pin!(watch.over(act));
    let mut kept = pin!(watch.kept_from_turn(clock, TURN_WITHIN, Turns::Each));
    let (mut ask, mut stop) = (clock.sleep(ASKED_AFTER), clock.sleep(STOPPED_AFTER));
    let mut asked = None;
    loop {
        tokio::select! {
            biased;
            result = &mut act => return ended(clock, kind, &Ending::Answered, asked, watch.stopped_short(), result),
            () = &mut kept => {
                tracing::warn!(key = subject, "A due waited too long for the turn of its database; it goes back and comes again");
                let refusal = Anomaly::from_code(TURN_KEPT, "Another act has the turn of the database");
                return ended(clock, kind, &Ending::Kept, asked, watch.stopped_short(), Err(refusal));
            }
            () = &mut stop => {
                tracing::error!(target: "rtdb::incident", key = subject, kind = kind.as_str(), code = %DUE_STOPPED.name,
                    minutes = step::minutes(STOPPED_AFTER.as_secs()),
                    "The act of a due did not end and was stopped. The due is tried again. If this comes again, look at what the act waits for");
                let refusal = Anomaly::from_code(DUE_STOPPED, "The act of the due did not end within its hard limit");
                return ended(clock, kind, &Ending::Dropped, asked, watch.stopped_short(), Err(refusal));
            }
            () = &mut ask, if step::may_ask(asked.is_some()) => {
                watch.ask();
                asked = Some(clock.now());
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test(start_paused = true)]
    async fn an_act_that_looks_stops_soon_and_one_that_hangs_is_dropped_under_its_own_code() {
        let clock = rtdb_effects::system::monotonic();
        let began = clock.now();
        let step = Duration::from_secs(20);
        let ended = within_limits(clock.as_ref(), DueKind::Erasure, "erasure", async {
            let mut steps = 0;
            while !rtdb_effects::act::stops() { clock.sleep(step).await; steps += 1; }
            Ok(steps)
        }).await;
        assert!(ended.stopped_short && ended.result.unwrap() > 1);
        assert!(clock.now().saturating_duration_since(began) <= ASKED_AFTER + step);

        let began = clock.now();
        let hung = within_limits(clock.as_ref(), DueKind::Fork, "fork", std::future::pending::<Result<()>>()).await;
        assert_eq!(hung.result.unwrap_err().code, DUE_STOPPED);
        assert!(clock.now().saturating_duration_since(began) < claimed_at_most(Duration::from_secs(60)));
        assert!(longest_steps().any(|(kind, longest)| kind == DueKind::Fork.as_str() && longest >= 55 * 60 * 1_000));

        let short = within_limits(clock.as_ref(), DueKind::Collect, "collect", async { Ok(7) }).await;
        assert_eq!((short.result.unwrap(), short.stopped_short), (7, false));
    }

    #[tokio::test(start_paused = true)]
    async fn a_due_does_not_wait_long_for_a_turn() {
        let clock = rtdb_effects::system::monotonic();
        let began = clock.now();
        let ended = within_limits(clock.as_ref(), DueKind::Unbound, "unbound", async {
            let _wait = rtdb_effects::act::waits_for_turn();
            std::future::pending::<Result<()>>().await
        }).await;
        assert_eq!(ended.result.unwrap_err().code, TURN_KEPT);
        assert!(clock.now().saturating_duration_since(began) < ASKED_AFTER);
    }
}

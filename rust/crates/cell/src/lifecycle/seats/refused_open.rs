//! Tells an operator of a database that no writer opens. Every refusal of an open is told, unless it is one that passes by
//! itself or the database is meant to have no writer. One that passes is told as well once it lasts.

use rtdb_value::error::public;
use std::collections::BTreeMap;

use bijection_effects::Tick;
use parking_lot::Mutex;
use rtdb_observe::Incident;
use rtdb_value::error::{Code, ConflictKind, FaultKind, InterruptedKind, Kind, NotFoundKind, RouteRefusal};

use super::*;

#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod refused_open_step;

use refused_open_step::{AfterRoll, Says};

/// Databases that no writer opens, whose loss cannot be declared, whose root gives no fork, or whose End names a damaged record. Counted once when it begins,
/// and again after each [`TOLD_AGAIN_AFTER`] in which somebody tries.
pub const OPEN_REFUSED_TOTAL: &str = "rtdb_open_refused_total";

/// Counts the refusals of every code that [`METRICS`] does not name. The detail of the incident begins with their own code.
pub const OPEN_REFUSED: Code = Code::new("rtdb/open-refused", Kind::Fault(FaultKind::Internal));

/// Metric name and anomaly code for each series a host registers at startup.
pub const METRICS: [(&str, Code); 13] = [
    (OPEN_REFUSED_TOTAL, rtdb_writer::errors::GENESIS_MISSING), (OPEN_REFUSED_TOTAL, rtdb_cell_registers::errors::LOSS_UNCOVERED),
    (OPEN_REFUSED_TOTAL, rtdb_writer::errors::SEGMENT_FORGOTTEN), (OPEN_REFUSED_TOTAL, rtdb_value::errors::BEHIND_SCHEMA),
    (OPEN_REFUSED_TOTAL, rtdb_fold_persisted::errors::FOLD_ENCODER), (OPEN_REFUSED_TOTAL, rtdb_tx_contract::errors::MULTI_REPLAY),
    (OPEN_REFUSED_TOTAL, rtdb_value::errors::FORMAT_UNSUPPORTED),
    (OPEN_REFUSED_TOTAL, rtdb_budget::errors::MEMORY_BUDGET_EXCEEDED),
    (OPEN_REFUSED_TOTAL, rtdb_fold_persisted::errors::INSTALL_REFUSED), (OPEN_REFUSED_TOTAL, rtdb_log::errors::HEAD_DAMAGED),
    (OPEN_REFUSED_TOTAL, rtdb_frame_evidence::errors::REPLICATION_DIFFERS), (OPEN_REFUSED_TOTAL, OPEN_REFUSED),
    (OPEN_REFUSED_TOTAL, rtdb_cell_registers::errors::TERMINAL_EVIDENCE_DAMAGED),
];

/// How long a refusal that lasts stays untold after it was told. The alert looks back twice as long.
const TOLD_AGAIN_AFTER: Duration = Duration::from_secs(30 * 60);

/// How long a refusal that passes by itself may go on before it is told. A failover and a move end well within it.
const PASSES_WITHIN: Duration = Duration::from_secs(5 * 60);

/// Refused tries belong to one trouble unless a writer opens between them or nobody tries for this long.
const ONE_TROUBLE_WITHIN: Duration = Duration::from_secs(2 * 60 * 60);

fn says(refused: &Anomaly) -> Says {
    let elsewhere = refused.code.is_one_of(&[rtdb_cell_registers::errors::SEAT_REFUSED, rtdb_writer::errors::ROOT_DAMAGED]);
    // A node keeps its replication policy, so no later try on it reads what another one wrote.
    let lasts = refused.code.is_one_of(&[rtdb_cell_registers::errors::LOSS_UNCOVERED, rtdb_frame_evidence::errors::REPLICATION_DIFFERS]);
    // The step stood over a head, a writer or a segment that another step has replaced since.
    let moved = refused.code.is_one_of(&[
        rtdb_cell_registers::errors::PARKED_SEAL_MOVED,
        rtdb_cell_registers::errors::MOVE_CONFLICT, rtdb_writer::errors::RESTORE_HEAD_MOVED,
        rtdb_log::errors::LOG_CONFLICT, rtdb_log::errors::REFUSED_CONFLICT, rtdb_log::errors::REFUSED_FORBIDDEN,
        rtdb_log::errors::REFUSED_NOT_FOUND,
    ]);
    refused_open_step::says_of(elsewhere, lasts, moved, kind_says(&refused.code))
}

/// What a refusal says whose code does not speak for itself.
fn kind_says(code: &Code) -> Says {
    match code.detail {
        Some(public::SUSPENDED | public::QUARANTINED) => return Says::ToldElsewhere,
        Some(public::HEAD_MOVED | public::WRITER_EPOCH_STALE | public::STANDING_STATE | public::NO_HEAD) => return Says::Passing,
        _ => {}
    }
    match &code.kind {
        Kind::NotFound(NotFoundKind::Database)
        | Kind::Route(RouteRefusal::Gone | RouteRefusal::Moved { .. })
        | Kind::Interrupted(InterruptedKind::Equivocated) => Says::ToldElsewhere,
        // A standing that has just changed reads like one that does not fit its head.
        Kind::Conflict(ConflictKind::Fenced)
        | Kind::Route(RouteRefusal::NotHere { .. } | RouteRefusal::WriterClosing | RouteRefusal::NoWriter | RouteRefusal::NotSeat)
        | Kind::Interrupted(_) | Kind::Busy(_) | Kind::Unavailable(_) => Says::Passing,
        Kind::Conflict(_) | Kind::NotFound(_) | Kind::Incorrect(_) | Kind::Unsupported(_) | Kind::Forbidden(_) | Kind::Fault(_) => Says::Lasting,
    }
}

const KEEPERS_DOWN: &str = "Leave the disks of its keepers as they are. Bring back every keeper that is down";

/// What an operator does about the refusals whose code asks for something of its own.
const ADVICE: [(Code, &str); 9] = [
    (rtdb_log::errors::HEAD_DAMAGED,
        "Its head contradicts itself, and that says nothing of its records. Do not delete or replace the head, retire none of its keys, \
         keep the disks of its keepers, and contact the developers with this line. A Drop of it is refused for good, because its legal \
         holds are in the same head and can't be checked. Its data can be served again only by a new database under another id"),
    (rtdb_frame_evidence::errors::REPLICATION_DIFFERS, "Its records are whole. Only a node with the replication policy that wrote them opens it"),
    (rtdb_value::errors::BEHIND_SCHEMA, "Its records are whole. A node of the build that wrote them, or a later one, opens it"),
    (rtdb_fold_persisted::errors::FOLD_ENCODER, "Its records are whole. Only a node of a build with the encoder that wrote them opens it"),
    (rtdb_writer::errors::SEGMENT_FORGOTTEN,
        "Keep its head and the disks of its keepers as they are, and contact the developers with this line. No tool repairs this"),
    (rtdb_writer::errors::GENESIS_MISSING, KEEPERS_DOWN),
    (rtdb_cell_registers::errors::LOSS_UNCOVERED, KEEPERS_DOWN),
    (rtdb_cell_registers::errors::TERMINAL_EVIDENCE_DAMAGED,
        "It has ended, and a lost one is continued by its successor. Put the exact bytes of the record back if a copy exists. \
         Until then nothing that needs the record is deleted"),
    (rtdb_budget::errors::MEMORY_BUDGET_EXCEEDED, "Its records are whole. Open it on a node with more free memory"),
];

/// What an operator does about `refused`.
fn advice(refused: &Anomaly) -> &'static str {
    if let Some((_, own)) = ADVICE.iter().find(|(code, _)| *code == refused.code) {
        own
    } else if refused_open_step::may_pass(says(refused)) {
        "Its records are kept. Look at the keepers, the object store and the key home, and at the load of the node"
    } else {
        "Its records are kept. Keep its head, its objects and the disks of its keepers as they are, and contact the developers with this line"
    }
}

/// The tries at one database that were refused for a reason that passes by itself.
struct Trying {
    since: Tick,
    /// When the trouble is over if nobody tries again.
    until: Tick,
}

/// What was refused.
#[derive(Clone, Copy, Debug, Eq, Ord, PartialEq, PartialOrd)]
enum Asked {
    /// A writer of the database, or the declaration of its loss.
    Itself,
    /// A fork of it, which gets no head. The database can have a writer all the while.
    Fork,
}

#[derive(Default)]
struct Refusals {
    /// Until when each refusal counts as told.
    told: BTreeMap<(Db, Asked, &'static str), Tick>,
    trying: BTreeMap<Db, Trying>,
}

/// Passive: which databases were refused, and what of it was told.
#[derive(Default)]
pub(super) struct RefusedOpens(Mutex<Refusals>);

impl RefusedOpens {
    /// The incident of an open that was `refused`, unless that is told elsewhere, may still pass or was told a short time
    /// ago.
    fn opening(&self, db: Db, refused: &Anomaly, now: Tick) -> Option<Incident> {
        let says = says(refused);
        let mut refusals = self.0.lock();
        let lasted = refused_open_step::may_pass(says).then(|| refusals.tried(db, now));
        if !refused_open_step::is_told(says, lasted.map(|lasted| lasted.as_nanos()), PASSES_WITHIN.as_nanos()) { return None; }
        refusals.tell(db, Asked::Itself, refused, lasted, now)
    }

    /// The incident of a roll that was refused after it took the writer down, as of a refused open. A writer that is still
    /// `held` serves on, and a fresh one ends the trouble.
    fn rolling(&self, db: Db, rolled: &Result<Rolled>, held: bool, now: Tick) -> Option<Incident> {
        let refused = rolled.as_ref().err();
        match refused_open_step::after_roll(matches!(rolled, Ok(Rolled::Reseated(_))), refused.is_some(), held) {
            AfterRoll::Opened => {
                self.opened(db);
                None
            }
            AfterRoll::Refused => self.opening(db, refused?, now),
            AfterRoll::Quiet => None,
        }
    }

    /// The incident of a declared loss that was `refused`. Most of its refusals answer the operator who ordered it, so only
    /// those of [`METRICS`] that last are told.
    fn declaring(&self, db: Db, refused: &Anomaly, now: Tick) -> Option<Incident> {
        if !refused_open_step::tells_loss(says(refused), named(refused)) { return None; }
        self.0.lock().tell(db, Asked::Itself, refused, None, now)
    }

    /// The incident of a fork of `parent` that was `refused` because a root cannot be installed. Every other refusal of a
    /// fork answers its caller.
    fn forking(&self, parent: Db, refused: &Anomaly, now: Tick) -> Option<Incident> {
        if refused.code != rtdb_fold_persisted::errors::INSTALL_REFUSED { return None; }
        self.0.lock().tell(parent, Asked::Fork, refused, None, now)
    }

    fn opened(&self, db: Db) {
        let mut refusals = self.0.lock();
        refusals.told.retain(|(refused, asked, _), _| refused_open_step::stays_told(*refused == db, *asked == Asked::Fork));
        refusals.trying.remove(&db);
    }
}

fn named(refused: &Anomaly) -> bool { METRICS.iter().any(|(_, code)| *code == refused.code) }

impl Refusals {
    /// Counts a refused try at `db` and says how long its trouble lasts.
    fn tried(&mut self, db: Db, now: Tick) -> Duration {
        self.trying.retain(|_, trying| trying.until > now);
        let trying = self.trying.entry(db).or_insert(Trying { since: now, until: now });
        trying.until = now.saturating_add(ONE_TROUBLE_WITHIN);
        now.saturating_duration_since(trying.since)
    }

    fn tell(&mut self, db: Db, asked: Asked, refused: &Anomaly, lasted: Option<Duration>, now: Tick) -> Option<Incident> {
        self.told.retain(|_, until| *until > now);
        let key = (db, asked, refused.code.name);
        if self.told.contains_key(&key) { return None; }
        self.told.insert(key, now.saturating_add(TOLD_AGAIN_AFTER));
        let minutes = lasted.map(|lasted| refused_open_step::minutes(lasted.as_secs()));
        let code = if named(refused) { refused.code.name } else { OPEN_REFUSED.name };
        Some(Incident::new(OPEN_REFUSED_TOTAL, code, detail(asked, refused, minutes)).with_database(db.0.to_string()))
    }
}

/// What the incident of a refusal says. `minutes` is how long its trouble lasts, unless it was told at once.
fn detail(asked: Asked, refused: &Anomaly, minutes: Option<u64>) -> String {
    let mut detail = format!("{refused}. ");
    if asked == Asked::Fork { detail.push_str("A fork of this database was refused. "); }
    if let Some(at) = refused.context.get(rtdb_tx_contract::errors::REFUSED_RECORD) {
        detail.push_str(&format!("The record at position {at} was refused. "));
    }
    if let Some(minutes) = minutes {
        detail.push_str(&format!("This node has opened no writer of it since the first refusal {minutes} minutes ago. "));
    }
    detail.push_str("Do not reset or drop the database. ");
    if refused_open_step::warns_of_loss(minutes) { detail.push_str("Do not declare a loss. "); }
    detail.push_str(advice(refused));
    detail
}

impl Seats {
    /// Tells an operator of an open of `db` that was `refused`, if no try on this node ends that by itself.
    pub(in crate::lifecycle) fn report_refused_open(&self, db: Db, refused: &Anomaly) {
        self.tell(self.refused_opens.opening(db, refused, self.own.monotonic().now()));
    }

    /// Tells an operator of a roll that left `db` without a writer.
    pub(super) fn report_rolled(&self, db: Db, rolled: &Result<Rolled>) {
        self.tell(self.refused_opens.rolling(db, rolled, self.held(db).is_some(), self.own.monotonic().now()));
    }

    /// Tells an operator when a gap, a damaged head or another build or policy refuses to declare `db` lost or to end it.
    pub(in crate::lifecycle) fn report_refused_loss(&self, db: Db, refused: &Anomaly) {
        self.tell(self.refused_opens.declaring(db, refused, self.own.monotonic().now()));
    }

    /// Tells an operator of a fork of `parent` that no repeat of the request makes. The child has no head, so no open of it
    /// is refused and told.
    pub(super) fn report_refused_fork(&self, parent: Db, refused: &Anomaly) {
        self.tell(self.refused_opens.forking(parent, refused, self.own.monotonic().now()));
    }

    fn tell(&self, incident: Option<Incident>) {
        if let Some(incident) = incident { self.databases.opener().incidents().record(incident); }
    }

    /// This node writes `db`, so its next refusal begins a new trouble.
    pub(in crate::lifecycle) fn opened(&self, db: Db) { self.refused_opens.opened(db); }
}

#[cfg(test)]
mod tests {
    use super::*;

    const DB: Db = Db(uuid::Uuid::from_u128(1));
    const MINUTE: Duration = Duration::from_secs(60);

    fn refused(code: Code) -> Anomaly { Anomaly::from_code(code, "refused") }

    fn start() -> (RefusedOpens, Tick) { (RefusedOpens::default(), Tick::from_std(std::time::Instant::now())) }

    #[test]
    fn a_roll_that_leaves_no_writer_is_told_at_once_and_one_that_kept_its_writer_is_not() {
        let (opens, now) = start();
        let refused = || Err(refused(rtdb_writer::errors::GENESIS_MISSING));
        assert!(opens.rolling(DB, &refused(), true, now).is_none(), "the writer serves on");
        assert!(opens.rolling(DB, &Ok(Rolled::Released), false, now).is_none(), "another writer took over");
        let told = opens.rolling(DB, &refused(), false, now).expect("nobody has to wake the database first");
        assert_eq!((told.kind, told.database), (OPEN_REFUSED_TOTAL, Some(DB.0.to_string())));
        assert!(opens.rolling(DB, &refused(), false, now).is_none(), "told once");
        assert!(opens.rolling(DB, &Ok(Rolled::Reseated(no_reopening()())), true, now).is_none());
        assert!(opens.rolling(DB, &refused(), false, now).is_some(), "a fresh writer ended the first trouble");
    }

    #[test]
    fn a_gap_is_told_once_and_again_while_it_lasts() {
        let (opens, now) = start();
        let gap = refused(rtdb_writer::errors::GENESIS_MISSING);
        let told = opens.opening(DB, &gap, now).expect("the first refusal is told");
        assert_eq!((told.kind, told.code), (OPEN_REFUSED_TOTAL, rtdb_writer::errors::GENESIS_MISSING.name));
        assert_eq!(told.database, Some(DB.0.to_string()));
        assert!(opens.opening(DB, &gap, now.saturating_add(MINUTE)).is_none(), "a retry is not told");
        assert!(opens.opening(DB, &refused(rtdb_writer::errors::SEGMENT_FORGOTTEN), now).is_some(), "another reason is told");
        assert!(opens.opening(Db(uuid::Uuid::from_u128(2)), &gap, now).is_some(), "another database is told");
        assert!(opens.opening(DB, &gap, now.saturating_add(TOLD_AGAIN_AFTER)).is_some(), "it still lasts");
    }

    #[test]
    fn an_open_database_is_told_at_once_when_it_fails_again() {
        let (opens, now) = start();
        let other = Db(uuid::Uuid::from_u128(2));
        let gap = refused(rtdb_writer::errors::GENESIS_MISSING);
        assert!(opens.opening(DB, &gap, now).is_some() && opens.opening(other, &gap, now).is_some());
        opens.opened(DB);
        assert!(opens.opening(DB, &gap, now).is_some());
        assert!(opens.opening(other, &gap, now).is_none(), "the other database did not open");
    }

    #[test]
    fn a_damaged_end_record_is_told_and_an_unread_one_is_not() {
        let (opens, now) = start();
        assert!(opens.declaring(DB, &refused(rtdb_cell_registers::errors::TERMINAL_EVIDENCE_UNSETTLED), now).is_none());
        let told = opens.declaring(DB, &refused(rtdb_cell_registers::errors::TERMINAL_EVIDENCE_DAMAGED), now).expect("damage is told");
        assert_eq!(told.code, rtdb_cell_registers::errors::TERMINAL_EVIDENCE_DAMAGED.name);
        assert!(told.detail.contains("exact bytes"));
    }

    #[test]
    fn a_database_of_another_encoder_is_told_as_whole() {
        let (opens, now) = start();
        let told = opens.opening(DB, &refused(rtdb_fold_persisted::errors::FOLD_ENCODER), now).expect("the refusal is told");
        assert_eq!(told.code, rtdb_fold_persisted::errors::FOLD_ENCODER.name);
        assert!(told.detail.contains("Its records are whole"));
    }

    #[test]
    fn an_unknown_code_is_told_with_its_name() {
        let (opens, now) = start();
        let unknown = Code::new("rtdb.test/never-listed", Kind::Fault(FaultKind::Internal));
        let told = opens.opening(DB, &refused(unknown), now).expect("a code that nobody listed is told");
        assert_eq!((told.kind, told.code), (OPEN_REFUSED_TOTAL, OPEN_REFUSED.name));
        assert!(told.detail.starts_with("rtdb.test/never-listed"));
    }

    #[test]
    fn a_refused_record_is_told_with_its_position() {
        let (opens, now) = start();
        let replay = rtdb_tx::replay::refused_at(refused(rtdb_tx_contract::errors::MULTI_REPLAY), rtdb_storage_encoding::coord::Lsn(4711));
        let told = opens.opening(DB, &replay, now).expect("the refusal is told");
        assert_eq!(told.code, rtdb_tx_contract::errors::MULTI_REPLAY.name);
        assert!(told.detail.contains("position 4711") && told.detail.contains("Do not reset"));
    }

    #[test]
    fn a_refusal_that_passes_is_told_once_it_lasts() {
        for code in [
            rtdb_log::errors::MOVING, rtdb_log::errors::HEAD_MOVED, rtdb_log::errors::LOG_UNAVAILABLE,
            rtdb_budget::errors::MEMORY_BUDGET_EXCEEDED, STANDING_STATE,
        ] {
            let (opens, now) = start();
            let passing = refused(code);
            assert!(opens.opening(DB, &passing, now).is_none());
            assert!(opens.opening(DB, &passing, now.saturating_add(MINUTE)).is_none());
            assert!(opens.opening(DB, &passing, now.saturating_add(PASSES_WITHIN)).is_some());
            opens.opened(DB);
            assert!(opens.opening(DB, &passing, now.saturating_add(PASSES_WITHIN + MINUTE)).is_none(), "an open ends it");
        }
    }

    #[test]
    fn refusals_that_pass_are_one_series_over_every_wake_and_code() {
        let (opens, now) = start();
        let (short, moving) = (refused(rtdb_budget::errors::MEMORY_BUDGET_EXCEEDED), refused(rtdb_log::errors::MOVING));
        assert!(opens.opening(DB, &short, now).is_none());
        assert!(opens.opening(DB, &moving, now.saturating_add(MINUTE * 2)).is_none());
        assert!(opens.opening(DB, &short, now.saturating_add(MINUTE * 6)).is_some(), "a wake does not start the time again");
        assert!(opens.opening(DB, &short, now.saturating_add(MINUTE * 7)).is_none(), "it was just told");
        assert!(opens.opening(DB, &short, now.saturating_add(MINUTE * 66)).is_some(), "wakes an hour apart are one series");
    }

    #[test]
    fn a_passing_refusal_of_a_roll_is_told_by_the_tries_of_its_due_alone() {
        let (opens, now) = start();
        let silent = refused(rtdb_log::errors::LOG_UNAVAILABLE);
        assert!(opens.rolling(DB, &Err(silent.clone()), false, now).is_none(), "it may pass");
        assert!(opens.opening(DB, &silent, now.saturating_add(MINUTE * 2)).is_none());
        assert!(opens.opening(DB, &silent, now.saturating_add(PASSES_WITHIN)).is_some(), "the time counts from the roll");
    }

    #[test]
    fn tries_that_lie_far_apart_are_no_lasting_refusal() {
        let (opens, now) = start();
        let silent = refused(rtdb_log::errors::LOG_UNAVAILABLE);
        assert!(opens.opening(DB, &silent, now).is_none());
        assert!(opens.opening(DB, &silent, now.saturating_add(ONE_TROUBLE_WITHIN)).is_none());
    }

    #[test]
    fn a_database_that_is_due_no_writer_or_has_a_damaged_root_is_told_elsewhere() {
        let (opens, now) = start();
        for code in [
            rtdb_writer::errors::SUSPENDED, rtdb_writer::errors::WRITER_QUARANTINED, rtdb_writer::errors::ROOT_DAMAGED,
            rtdb_log::errors::DATABASE_ENDED, rtdb_cell_registers::errors::SEAT_REFUSED,
        ] {
            assert!(opens.opening(DB, &refused(code), now).is_none());
        }
    }

    #[test]
    fn a_damaged_head_is_told_at_once_and_is_no_absent_one() {
        let (opens, now) = start();
        let told = opens.opening(DB, &refused(rtdb_log::errors::HEAD_DAMAGED), now).expect("no later try opens it");
        assert_eq!((told.kind, told.code), (OPEN_REFUSED_TOTAL, rtdb_log::errors::HEAD_DAMAGED.name));
        assert!(told.detail.contains("Do not delete or replace the head"));
    }

    #[test]
    fn a_head_of_another_replication_policy_is_told_at_once_and_its_records_are_whole() {
        let (opens, now) = start();
        let other = refused(rtdb_frame_evidence::errors::REPLICATION_DIFFERS);
        let told = opens.opening(DB, &other, now).expect("no later try on this node opens it");
        assert_eq!((told.kind, told.code), (OPEN_REFUSED_TOTAL, rtdb_frame_evidence::errors::REPLICATION_DIFFERS.name));
        assert!(told.detail.contains("Its records are whole"));
        assert!(opens.declaring(DB, &other, now.saturating_add(TOLD_AGAIN_AFTER)).is_some(), "a refused retirement of the id is told too");
    }

    #[test]
    fn a_refused_declaration_tells_a_gap_and_nothing_that_answers_its_caller() {
        let (opens, now) = start();
        assert!(opens.declaring(DB, &refused(rtdb_cell_registers::errors::LOSS_UNCOVERED), now).is_some());
        assert!(opens.declaring(DB, &refused(rtdb_log::errors::NOT_LOST), now).is_none());
    }

    #[test]
    fn a_fork_that_the_root_refuses_is_told_of_the_parent_and_a_wrong_request_is_not() {
        let (opens, now) = start();
        let broken = refused(rtdb_fold_persisted::errors::INSTALL_REFUSED);
        let told = opens.forking(DB, &broken, now).expect("a repeat of the fork is refused as well");
        assert_eq!((told.kind, told.code), (OPEN_REFUSED_TOTAL, rtdb_fold_persisted::errors::INSTALL_REFUSED.name));
        assert_eq!(told.database, Some(DB.0.to_string()));
        assert!(told.detail.contains("A fork of this database was refused"));
        opens.opened(DB);
        assert!(opens.forking(DB, &broken, now).is_none(), "a writer of the parent does not repair its root");
        assert!(opens.opening(DB, &broken, now).is_some(), "a parent that no writer opens is another trouble");
        assert!(opens.forking(DB, &broken, now.saturating_add(TOLD_AGAIN_AFTER)).is_some(), "it still lasts");
        for code in [rtdb_fold_persisted::errors::FORK_POSITION, rtdb_fold_persisted::errors::FORK_PAST_ROOT, rtdb_log::errors::LOG_UNAVAILABLE] {
            assert!(opens.forking(DB, &refused(code), now).is_none());
        }
    }
}

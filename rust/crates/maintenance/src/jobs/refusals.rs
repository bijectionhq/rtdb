//! The files a rewrite could not account for, as the process that plans their database remembers them.
//!
//! A merge of the same file gives the same refusal, at the full cost of the merge, and while it is in the table's
//! roll-up nothing else rolls up. So the planner leaves the file out of every job, and the rest of the table goes on.
//! The file stays live and is read as before. The refusal is reported again after [`REPEAT`] for as long as the catalog
//! holds the file, and no longer.
//!
//! A refusal that gives the rows read of a file is of that file. One that gives none is of a whole rewrite, whose good
//! files it names too. So refused files are tried apart ([`crate::job`] picks the trials of a plan), each alone or with the
//! slot it must be rewritten with. After a refused trial its files wait [`RETRY`], which finds a worker whose code
//! changed. After a refusal of a whole rewrite the trials start at once, and each good file then leaves with its own.
//! Only a refusal spends a trial: one that was planned and not built stays due.
//!
//! Files can each pass alone and be refused together. Their rewrites have new names, so the next merge would take them all
//! again and be refused again. When a second whole rewrite of a table is refused, at a later root than the first, and no
//! refused trial explains the first, the table is apart for [`RETRY`]: no job merges files that can be rewritten alone. Two
//! refusals at one root are of different files of one catalog, and each is tried. A new process has no memory and tries every
//! file at once.
//!
//! A job that is no compaction names no file to leave out. When no worker gives a usable reply to it, the job itself waits
//! [`RETRY`] and is reported as a file is, for as long as a plan still wants it.
//!
//! A job that is refused for memory would take the same memory again at the next pass, from the reads of its node. So the
//! jobs of its kind and table wait [`STARVED`]. A roll-up has another output once a file joined it, so the table is what
//! names it. The wait is short, because the memory can be free again soon and an erasure can wait for the rewrite.
//!
//! A job whose upload claims could not be renewed in time lost its work, and would mostly lose it again. The jobs of its
//! kind and table wait [`LATE`], so that such builds do not fill the node and the store with work that is thrown away.
//!
//! A run that the cold form cannot hold accounts for its rows. Only its graduation waits [`RETRY`], and every other job
//! takes it. It is reported as a refused file is.

#[path = "refusals_step.rs"]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod refusals_step;

use std::{collections::{BTreeMap, BTreeSet}, sync::{Arc, Mutex, MutexGuard}, time::Duration};

use bijection_effects::Tick;
use {rtdb_storage_encoding::object::ObjectName, rtdb_storage_encoding::id::TableRef, rtdb_reclaim::unit_evidence::holds_writes};
use uuid::Uuid;

use super::refusal_step::{Blame, Wait, blame};
use crate::{failure::{Refused, RefusedFile, RefusedGraduation, RefusedJob, RefusedTable, JobRefusal, UnbuiltSection}, job::HeldFiles, jobs::JobKind};

/// How long a file refused on trial is left out before it is tried again, how long a table stays apart, and how long a
/// refused whole rewrite is remembered.
pub(super) const RETRY: Duration = Duration::from_secs(3600);
/// How long the jobs of a kind and table wait after one of them was refused for memory.
pub(super) const STARVED: Duration = Duration::from_secs(60);
/// How long the jobs of a kind and table wait after one of them ended too late to be published.
pub(super) const LATE: Duration = Duration::from_secs(15 * 60);
/// How long the index sections of a table go without a build before that is reported, counted from the first failure.
pub(super) const UNBUILT: Duration = Duration::from_secs(15 * 60);
/// The least time between two reports of one refused file or table.
pub(super) const REPEAT: Duration = Duration::from_secs(60);

struct Standing {
    refused: RefusedFile,
    wait: Wait,
}

/// A table whose files are refused together.
struct Apart {
    wait: Wait,
    refused: RefusedTable,
}

/// A refused whole rewrite that no refused trial explains yet.
struct Unexplained {
    /// The log position of the latest root that such a rewrite was planned at.
    root: u64,
    /// When it is forgotten.
    until: Tick,
}

/// The jobs of a kind and table that wait, because one of them had no memory or ended late.
struct Paused {
    kind: std::mem::Discriminant<JobKind>,
    retry_at: Tick,
}

impl Paused {
    fn holds(&self, owner: Uuid, table: &TableRef, database: Uuid, job: &JobKind) -> bool {
        refusals_step::same_kind(owner == database, table == job.table(), self.kind == std::mem::discriminant(job))
    }
}

/// A table whose index sections are not built.
struct Unbuilt {
    /// The first failure since the table last had all its sections.
    since: Tick,
    /// First told [`UNBUILT`] after `since`, however far apart the passes are.
    wait: Wait,
}

/// A run that the cold form cannot hold.
struct Warm {
    refused: RefusedGraduation,
    wait: Wait,
}

struct Standings {
    owner: Uuid,
    files: BTreeMap<ObjectName, Standing>,
    unexplained: BTreeMap<TableRef, Unexplained>,
    apart: BTreeMap<TableRef, Apart>,
    warm: BTreeMap<ObjectName, Warm>,
    unbuilt: BTreeMap<TableRef, Unbuilt>,
    /// The files that owe a removal and were read since this process began, and hold no row that keeps a merge from them.
    sound: BTreeSet<ObjectName>,
}

/// One deadline per identity, shared by the lookup and expiry orders.
/// Replacing a deadline removes its old position immediately, even for an earlier retry.
struct RetryIndex<K, V> {
    held: BTreeMap<Uuid, BTreeMap<Arc<K>, (Tick, V)>>,
    order: BTreeSet<(Tick, Uuid, Arc<K>)>,
}

impl<K, V> Default for RetryIndex<K, V> {
    fn default() -> Self { Self { held: BTreeMap::new(), order: BTreeSet::new() } }
}

impl<K: Ord + Clone, V> RetryIndex<K, V> {
    fn replace(&mut self, database: Uuid, key: &K, change: impl FnOnce(Option<V>) -> (Tick, V)) {
        let held = self.held.entry(database).or_default();
        let (key, previous) = match held.remove_entry(key) {
            Some((name, (before, value))) => {
                self.order.remove(&(before, database, Arc::clone(&name)));
                (name, Some(value))
            }
            None => (Arc::new(key.clone()), None),
        };
        let (until, value) = change(previous);
        held.insert(Arc::clone(&key), (until, value));
        self.order.insert((until, database, key));
    }

    fn expire(&mut self, keep: impl Fn(Tick) -> bool, later: impl Fn(&mut V) -> Option<Tick>) {
        while let Some((at, _, _)) = self.order.first() {
            if keep(*at) { break; }
            let Some((_, database, key)) = self.order.pop_first() else { break };
            self.reschedule(database, key, &later);
        }
    }

    fn reschedule(&mut self, database: Uuid, key: Arc<K>, later: impl FnOnce(&mut V) -> Option<Tick>) {
        let Some(held) = self.held.get_mut(&database) else { return };
        let Some((until, value)) = held.get_mut(&key) else { return };
        if let Some(next) = later(value) {
            *until = next;
            self.order.insert((next, database, key));
        } else {
            held.remove(&key);
            if held.is_empty() { self.held.remove(&database); }
        }
    }
}

/// A pass can expire jobs and pauses of any database.
/// An unanswered job waits under its entire identity.
/// A table shares at most one pause per job kind and wakes at their earliest deadline.
#[derive(Default)]
struct Delays {
    jobs: RetryIndex<JobKind, Wait>,
    paused: RetryIndex<TableRef, Vec<Paused>>,
}

type Directory = BTreeMap<Uuid, Arc<Mutex<Standings>>>;

/// Passive register.
/// Only lookups and empty entry removal share the directory lock between databases.
/// Never wait for a database under that lock or acquire either lock while holding the job delays.
#[derive(Default)]
pub(super) struct Refusals {
    directory: Mutex<Directory>,
    delays: Mutex<Delays>,
}

/// What one planning pass takes from the refusals of its database.
#[derive(Debug, Default, PartialEq, Eq)]
pub(super) struct Review {
    pub held: HeldFiles,
    /// The refusals to report again.
    pub reports: Vec<Refused>,
}

impl Refusals {
    fn directory(&self) -> MutexGuard<'_, Directory> {
        self.directory.lock().unwrap_or_else(std::sync::PoisonError::into_inner)
    }

    fn delays(&self) -> MutexGuard<'_, Delays> {
        self.delays.lock().unwrap_or_else(std::sync::PoisonError::into_inner)
    }

    fn record<R>(&self, database: Uuid, write: impl FnOnce(&mut Standings) -> R) -> R {
        let entry = self.directory().entry(database).or_insert_with(|| Arc::new(Mutex::new(Standings::new(database)))).clone();
        self.visit(database, entry, write)
    }

    /// With no entry, observe any job delays under the directory guard so no file can appear between the two observations.
    fn inspect<R>(&self, database: Uuid, read: impl FnOnce(Option<&mut Standings>) -> R) -> R {
        let directory = self.directory();
        let Some(entry) = directory.get(&database).cloned() else { return read(None) };
        drop(directory);
        self.visit(database, entry, |standings| read(Some(standings)))
    }

    fn visit<R>(&self, database: Uuid, entry: Arc<Mutex<Standings>>, apply: impl FnOnce(&mut Standings) -> R) -> R {
        let answer = apply(&mut entry.lock().unwrap_or_else(std::sync::PoisonError::into_inner));
        drop(entry);
        // Check the current entry only when the directory is its sole owner.
        // Even a planner still waiting for the database keeps its entry installed.
        let mut directory = self.directory();
        if let Some(only) = directory.get_mut(&database).and_then(Arc::get_mut)
            && only.get_mut().unwrap_or_else(std::sync::PoisonError::into_inner).is_empty()
        {
            directory.remove(&database);
        }
        answer
    }

    /// Remembers the files that one job of one table of `database`, planned at the root of log position `root`, was
    /// refused for, and gives what to report. A whole rewrite
    /// that took a file already refused is that file's trial: its other inputs are not held for it.
    pub(super) fn note(&self, database: Uuid, root: u64, files: Vec<(ObjectName, RefusedFile)>, now: Tick) -> Vec<Refused> {
        let Some((_, first)) = files.first() else { return Vec::new() };
        let table = first.table.clone();
        let later = now.saturating_add(RETRY);
        let report_at = now.saturating_add(REPEAT);
        self.record(database, |standings| {
            let Standings { files: held, unexplained, apart, .. } = standings;
            let (blame, trial) = Self::trial(&files, held, unexplained.remove(&table), root, now);
            let retry_at = match blame {
                Blame::Table => return Self::separate(apart, database, table, files, later, report_at),
                Blame::Rewrite { root } => {
                    unexplained.insert(table, Unexplained { root, until: later });
                    now
                }
                Blame::Files => later,
            };
            Self::hold(held, files, trial, (retry_at, report_at))
        })
    }

    /// Remembers `files`, or after a trial those of them that were refused before.
    fn hold(
        held: &mut BTreeMap<ObjectName, Standing>, mut files: Vec<(ObjectName, RefusedFile)>, trial: bool,
        (retry_at, report_at): (Tick, Tick),
    ) -> Vec<Refused> {
        if trial { files.retain(|(name, _)| held.contains_key(name)); }
        files.into_iter().map(|(name, refused)| {
            held.insert(name, Standing { refused: refused.clone(), wait: Wait::new(retry_at, report_at) });
            Refused::File(refused)
        }).collect()
    }

    fn trial(
        files: &[(ObjectName, RefusedFile)], held: &BTreeMap<ObjectName, Standing>,
        before: Option<Unexplained>, root: u64, now: Tick,
    ) -> (Blame, bool) {
        let before = before.filter(|before| now < before.until);
        let all_judged = files.iter().all(|(_, refused)| refused.file.read.is_some());
        let one_known = files.iter().any(|(name, _)| held.contains_key(name));
        let blame = blame(files.len(), all_judged, one_known, before.map(|before| before.root), root);
        (blame, refusals_step::trial_only(blame == Blame::Files, all_judged, one_known))
    }

    fn separate(
        apart: &mut BTreeMap<TableRef, Apart>, database: Uuid, table: TableRef,
        files: Vec<(ObjectName, RefusedFile)>, later: Tick, report_at: Tick,
    ) -> Vec<Refused> {
        let files = files.into_iter().map(|(_, refused)| refused.file).collect();
        let refused = RefusedTable { database, table: table.clone(), files };
        apart.insert(table, Apart { wait: Wait::new(later, report_at), refused: refused.clone() });
        vec![Refused::Table(refused)]
    }

    /// Remembers that `job` of `database` got no usable reply, and gives what to report.
    pub(super) fn note_job(&self, database: Uuid, job: &JobKind, now: Tick) -> Refused {
        self.delays().note_job(database, job, now);
        Refused::Job(RefusedJob { database, job: job.clone(), why: JobRefusal::Unusable })
    }

    /// Remembers that `job` of `database` was refused for memory, and gives what to report.
    pub(super) fn note_starved(&self, database: Uuid, job: &JobKind, now: Tick) -> Refused {
        self.pause(database, job, now, STARVED);
        Refused::Job(RefusedJob { database, job: job.clone(), why: JobRefusal::Memory })
    }

    /// Remembers that `job` of `database` ended too late to be published, and gives what to report.
    pub(super) fn note_late(&self, database: Uuid, job: &JobKind, now: Tick) -> Refused {
        self.pause(database, job, now, LATE);
        Refused::Job(RefusedJob { database, job: job.clone(), why: JobRefusal::Late })
    }

    /// Remembers that index sections of `table` could not be built, of `file` where one is known, and gives what to report once
    /// that has lasted since the first failure. [`Self::owing_sections`] ends it.
    pub(super) fn note_unbuilt(&self, database: Uuid, table: &TableRef, file: Option<&str>, code: &str, now: Tick) -> Option<Refused> {
        let since = self.record(database, |standings| {
            let unbuilt = standings.unbuilt.entry(table.clone()).or_insert_with(|| {
                let lasts = now.saturating_add(UNBUILT);
                Unbuilt { since: now, wait: Wait::new(lasts, lasts) }
            });
            unbuilt.wait.asked(now, now.saturating_add(REPEAT)).report.then_some(unbuilt.since)
        });
        since.map(|since| Refused::Section(UnbuiltSection {
            database, table: table.clone(), file: file.map(str::to_owned), code: code.to_owned(),
            minutes: refusals_step::minutes(now.saturating_duration_since(since).as_secs()),
        }))
    }

    /// Forgets the unbuilt sections of each table of `database` that is not in `owing`: the tables that a plan found without a
    /// section, or could not plan.
    pub(super) fn owing_sections(&self, database: Uuid, owing: &BTreeSet<TableRef>) {
        self.inspect(database, |entry| {
            let Some(standings) = entry else { return };
            standings.unbuilt.retain(|table, _| refusals_step::keep_entry(standings.owner == database, owing.contains(table)));
        });
    }

    /// Holds back the jobs of the kind and table of `job` for `wait`.
    fn pause(&self, database: Uuid, job: &JobKind, now: Tick, wait: Duration) {
        let mut delays = self.delays();
        delays.expire_pauses(now);
        delays.paused.replace(database, job.table(), |previous| {
            let mut group = previous.unwrap_or_default();
            let kind = std::mem::discriminant(job);
            group.retain(|standing| refusals_step::keep_pause(now < standing.retry_at, standing.kind == kind));
            let retry_at = now.saturating_add(wait);
            let next = group.iter().fold(retry_at, |earliest, standing| earliest.min(standing.retry_at));
            group.push(Paused { kind, retry_at });
            (next, group)
        });
    }

    /// Remembers that the run `name` stays warm, and gives what to report. The rewrite read all its rows, so a trial of the
    /// file ends here.
    pub(super) fn note_warm(&self, name: ObjectName, refused: RefusedGraduation, now: Tick) -> Refused {
        let warm = Warm { refused: refused.clone(), wait: Wait::new(now.saturating_add(RETRY), now.saturating_add(REPEAT)) };
        self.record(refused.database, |standings| {
            standings.files.remove(&name);
            standings.warm.insert(name, warm);
        });
        Refused::Graduation(refused)
    }

    /// Whether `job` of `database`, which a plan wants at `now`, still waits, with its report when one is due.
    pub(super) fn waits(&self, database: Uuid, job: &JobKind, now: Tick) -> (bool, Option<Refused>) {
        let mut delays = self.delays();
        if delays.is_paused(database, job, now) { return (true, None); }
        let Some(wait) = delays.unanswered(database, job, now) else { return (false, None) };
        let asked = wait.asked(now, now.saturating_add(REPEAT));
        drop(delays);
        (asked.waits, asked.report.then(|| Refused::Job(RefusedJob { database, job: job.clone(), why: JobRefusal::Unusable })))
    }

    /// The store keys of the refused files of `database` that `owes` selects.
    pub(super) fn owing(&self, database: Uuid, owes: impl Fn(&ObjectName) -> bool) -> Vec<String> {
        self.inspect(database, |entry| {
            let Some(standings) = entry else { return Vec::new() };
            standings.files.iter().filter(|(name, _)| owes(name))
                .map(|(_, standing)| standing.refused.file.file.clone()).collect()
        })
    }

    /// The files of `database` that owe their removals without the database refusing writes for them
    /// ([`rtdb_reclaim::unit_evidence::holds_writes`]).
    pub(super) fn aside(&self, database: Uuid) -> BTreeSet<ObjectName> {
        self.inspect(database, |entry| {
            let Some(standings) = entry else { return BTreeSet::new() };
            standings.files.iter()
                .filter(|(_, standing)| refusals_step::aside(standings.owner == database, holds_writes(standing.refused.file.evidence())))
                .map(|(name, _)| *name).collect()
        })
    }

    /// The files of `owed`, which `database` owes its removals in, that nothing is known of yet: neither refused nor read. A new
    /// process knows of none, and it would refuse writes for a file that no rewrite takes.
    pub(super) fn unread(&self, database: Uuid, owed: &BTreeSet<ObjectName>) -> BTreeSet<ObjectName> {
        self.inspect(database, |entry| {
            let standings = entry?;
            standings.sound.retain(|name| refusals_step::keep_entry(standings.owner == database, owed.contains(name)));
            Some(owed.iter().filter(|name| refusals_step::unread(standings.sound.contains(*name), standings.files.contains_key(*name)))
                .copied().collect())
        }).unwrap_or_else(|| owed.clone())
    }

    /// Remembers that `file` of `database` was read, and no row of it keeps a merge from it.
    pub(super) fn note_sound(&self, database: Uuid, file: ObjectName) {
        self.record(database, |standings| { standings.sound.insert(file); });
    }

    /// The tables of `database` with a refused file, a run that stays warm or a job that had no memory or ended late, and those apart.
    pub(super) fn tables(&self, database: Uuid) -> BTreeSet<TableRef> {
        self.inspect(database, |entry| {
            let mut tables = BTreeSet::new();
            if let Some(standings) = entry {
                let names = standings.files.values().map(|standing| &standing.refused.table)
                    .chain(standings.apart.keys()).chain(standings.warm.values().map(|warm| &warm.refused.table));
                for table in names {
                    if !tables.contains(table) { tables.insert(table.clone()); }
                }
            }
            if let Some(paused) = self.delays().paused.held.get(&database) {
                tables.extend(paused.keys().map(|table| table.as_ref().clone()));
            }
            tables
        })
    }

    /// Forgets each refused file of `database` that is not in `live`, the files its catalog holds of each of
    /// [`Refusals::tables`], and each table or warm run that is gone or whose time is over, and gives what a plan at `now` does with the others.
    /// A table with `None` could not be read. Nothing of it is known to be gone.
    pub(super) fn review(&self, database: Uuid, live: &LiveFiles, now: Tick) -> Review {
        let again = now.saturating_add(REPEAT);
        let mut review = Review::default();
        let mut gone = Vec::new();
        self.inspect(database, |entry| {
            self.delays().expire_pauses(now);
            let Some(standings) = entry else { return };
            standings.retain_live(database, live, now, &mut gone);
            standings.review_warm(now, again, &mut review);
            standings.review_files(now, again, &mut review);
            standings.review_apart(now, again, &mut review);
        });
        for (table, file) in gone {
            tracing::info!(%database, %table, %file, "A file a rewrite could not account for was merged or is gone");
        }
        review
    }
}

/// The files that the catalog of a database holds of each table with a refusal, `None` where a table could not be read.
type LiveFiles = BTreeMap<TableRef, Option<BTreeSet<ObjectName>>>;

fn catalog_holds(live: &LiveFiles, table: &TableRef, name: &ObjectName) -> bool {
    refusals_step::catalog_holds(live.get(table).map(|files| files.as_ref().map(|files| files.contains(name))))
}

impl Delays {
    fn expire_pauses(&mut self, now: Tick) {
        self.paused.expire(|at| now < at, |group| {
            group.retain(|standing| now < standing.retry_at);
            group.iter().map(|standing| standing.retry_at).min()
        });
    }

    /// Whether the jobs of the kind and table of `job` still wait at `now`.
    fn is_paused(&mut self, database: Uuid, job: &JobKind, now: Tick) -> bool {
        self.expire_pauses(now);
        let Some((owner, held)) = self.paused.held.get_key_value(&database) else { return false };
        let Some((table, (_, group))) = held.get_key_value(job.table()) else { return false };
        group.iter().any(|standing| standing.holds(*owner, table, database, job))
    }

    fn expire_jobs(&mut self, now: Tick) {
        // Replacements are removed by exact name in RetryIndex::replace.
        self.jobs.expire(|at| refusals_step::keep_job(now < at, false), |_| None);
    }

    fn note_job(&mut self, database: Uuid, job: &JobKind, now: Tick) {
        self.expire_jobs(now);
        let at = now.saturating_add(RETRY);
        self.jobs.replace(database, job, |_| (at, Wait::new(at, now.saturating_add(REPEAT))));
    }

    /// The refusal of `job` that stands at `now`, where no worker answered it.
    fn unanswered(&mut self, database: Uuid, job: &JobKind, now: Tick) -> Option<&mut Wait> {
        use std::ops::Bound::{Included, Unbounded};

        self.expire_jobs(now);
        let (owner, held) = self.jobs.held.range_mut(database..=database).next()?;
        let (name, (_, wait)) = held.range_mut::<JobKind, _>((Included(job), Unbounded)).next()?;
        refusals_step::same_job(*owner == database, name.as_ref() == job).then_some(wait)
    }
}

impl Standings {
    fn new(owner: Uuid) -> Self {
        Self {
            owner, files: BTreeMap::new(), unexplained: BTreeMap::new(), apart: BTreeMap::new(),
            warm: BTreeMap::new(), unbuilt: BTreeMap::new(), sound: BTreeSet::new(),
        }
    }

    fn is_empty(&self) -> bool {
        let Self { owner: _, files, unexplained, apart, warm, unbuilt, sound } = self;
        files.is_empty() && unexplained.is_empty() && apart.is_empty() && warm.is_empty() && unbuilt.is_empty() && sound.is_empty()
    }

    fn retain_files(&mut self, database: Uuid, live: &LiveFiles, gone: &mut Vec<(TableRef, String)>) {
        let removed = self.files.extract_if(.., |name, standing| {
            !refusals_step::keep_entry(self.owner == database, catalog_holds(live, &standing.refused.table, name))
        });
        gone.extend(removed.map(|(_, standing)| (standing.refused.table, standing.refused.file.file)));
    }

    fn retain_live(&mut self, database: Uuid, live: &LiveFiles, now: Tick, gone: &mut Vec<(TableRef, String)>) {
        self.retain_files(database, live, gone);
        self.apart.retain(|table, apart| refusals_step::keep_wait(self.owner == database, apart.wait.holds(now), live.contains_key(table)));
        self.warm.retain(|name, warm| {
            refusals_step::keep_wait(self.owner == database, warm.wait.holds(now), catalog_holds(live, &warm.refused.table, name))
        });
    }

    fn review_warm(&mut self, now: Tick, again: Tick, review: &mut Review) {
        for (name, warm) in &mut self.warm {
            review.held.warm.insert(*name);
            if warm.wait.asked(now, again).report { review.reports.push(Refused::Graduation(warm.refused.clone())); }
        }
    }

    fn review_files(&mut self, now: Tick, again: Tick, review: &mut Review) {
        for (name, standing) in &mut self.files {
            let asked = standing.wait.asked(now, again);
            if asked.report { review.reports.push(Refused::File(standing.refused.clone())); }
            if asked.waits { review.held.withheld.insert(*name); } else { review.held.due.insert(*name); }
        }
    }

    fn review_apart(&mut self, now: Tick, again: Tick, review: &mut Review) {
        for (table, apart) in &mut self.apart {
            review.held.apart.insert(table.clone());
            if apart.wait.asked(now, again).report { review.reports.push(Refused::Table(apart.refused.clone())); }
        }
    }
}

#[cfg(test)]
mod tests {
    use bijection_effects::Monotonic as _;

    use super::*;
    use crate::failure::UnaccountedFile;

    const DATABASE: Uuid = Uuid::from_u128(1);

    fn name(sequence: u64) -> ObjectName {
        rtdb_storage_encoding::object::PhysicalObjectName { database_id: Uuid::from_u128(0x4000_8000_0000_0000_0001), sequence }.history_name()
    }

    fn names(sequences: impl IntoIterator<Item = u64>) -> BTreeSet<ObjectName> { sequences.into_iter().map(name).collect() }

    fn refused(sequence: u64, level: u8, read: Option<u64>) -> (ObjectName, RefusedFile) {
        (name(sequence), RefusedFile {
            database: DATABASE, table: TableRef::new("public", "docs"),
            file: UnaccountedFile { file: sequence.to_string(), trie: format!("l{level:02}-rc-b07"), recorded: Some(5), read, unjudged: None },
        })
    }

    fn table() -> TableRef { TableRef::new("public", "docs") }

    /// The catalog's files of the one table.
    fn live(sequences: impl IntoIterator<Item = u64>) -> BTreeMap<TableRef, Option<BTreeSet<ObjectName>>> {
        BTreeMap::from([(table(), Some(names(sequences)))])
    }

    fn held(withheld: impl IntoIterator<Item = u64>, due: impl IntoIterator<Item = u64>) -> HeldFiles {
        HeldFiles { withheld: names(withheld), due: names(due), ..HeldFiles::default() }
    }

    fn whole(files: impl IntoIterator<Item = u64>) -> Vec<(ObjectName, RefusedFile)> {
        files.into_iter().map(|file| refused(file, 0, None)).collect()
    }

    #[test]
    fn a_review_holds_only_its_database_and_keeps_a_waiting_planners_entry() {
        let refusals = Refusals::default();
        let other = Uuid::from_u128(2);
        let now = rtdb_effects::system::monotonic().now();
        assert!(refusals.tables(DATABASE).is_empty());
        assert_eq!(refusals.unread(DATABASE, &names([1])), names([1]));
        assert!(refusals.directory().is_empty());
        refusals.note_sound(other, name(1));
        refusals.note(DATABASE, 1, vec![refused(1, 0, Some(4))], now);
        let waiting = refusals.inspect(DATABASE, |entry| {
            assert!(entry.unwrap().files.contains_key(&name(1)));
            let directory = refusals.directory.try_lock().unwrap();
            assert!(directory.get(&other).unwrap().try_lock().is_ok());
            assert!(refusals.delays.try_lock().is_ok());
            let current = directory.get(&DATABASE).unwrap();
            assert!(current.try_lock().is_err());
            Arc::clone(current)
        });
        assert_eq!(refusals.review(DATABASE, &LiveFiles::new(), now), Review::default());
        assert!(Arc::ptr_eq(refusals.directory().get(&DATABASE).unwrap(), &waiting));
        refusals.visit(DATABASE, waiting, |entry| { entry.sound.insert(name(2)); });
        assert_eq!(refusals.unread(DATABASE, &names([1, 2])), names([1]));
        assert_eq!(refusals.unread(other, &names([1, 2])), names([2]));
        assert!(refusals.unread(DATABASE, &BTreeSet::new()).is_empty());
        assert!(!refusals.directory().contains_key(&DATABASE));
        assert!(refusals.directory().contains_key(&other));
    }

    #[test]
    fn reviewing_an_idle_database_expires_pauses_but_preserves_the_other_databases_files_and_reports() {
        let refusals = Refusals::default();
        let now = rtdb_effects::system::monotonic().now();
        let job = JobKind::ColdOffload { table: TableRef::new("other", "table") };
        refusals.note_starved(DATABASE, &job, now);
        let refused = [3, 1, 2].into_iter().map(|i| refused(i, 1, Some(0))).collect();
        let reports = refusals.note(DATABASE, 1, refused, now);
        assert_eq!(refusals.tables(DATABASE), BTreeSet::from([table(), job.table().clone()]));
        let later = now.saturating_add(STARVED);
        assert_eq!(refusals.review(Uuid::from_u128(2), &LiveFiles::new(), later), Review::default());
        assert_eq!(refusals.directory().len(), 1);
        assert_eq!(refusals.tables(DATABASE), BTreeSet::from([table()]));
        let review = refusals.review(DATABASE, &live(1..=3), later);
        assert_eq!(review.held, held(1..=3, []));
        assert_eq!(review.reports, [reports[1].clone(), reports[2].clone(), reports[0].clone()]);
        assert_eq!(refusals.review(DATABASE, &LiveFiles::new(), later), Review::default());
        assert!(refusals.directory().is_empty());
    }

    #[test]
    fn a_table_that_could_not_be_read_keeps_its_refusals() {
        let refusals = Refusals::default();
        let now = rtdb_effects::system::monotonic().now();
        refusals.note(DATABASE, 1, vec![refused(1, 0, Some(4))], now);
        assert_eq!(refusals.review(DATABASE, &BTreeMap::from([(table(), None)]), now).held, held([1], []));
        assert_eq!(refusals.review(DATABASE, &BTreeMap::new(), now), Review::default());
    }

    #[test]
    fn a_file_that_owes_a_removal_is_read_once_unless_it_was_refused() {
        let refusals = Refusals::default();
        let now = rtdb_effects::system::monotonic().now();
        assert_eq!(refusals.unread(DATABASE, &names([1, 2, 3])), names([1, 2, 3]), "a new process knows of no file");
        refusals.note_sound(DATABASE, name(1));
        refusals.note(DATABASE, 1, vec![refused(2, 0, None)], now);
        assert_eq!(refusals.unread(DATABASE, &names([1, 2, 3])), names([3]));
        assert_eq!(refusals.unread(Uuid::from_u128(2), &names([1])), names([1]));
        assert!(refusals.unread(DATABASE, &names([2])).is_empty());
        assert_eq!(refusals.unread(DATABASE, &names([1])), names([1]), "a file that owed nothing for a time is read again");
    }

    #[test]
    fn only_a_file_with_a_damaged_row_owes_its_removal_without_holding_up_the_writes() {
        let refusals = Refusals::default();
        let now = rtdb_effects::system::monotonic().now();
        let mut damaged = refused(1, 0, None);
        damaged.1.file.unjudged = Some(crate::failure::UnjudgedRow { page: 0, iid: "01".into(), column: None, elsewhere: None });
        refusals.note(DATABASE, 1, vec![damaged], now);
        refusals.note(DATABASE, 1, vec![refused(2, 0, Some(4))], now);
        assert_eq!(refusals.aside(DATABASE), names([1]));
        assert!(refusals.aside(Uuid::from_u128(2)).is_empty());
        let retry = now.saturating_add(RETRY);
        assert_eq!(refusals.review(DATABASE, &live([1, 2]), retry).held, held([], [1, 2]));
        assert_eq!(refusals.aside(DATABASE), names([1]), "a trial that is due changes nothing before it ends");
        refusals.review(DATABASE, &live([2]), retry);
        assert!(refusals.aside(DATABASE).is_empty(), "the file was rewritten");
    }

    #[test]
    fn a_refused_file_is_withheld_reported_again_and_tried_again_until_the_catalog_no_longer_holds_it() {
        let refusals = Refusals::default();
        let start = rtdb_effects::system::monotonic().now();
        let files = live([1, 2]);
        let file = refused(1, 0, Some(4));
        assert_eq!(refusals.note(DATABASE, 1, vec![file.clone()], start), [Refused::File(file.1.clone())]);
        assert_eq!(refusals.tables(DATABASE), BTreeSet::from([table()]));

        assert_eq!(refusals.review(DATABASE, &files, start), Review { held: held([1], []), reports: Vec::new() });
        let later = start.saturating_add(REPEAT);
        assert_eq!(refusals.review(DATABASE, &files, later), Review { held: held([1], []), reports: vec![Refused::File(file.1.clone())] });
        assert!(refusals.review(DATABASE, &files, later).reports.is_empty(), "one report in each interval");

        let retry = start.saturating_add(RETRY);
        assert_eq!(refusals.review(DATABASE, &files, retry).held, held([], [1]));
        assert_eq!(refusals.review(DATABASE, &files, retry).held, held([], [1]), "a plan alone does not spend the trial");
        refusals.note(DATABASE, 1, vec![file], retry);
        assert_eq!(refusals.review(DATABASE, &files, retry).held, held([1], []), "a refusal does");

        assert_eq!(refusals.review(Uuid::from_u128(2), &BTreeMap::new(), retry), Review::default());
        assert!(!refusals.tables(DATABASE).is_empty(), "another database's plan forgets nothing");
        assert_eq!(refusals.review(DATABASE, &live([2]), retry), Review::default());
        assert!(refusals.tables(DATABASE).is_empty());
    }

    #[test]
    fn a_run_that_the_cold_form_cannot_hold_does_not_graduate_for_an_hour_and_every_other_job_takes_it() {
        let refusals = Refusals::default();
        let start = rtdb_effects::system::monotonic().now();
        let files = live([1, 2]);
        let refused = RefusedGraduation {
            database: DATABASE, table: table(), file: "1".into(), trie: "l01-r20260501-b07".into(),
        };
        refusals.note(DATABASE, 1, vec![self::refused(1, 1, Some(4))], start);
        assert_eq!(refusals.note_warm(name(1), refused.clone(), start), Refused::Graduation(refused.clone()));
        let warm = HeldFiles { warm: names([1]), ..HeldFiles::default() };
        assert_eq!(refusals.review(DATABASE, &files, start), Review { held: warm.clone(), reports: Vec::new() }, "its trial is over");
        assert_eq!(refusals.tables(DATABASE), BTreeSet::from([table()]));
        let later = start.saturating_add(REPEAT);
        assert_eq!(refusals.review(DATABASE, &files, later), Review { held: warm, reports: vec![Refused::Graduation(refused.clone())] });

        assert_eq!(refusals.review(DATABASE, &files, start.saturating_add(RETRY)), Review::default(), "a new build can hold it");
        refusals.note_warm(name(1), refused, start);
        assert_eq!(refusals.review(DATABASE, &live([2]), start), Review::default());
        assert!(refusals.tables(DATABASE).is_empty());
    }

    #[test]
    fn the_files_of_a_refused_whole_rewrite_are_tried_apart_and_only_the_bad_one_stays() {
        let refusals = Refusals::default();
        let mut now = rtdb_effects::system::monotonic().now();
        let mut next = || { now = now.saturating_add(Duration::from_secs(1)); now };
        // File 2 is bad. The rewrite of the first three names them all.
        refusals.note(DATABASE, 1, whole(1..=3), next());
        assert_eq!(refusals.review(DATABASE, &live(1..=3), next()).held, held([], 1..=3));
        // Files 1 and 3 passed. The trial of file 2 is refused.
        refusals.note(DATABASE, 1, whole([2]), next());
        assert_eq!(refusals.review(DATABASE, &live([2, 4]), next()).held, held([2], []));
        // That explains the first refusal, so one of other files starts over.
        refusals.note(DATABASE, 1, whole([4, 5]), next());
        assert_eq!(refusals.review(DATABASE, &live([2, 4, 5]), next()).held, held([2], [4, 5]));
    }

    #[test]
    fn files_that_pass_alone_and_are_refused_together_leave_their_table_apart_for_an_hour() {
        let refusals = Refusals::default();
        let mut now = rtdb_effects::system::monotonic().now();
        refusals.note(DATABASE, 1, whole([1, 2]), now);
        // Each was rewritten alone, as files 3 and 4, and those are refused together again.
        assert_eq!(refusals.review(DATABASE, &live([3, 4]), now), Review::default());
        let together = vec![Refused::Table(RefusedTable {
            database: DATABASE, table: table(), files: whole([3, 4]).into_iter().map(|(_, refused)| refused.file).collect(),
        })];
        assert_eq!(refusals.note(DATABASE, 2, whole([3, 4]), now), together);
        let apart = HeldFiles { apart: BTreeSet::from([table()]), ..HeldFiles::default() };
        assert_eq!(refusals.review(DATABASE, &live([3, 4]), now), Review { held: apart.clone(), reports: Vec::new() });
        assert_eq!(refusals.tables(DATABASE), BTreeSet::from([table()]), "an idle database is planned again when the hour ends");
        // An erasure rewrote both files since.
        assert_eq!(refusals.review(DATABASE, &live([5, 6]), now.saturating_add(REPEAT)), Review { held: apart, reports: together },
            "the table is reported whatever its files are named");

        now = now.saturating_add(RETRY);
        assert_eq!(refusals.review(DATABASE, &live([5, 6]), now), Review::default());
        assert!(refusals.tables(DATABASE).is_empty());
        refusals.note(DATABASE, 3, whole([5, 6]), now);
        assert_eq!(refusals.review(DATABASE, &live([5, 6]), now).held, held([], [5, 6]), "one of them can be bad by now");
    }

    #[test]
    fn two_whole_rewrites_of_one_plan_are_each_tried() {
        let refusals = Refusals::default();
        let now = rtdb_effects::system::monotonic().now();
        // Files 1 and 5 are bad, in two merges planned at one root.
        refusals.note(DATABASE, 1, whole(1..=4), now);
        refusals.note(DATABASE, 1, whole(5..=8), now);
        assert_eq!(refusals.review(DATABASE, &live(1..=8), now).held, held([], 1..=8));
        refusals.note(DATABASE, 2, whole([1]), now);
        refusals.note(DATABASE, 2, whole([5]), now);
        assert_eq!(refusals.review(DATABASE, &live([1, 5]), now).held, held([1, 5], []));
    }

    #[test]
    fn a_repeated_job_reuses_its_name_and_only_its_last_deadline_survives() {
        let refusals = Refusals::default();
        let start = rtdb_effects::system::monotonic().now();
        let other = Uuid::from_u128(2);
        let job = |i| JobKind::ColdErasure { table: table(), manifest: format!("manifest-{i:04}") };
        for i in 1..=256 { refusals.note_job(DATABASE, &job(i), start); }
        refusals.note_job(other, &job(19), start);
        assert_eq!(refusals.waits(DATABASE, &job(0), start), (false, None));
        let name = {
            let delays = refusals.delays();
            Arc::clone(delays.jobs.held[&DATABASE].get_key_value(&job(19)).unwrap().0)
        };
        let again = start.saturating_add(REPEAT);
        let expected = refusals.note_job(DATABASE, &job(19), again);
        {
            let delays = refusals.delays();
            assert_eq!(delays.jobs.order.len(), 257);
            assert!(Arc::ptr_eq(&name, &delays.jobs.order.last().unwrap().2));
            assert!(Arc::ptr_eq(&name, delays.jobs.held[&DATABASE].get_key_value(&job(19)).unwrap().0));
        }
        assert_eq!(refusals.waits(DATABASE, &job(19), again), (true, None));
        let earlier = start.saturating_add(RETRY);
        assert_eq!(refusals.waits(other, &job(19), earlier), (false, None));
        assert_eq!(refusals.delays().jobs.order.len(), 1);
        assert_eq!(refusals.waits(DATABASE, &job(19), earlier), (true, Some(expected)));
        assert_eq!(refusals.waits(DATABASE, &job(19), again.saturating_add(RETRY)), (false, None));
        assert!(refusals.delays().jobs.held.is_empty());
        assert!(refusals.delays().jobs.order.is_empty());
    }

    #[test]
    fn pauses_expire_by_table_reschedule_remaining_kinds_and_leave_job_reports_due() {
        let refusals = Refusals::default();
        let now = rtdb_effects::system::monotonic().now();
        let offload = JobKind::ColdOffload { table: table() };
        let erase = |manifest: &str| JobKind::ColdErasure { table: table(), manifest: manifest.to_owned() };
        let report = refusals.note_job(DATABASE, &erase("a"), now);
        refusals.note_late(DATABASE, &erase("a"), now);
        refusals.note_late(DATABASE, &offload, now);
        let after = now.saturating_add(REPEAT);
        assert_eq!(refusals.waits(DATABASE, &erase("a"), after), (true, None));
        refusals.note_starved(DATABASE, &erase("b"), after);
        {
            let delays = refusals.delays();
            assert_eq!(delays.paused.order.len(), 1);
            assert_eq!(delays.paused.order.first().unwrap().0, after.saturating_add(STARVED));
            assert_eq!(delays.paused.held[&DATABASE][&table()].1.len(), 2);
        }
        let sooner = after.saturating_add(STARVED);
        assert_eq!(refusals.waits(DATABASE, &erase("b"), sooner), (false, None));
        assert_eq!(refusals.waits(DATABASE, &erase("a"), sooner), (true, Some(report)));
        assert_eq!(refusals.waits(DATABASE, &offload, sooner), (true, None));
        assert_eq!(refusals.delays().paused.order.first().unwrap().0, now.saturating_add(LATE));
        assert_eq!(refusals.tables(DATABASE), BTreeSet::from([table()]));
        assert_eq!(refusals.waits(DATABASE, &offload, now.saturating_add(LATE)), (false, None));
        assert!(refusals.tables(DATABASE).is_empty());
        assert!(refusals.delays().paused.held.is_empty());
    }

    /// Unrun.
    #[test]
    fn a_job_without_a_usable_reply_waits_as_a_refused_file_does() {
        let refusals = Refusals::default();
        let now = rtdb_effects::system::monotonic().now();
        let job = JobKind::ColdErasure { table: table(), manifest: "first".into() };
        assert_eq!(refusals.waits(DATABASE, &job, now), (false, None));
        let reported = refusals.note_job(DATABASE, &job, now);
        assert_eq!(reported, Refused::Job(RefusedJob { database: DATABASE, job: job.clone(), why: JobRefusal::Unusable }));
        assert!(reported.to_string().contains("The erasure is not complete"), "{reported}");

        assert_eq!(refusals.waits(DATABASE, &job, now), (true, None));
        let next = JobKind::ColdErasure { table: table(), manifest: "second".into() };
        assert_eq!(refusals.waits(DATABASE, &next, now), (false, None), "the job of another manifest is another job");
        assert_eq!(refusals.waits(DATABASE, &JobKind::ColdOffload { table: table() }, now), (false, None));
        assert_eq!(refusals.waits(Uuid::from_u128(2), &job, now), (false, None));

        let later = now.saturating_add(REPEAT);
        assert_eq!(refusals.waits(DATABASE, &job, later), (true, Some(reported)));
        assert_eq!(refusals.waits(DATABASE, &job, later), (true, None), "one report in each interval");
        assert_eq!(refusals.waits(DATABASE, &job, now.saturating_add(RETRY)), (false, None), "it is asked for again");
    }

    /// Unrun.
    #[test]
    fn index_sections_that_stay_unbuilt_are_reported_with_their_table_and_reason() {
        let refusals = Refusals::default();
        let start = rtdb_effects::system::monotonic().now();
        let failed = |minutes: u64| refusals.note_unbuilt(
            DATABASE, &table(), Some("l01-rc-b05"), "rtdb.blob/key-home-refused", start.saturating_add(Duration::from_secs(minutes * 60)));
        assert_eq!(failed(0), None);
        assert_eq!(failed(10), None);
        let Some(Refused::Section(told)) = failed(16) else { panic!("it has lasted") };
        assert_eq!((told.minutes, &told.table), (16, &table()));
        let shown = told.to_string();
        for part in ["l01-rc-b05", "rtdb.blob/key-home-refused", "16 minutes"] { assert!(shown.contains(part), "{shown}"); }
        assert_eq!(failed(16), None, "one report in each interval");
        assert!(failed(17).is_some());
        assert!(failed(200).is_some(), "it lasts, however seldom the database is planned");
        refusals.owing_sections(Uuid::from_u128(2), &BTreeSet::new());
        refusals.owing_sections(DATABASE, &BTreeSet::from([table()]));
        assert!(failed(202).is_some());
        refusals.owing_sections(DATABASE, &BTreeSet::new());
        assert_eq!(failed(204), None, "a failure after the sections were built is a new one");
        let Some(Refused::Section(told)) = failed(264) else { panic!("an hour between two passes hides nothing") };
        assert_eq!(told.minutes, 60);
    }

    /// Unrun.
    #[test]
    fn a_job_refused_for_memory_holds_back_its_kind_and_table_for_a_minute() {
        let refusals = Refusals::default();
        let now = rtdb_effects::system::monotonic().now();
        let roll_up = |output: &str| JobKind::Compaction { table: table(), output: output.into() };
        let reported = refusals.note_starved(DATABASE, &roll_up("first"), now);
        assert_eq!(reported, Refused::Job(RefusedJob { database: DATABASE, job: roll_up("first"), why: JobRefusal::Memory }));
        assert!(reported.to_string().contains("refused as a compaction backlog"), "{reported}");

        assert_eq!(refusals.waits(DATABASE, &roll_up("second"), now), (true, None), "a new file gives the same roll-up another output");
        assert_eq!(refusals.waits(DATABASE, &JobKind::ColdOffload { table: table() }, now), (false, None));
        assert_eq!(refusals.waits(Uuid::from_u128(2), &roll_up("first"), now), (false, None));
        assert_eq!(refusals.tables(DATABASE), BTreeSet::from([table()]), "an idle database is planned again");

        let later = now.saturating_add(STARVED);
        assert_eq!(refusals.waits(DATABASE, &roll_up("first"), later), (false, None));
        refusals.note_starved(DATABASE, &roll_up("first"), now);
        refusals.review(DATABASE, &BTreeMap::new(), later);
        assert!(refusals.tables(DATABASE).is_empty());
    }

    /// Unrun.
    #[test]
    fn a_job_that_ended_late_holds_back_its_kind_and_table_for_a_quarter_of_an_hour() {
        let refusals = Refusals::default();
        let now = rtdb_effects::system::monotonic().now();
        let roll_up = |output: &str| JobKind::Compaction { table: table(), output: output.into() };
        let reported = refusals.note_late(DATABASE, &roll_up("first"), now);
        assert_eq!(reported, Refused::Job(RefusedJob { database: DATABASE, job: roll_up("first"), why: JobRefusal::Late }));
        assert!(reported.to_string().contains("not published"), "{reported}");

        let before = now.saturating_add(LATE - Duration::from_secs(1));
        assert_eq!(refusals.waits(DATABASE, &roll_up("second"), before), (true, None));
        assert_eq!(refusals.waits(DATABASE, &JobKind::ColdOffload { table: table() }, before), (false, None));
        assert_eq!(refusals.tables(DATABASE), BTreeSet::from([table()]), "an idle database is planned again");
        assert_eq!(refusals.waits(DATABASE, &roll_up("second"), now.saturating_add(LATE)), (false, None));
    }

    /// Unrun.
    #[test]
    fn a_late_removal_names_the_refused_files_that_it_waits_for() {
        let refusals = Refusals::default();
        let now = rtdb_effects::system::monotonic().now();
        refusals.note(DATABASE, 1, vec![refused(1, 1, Some(4))], now);
        refusals.note(DATABASE, 1, vec![refused(2, 1, Some(4))], now);
        assert_eq!(refusals.owing(DATABASE, |file| *file == name(2)), ["2"]);
        assert!(refusals.owing(Uuid::from_u128(2), |_| true).is_empty());
    }

    #[test]
    fn a_table_that_is_gone_is_not_apart() {
        let refusals = Refusals::default();
        let now = rtdb_effects::system::monotonic().now();
        refusals.note(DATABASE, 1, whole([1, 2]), now);
        refusals.note(DATABASE, 2, whole([3, 4]), now);
        assert_eq!(refusals.review(DATABASE, &BTreeMap::new(), now.saturating_add(REPEAT)), Review::default());
        assert!(refusals.tables(DATABASE).is_empty());
    }

    #[test]
    fn a_whole_refusal_long_after_another_does_not_leave_the_table_apart() {
        let refusals = Refusals::default();
        let now = rtdb_effects::system::monotonic().now();
        refusals.note(DATABASE, 1, whole([1, 2]), now);
        let later = now.saturating_add(RETRY);
        refusals.note(DATABASE, 2, whole([3, 4]), later);
        assert_eq!(refusals.review(DATABASE, &live([3, 4]), later).held, held([], [3, 4]));
    }

    #[test]
    fn a_slot_refused_on_trial_waits_and_is_tried_again_whole() {
        let refusals = Refusals::default();
        let now = rtdb_effects::system::monotonic().now();
        let slot = || (1..=5).map(|file| refused(file, 1, None)).collect::<Vec<_>>();
        refusals.note(DATABASE, 1, slot(), now);
        assert_eq!(refusals.review(DATABASE, &live(1..=6), now).held, held([], 1..=5));
        // The trial took the slot, with a file that was not refused before.
        let mut trial = slot();
        trial.push(refused(6, 1, None));
        assert_eq!(refusals.note(DATABASE, 1, trial, now).len(), 5);
        assert_eq!(refusals.review(DATABASE, &live(1..=6), now).held, held(1..=5, []));
        assert_eq!(refusals.review(DATABASE, &live(1..=6), now.saturating_add(RETRY)).held, held([], 1..=5));
    }
}

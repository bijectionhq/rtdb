use std::{collections::BTreeMap, sync::Arc};

use rtdb_index::{footprint::ErasedSubjects, read::Read};
use rtdb_temporal::basis::Basis;
use rtdb_types::{
    Iid, Result, TableRef,
    kernel::{Cut, Pos, Time},
};

use crate::{DatabaseSnapshot, invalid};

#[derive(Clone)]
pub struct ErasureWitness {
    pub table: TableRef,
    pub iid: Iid,
    pub at: Pos,
    pub time: Time,
}

/// The projected history used to admit a database read.
#[derive(Clone)]
pub struct ReadAdmission {
    cut: Cut,
    seen: Pos,
    basis: Basis,
    erasures: Arc<[ErasureWitness]>,
}

impl ReadAdmission {
    /// The two times name the last batch at or before each logical position.
    pub fn from_capture(
        cut: Cut,
        cut_time: Option<Time>,
        seen: Pos,
        seen_time: Option<Time>,
        erasures: Arc<[ErasureWitness]>,
    ) -> Result<Self> {
        if seen < cut.through
            || seen_time < cut_time
            || (seen == cut.through && seen_time != cut_time)
            || (cut.through == Pos(0) && cut_time.is_some())
            || (seen == Pos(0) && seen_time.is_some())
            || erasures.iter().any(|erase| {
                erase.at == Pos(0)
                    || erase.time == Time::MAX
                    || (erase.at <= cut.through) != (Some(erase.time) <= cut_time)
                    || (erase.at <= seen) != (Some(erase.time) <= seen_time)
                    || (erase.at == cut.through && Some(erase.time) != cut_time)
                    || (erase.at == seen && Some(erase.time) != seen_time)
            })
        {
            return Err(invalid(
                "read-admission",
                "The captured cut must belong to the admitted prefix",
            ));
        }
        let basis = match (cut_time, seen_time) {
            (None, seen) => Basis::at_genesis(seen)?,
            (Some(cut), Some(seen)) => Basis::new(cut, seen, cut.next()?)?,
            (Some(_), None) => {
                return Err(invalid(
                    "read-admission",
                    "The captured cut must belong to the admitted prefix",
                ));
            }
        };
        Ok(Self {
            cut,
            seen,
            basis,
            erasures,
        })
    }

    pub fn cut(&self) -> Cut {
        self.cut
    }
    pub fn seen(&self) -> Pos {
        self.seen
    }
    pub fn cut_time(&self) -> Option<Time> {
        self.basis.cut()
    }
    pub fn seen_time(&self) -> Option<Time> {
        self.basis.seen()
    }

    pub fn system_limit(&self, cap: Option<Time>) -> Option<Time> {
        self.cut_time()
            .map(|cut| cap.map_or(cut, |cap| cap.min(cut)))
    }

    pub(crate) fn for_window(&self, exclusive_cap: Time) -> Result<Basis> {
        match (self.basis.cut(), self.basis.seen()) {
            (Some(cut), Some(seen)) => Basis::new(cut, seen, exclusive_cap),
            (None, _) if exclusive_cap == Time::MIN => Ok(self.basis),
            _ => Err(invalid(
                "read-admission",
                "The read window must start from its captured prefix",
            )),
        }
    }

    /// The erases this read admits, each of which masks its iids at every cut.
    fn admitted_erasures(&self) -> Vec<ErasedSubjects> {
        let mut by_time = BTreeMap::<Time, ErasedSubjects>::new();
        for erase in self.erasures.iter().filter(|erase| erase.at <= self.seen) {
            by_time
                .entry(erase.time)
                .or_insert_with(|| ErasedSubjects { t_e: erase.time, tables: BTreeMap::new() })
                .tables
                .entry(erase.table.clone())
                .or_default()
                .insert(erase.iid);
        }
        by_time.into_values().collect()
    }
}

#[derive(Clone)]
pub struct AdmittedDatabase {
    snapshot: DatabaseSnapshot,
    admission: ReadAdmission,
}

impl AdmittedDatabase {
    pub fn from_capture(mut snapshot: DatabaseSnapshot, admission: ReadAdmission) -> Self {
        snapshot.mask(&admission.admitted_erasures());
        Self {
            snapshot,
            admission,
        }
    }

    pub(crate) fn snapshot(&self) -> &DatabaseSnapshot {
        &self.snapshot
    }
}

#[derive(Clone)]
pub(crate) enum DatabaseCapture {
    Legacy(DatabaseSnapshot),
    Admitted(AdmittedDatabase),
}

impl DatabaseCapture {
    pub(crate) fn snapshot(&self) -> &DatabaseSnapshot {
        match self {
            Self::Legacy(snapshot) => snapshot,
            Self::Admitted(database) => database.snapshot(),
        }
    }

    pub(crate) fn admission(&self) -> Option<&ReadAdmission> {
        match self {
            Self::Legacy(_) => None,
            Self::Admitted(database) => Some(&database.admission),
        }
    }

    pub(crate) fn snapshot_mut(&mut self) -> &mut DatabaseSnapshot {
        match self {
            Self::Legacy(snapshot) => snapshot,
            Self::Admitted(database) => &mut database.snapshot,
        }
    }

    /// The same database read through `reads`, still under the erases its admission admits.
    pub(crate) fn set_reads(&mut self, reads: Vec<Read>) {
        match self {
            Self::Legacy(snapshot) => snapshot.set_reads(reads),
            Self::Admitted(database) => {
                database.snapshot.set_reads(reads);
                database.snapshot.mask(&database.admission.admitted_erasures());
            }
        }
    }
}

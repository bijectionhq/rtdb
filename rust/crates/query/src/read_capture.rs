use std::{collections::BTreeSet, sync::Arc};

use rtdb_temporal::basis::{Admission, Basis};
use rtdb_types::{
    Anomaly, Iid, Result, TableRef,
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
    uuid_iid_tables: Arc<BTreeSet<TableRef>>,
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
            uuid_iid_tables: Arc::default(),
        })
    }

    /// Certifies which tables use UUIDs as IIDs in the projected cut.
    pub fn with_uuid_iid_tables(mut self, tables: Arc<BTreeSet<TableRef>>) -> Self {
        self.uuid_iid_tables = tables;
        self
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

    pub(crate) fn crossing_erasures<'a>(
        &'a self,
        table: &'a TableRef,
    ) -> impl Iterator<Item = &'a ErasureWitness> {
        self.erasures.iter().filter(move |erase| {
            &erase.table == table && self.basis.admit(erase.time, true, false) == Admission::Refuse
        })
    }

    pub(crate) fn uses_uuid_iids(&self, table: &TableRef) -> bool {
        self.uuid_iid_tables.contains(table)
    }
}

pub(crate) fn refuse_if_erased(touched: bool) -> Result<()> {
    if touched {
        return Err(Anomaly::incorrect(
            "rtdb/erased-under-view",
            "An erasure after the cut touches this read",
        ));
    }
    Ok(())
}

#[derive(Clone)]
pub struct AdmittedDatabase {
    snapshot: DatabaseSnapshot,
    admission: ReadAdmission,
}

impl AdmittedDatabase {
    pub fn from_capture(snapshot: DatabaseSnapshot, admission: ReadAdmission) -> Self {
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
}

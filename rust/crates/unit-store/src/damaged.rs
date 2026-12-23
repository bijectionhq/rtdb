//! What the readers of a storage domain found damaged.

use std::{collections::BTreeSet, sync::Arc};

use parking_lot::Mutex;
use rtdb_blob::key::ObjectKey;
use rtdb_observe::{Incident, IncidentSink};
use rtdb_value::error::{Anomaly, Code, FaultKind, Kind};

/// `monitoring/rtdb-alerts.yml` names this series.
pub const OBJECT_DAMAGED_TOTAL: &str = "rtdb_stored_object_damaged_total";
/// The series of this crate, for the host to register at startup.
pub const METRICS: [(&str, Code); 1] = [(OBJECT_DAMAGED_TOTAL, crate::errors::OBJECT_DAMAGED)];

/// How many objects are remembered as told. At the bound all are forgotten, so an object can be told again and none is missed.
const REMEMBERED: usize = 1024;

/// What a damaged object is to its reader.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum StoredKind {
    DataFile,
    Metadata,
    SeriesBlock,
    /// An object that a pass handles by its name alone.
    Object,
    /// The copy of an object in the recovery history.
    RecoveryCopy,
}

impl StoredKind {
    fn name(self) -> &'static str {
        match self {
            Self::DataFile => "data file",
            Self::Metadata => "metadata file",
            Self::SeriesBlock => "series block",
            Self::Object => "object",
            Self::RecoveryCopy => "recovery copy of",
        }
    }
}

/// Monitor: tells an operator of each damaged object once, however many reads meet it.
/// All stores of a storage domain on this node share one. A process without metrics has no sink and logs alone.
#[derive(Default)]
pub struct DamagedObjects {
    incidents: Option<Arc<dyn IncidentSink>>,
    /// Each object told, and apart from it its recovery copy.
    told: Mutex<BTreeSet<(ObjectKey, bool)>>,
}

impl DamagedObjects {
    pub(crate) fn telling(incidents: Arc<dyn IncidentSink>) -> Self {
        Self { incidents: Some(incidents), told: Mutex::default() }
    }

    /// `error` of a read of `object`. Where it says that the stored bytes are damaged, it names the object, and the first
    /// such read of the object raises an incident. Any other error is unchanged.
    pub fn found(&self, object: &ObjectKey, kind: StoredKind, error: Anomaly) -> Anomaly {
        if !error.is(&Kind::Fault(FaultKind::CorruptObject)) { return error; }
        if self.first(object, kind == StoredKind::RecoveryCopy) {
            let detail = format!("The {} {object} is damaged: {}", kind.name(), error.code.name);
            match &self.incidents {
                Some(incidents) => incidents.record(Incident::new(OBJECT_DAMAGED_TOTAL, crate::errors::OBJECT_DAMAGED.name, detail)),
                None => tracing::error!(%detail, "A stored object is damaged"),
            }
        }
        if error.context.contains_key("key") { error } else { error.with_context("key", object.to_string().into()) }
    }

    fn first(&self, object: &ObjectKey, copy: bool) -> bool {
        let told_as = (object.clone(), copy);
        let mut told = self.told.lock();
        if told.contains(&told_as) { return false; }
        if told.len() >= REMEMBERED { told.clear(); }
        told.insert(told_as)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use rtdb_observe::recording::IncidentRecorder;

    fn key(name: &str) -> ObjectKey { ObjectKey::new(format!("~objects/{name}")).unwrap() }
    fn failed(kind: FaultKind) -> Anomaly { Anomaly::from_code(Code::new("test/read", Kind::Fault(kind)), "read") }

    #[test]
    fn a_damaged_object_is_told_once_and_named_in_every_error() {
        let recorder = Arc::new(IncidentRecorder::default());
        let damaged = DamagedObjects::telling(recorder.clone());
        for _ in 0..3 {
            let error = damaged.found(&key("a"), StoredKind::Metadata, failed(FaultKind::CorruptObject));
            assert_eq!(error.context["key"], "~objects/a");
        }
        damaged.found(&key("b"), StoredKind::DataFile, failed(FaultKind::CorruptObject));
        let told = recorder.take();
        assert_eq!(told.len(), 2);
        assert_eq!(told[0].detail, "The metadata file ~objects/a is damaged: test/read");
        assert_eq!((told[0].kind, told[0].code), (METRICS[0].0, METRICS[0].1.name));
    }

    #[test]
    fn a_damaged_copy_is_told_beside_its_damaged_object() {
        let recorder = Arc::new(IncidentRecorder::default());
        let damaged = DamagedObjects::telling(recorder.clone());
        for kind in [StoredKind::DataFile, StoredKind::RecoveryCopy, StoredKind::Object, StoredKind::RecoveryCopy] {
            damaged.found(&key("a"), kind, failed(FaultKind::CorruptObject));
        }
        let told: Vec<_> = recorder.take().into_iter().map(|incident| incident.detail).collect();
        assert_eq!(told, ["The data file ~objects/a is damaged: test/read", "The recovery copy of ~objects/a is damaged: test/read"]);
    }

    #[test]
    fn an_erased_or_failed_read_is_no_damage() {
        let recorder = Arc::new(IncidentRecorder::default());
        let damaged = DamagedObjects::telling(recorder.clone());
        for kind in [FaultKind::KeyLost, FaultKind::Internal] {
            assert_eq!(damaged.found(&key("a"), StoredKind::DataFile, failed(kind)), failed(kind));
        }
        assert_eq!(recorder.count(OBJECT_DAMAGED_TOTAL), 0);
    }

    #[test]
    fn a_full_memory_forgets_and_still_tells_a_new_object() {
        let recorder = Arc::new(IncidentRecorder::default());
        let damaged = DamagedObjects::telling(recorder.clone());
        for object in 0..=REMEMBERED {
            damaged.found(&key(&object.to_string()), StoredKind::SeriesBlock, failed(FaultKind::CorruptObject));
        }
        assert_eq!(recorder.count(OBJECT_DAMAGED_TOTAL), REMEMBERED + 1);
    }
}

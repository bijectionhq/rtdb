use std::{collections::BTreeMap, sync::Arc};

use rtdb_columnar::{MemoryBudget, MemoryReservation};
use rtdb_format::data::{EncodedEvent, PageEvent};
use rtdb_temporal::AdmittedPolygonCalculator;
use rtdb_types::{EventOp, Iid, Result, Timestamp};

/// Page and trie order use IID, then descending system time. Each complete
/// key within the current physical bucket owns its temporal state.
pub(in crate::merge) struct EntityStates<'a, State> {
    bucket: Option<Iid>,
    plain: Option<State>,
    keyed: BTreeMap<&'a [u8], (State, Arc<MemoryReservation>)>,
}

impl<'a, State> EntityStates<'a, State> {
    pub(in crate::merge) fn new() -> Self {
        Self {
            bucket: None,
            plain: None,
            keyed: BTreeMap::new(),
        }
    }

    pub(in crate::merge) fn get(
        &mut self,
        event: &'a PageEvent,
        memory: &Arc<MemoryBudget>,
        init: impl FnOnce() -> State,
    ) -> Result<&mut State> {
        if self.bucket != Some(event.iid) {
            self.plain = None;
            self.keyed.clear();
            self.bucket = Some(event.iid);
        }
        let Some(key) = event.entity_key() else {
            return Ok(self.plain.get_or_insert_with(init));
        };
        match self.keyed.entry(key) {
            std::collections::btree_map::Entry::Occupied(entry) => Ok(&mut entry.into_mut().0),
            std::collections::btree_map::Entry::Vacant(entry) => {
                let charge = memory.reserve(std::mem::size_of::<State>() + 512)?;
                Ok(&mut entry.insert((init(), charge)).0)
            }
        }
    }
}

pub(in crate::merge) struct SameTimeState {
    pub(in crate::merge) calculator: AdmittedPolygonCalculator,
    pub(in crate::merge) system_from: Option<Timestamp>,
    pub(in crate::merge) erased: bool,
}

pub(in crate::merge) fn needs_same_time_resolution(events: &[PageEvent]) -> bool {
    events.windows(2).any(|pair| pair[0].iid >= pair[1].iid)
        || events.iter().any(|event| {
            event.op == EventOp::Erase
                || event.valid_time.is_empty()
                || event.system_from == Timestamp::MAX
        })
}

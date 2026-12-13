//! The optional immutable register supplied by the selected head extension.

use std::{any::Any, fmt::Debug, sync::Arc};

use rtdb_history::Section;
use rtdb_value::error::Result;

use super::PlacedDecide;

pub trait HeadArm: Any + Debug + PlacedDecide {
    fn placement_epoch(&self) -> Option<u64>;
    fn checkpoint_sections(&self, history_floor: u64) -> Result<Vec<Section>>;
    fn same_encoding(&self, other: &dyn HeadArm) -> bool;
}

#[derive(Clone, Debug, Default)]
pub struct PlacedArm(Option<Arc<dyn HeadArm>>);

impl PlacedArm {
    pub fn new(arm: impl HeadArm) -> Self { Self(Some(Arc::new(arm))) }

    pub fn is_empty(&self) -> bool { self.0.is_none() }

    pub fn downcast_ref<T: HeadArm>(&self) -> Option<&T> {
        (self.0.as_deref()? as &dyn Any).downcast_ref()
    }

    pub(crate) fn decisions(&self) -> &dyn PlacedDecide {
        self.0.as_deref().map_or(&crate::BaseHead as &dyn PlacedDecide, |arm| arm as &dyn PlacedDecide)
    }

    pub(crate) fn placement_epoch(&self) -> Option<u64> {
        self.0.as_deref().and_then(HeadArm::placement_epoch)
    }

    pub(crate) fn checkpoint_sections(&self, history_floor: u64) -> Result<Vec<Section>> {
        self.0.as_deref().map_or_else(|| Ok(Vec::new()), |arm| arm.checkpoint_sections(history_floor))
    }
}

impl PartialEq for PlacedArm {
    fn eq(&self, other: &Self) -> bool {
        match (&self.0, &other.0) {
            (None, None) => true,
            (Some(left), Some(right)) => Arc::ptr_eq(left, right) || left.same_encoding(right.as_ref()),
            _ => false,
        }
    }
}

impl Eq for PlacedArm {}

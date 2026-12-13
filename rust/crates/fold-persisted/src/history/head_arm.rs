//! The optional immutable register supplied by the selected head extension.

use std::{any::Any, fmt::Debug, sync::Arc};

use rtdb_history::Section;
use std::collections::BTreeSet;

use rtdb_typed::erase::binding::{BindingPoint, BoundUnit};
use rtdb_value::{coord::Version, error::{Anomaly, Result}, id::Place, unit_digest::UnitAnchorKey};

use super::{AnchorChange, PlacedDecide};

pub trait HeadArm: Any + Debug + Send + Sync {
    fn schema(&self) -> (&'static str, rtdb_value::schema::SchemaId);
    fn decisions(&self) -> &dyn PlacedDecide;
    fn fold_anchor(&self, unit: &UnitAnchorKey, change: &AnchorChange) -> Result<PlacedArm>;
    fn fold_marker(&self, unit: &[u8; 32], place: Place) -> PlacedArm;
    fn fold_binding_premise(&self, point: BindingPoint, unit: BoundUnit, carrier: Place) -> Result<PlacedArm>;
    fn discard_binding_premises(&self, digests: &mut dyn Iterator<Item = [u8; 32]>) -> PlacedArm;
    fn fold_table_oids(&self, tables: BTreeSet<u32>, at: Version) -> Option<PlacedArm>;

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

    pub(crate) fn schema(&self) -> Option<(&'static str, rtdb_value::schema::SchemaId)> {
        self.0.as_deref().map(HeadArm::schema)
    }

    pub(crate) fn decisions(&self) -> &dyn PlacedDecide {
        self.0.as_deref().map_or(&crate::BaseHead as &dyn PlacedDecide, HeadArm::decisions)
    }

    pub(crate) fn fold_anchor(&self, unit: &UnitAnchorKey, change: &AnchorChange) -> Result<Self> {
        self.require_extension()?.fold_anchor(unit, change)
    }

    pub(crate) fn fold_marker(&self, unit: &[u8; 32], place: Place) -> Result<Self> {
        Ok(self.require_extension()?.fold_marker(unit, place))
    }

    pub(crate) fn fold_binding_premise(&self, point: BindingPoint, unit: BoundUnit, carrier: Place) -> Result<Self> {
        self.require_extension()?.fold_binding_premise(point, unit, carrier)
    }

    pub(crate) fn discard_binding_premises(&mut self, digests: &mut dyn Iterator<Item = [u8; 32]>) {
        if let Some(arm) = self.0.as_deref() {
            *self = arm.discard_binding_premises(digests);
        }
    }

    pub(crate) fn fold_table_oids(&self, tables: BTreeSet<u32>, at: Version) -> Option<Self> {
        self.0.as_deref()?.fold_table_oids(tables, at)
    }

    fn require_extension(&self) -> Result<&dyn HeadArm> {
        self.0.as_deref().ok_or_else(|| Anomaly::from_code(crate::errors::FOLD_MISMATCH,
            "The head has no installed register for this owner effect"))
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

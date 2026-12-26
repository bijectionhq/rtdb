//! Exact set union without introducing intersection coordinates. Collections
//! already denote unions of their members. Canonical leaf order makes reduction
//! independent of row order, partitioning and nested collection structure.
use std::collections::BTreeMap;

#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod contributions;
use contributions::{Contributions, components_fit};
#[path = "union_step.rs"]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod union_step;
#[path = "union_cost_step.rs"]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod union_cost_step;
use union_cost_step::{ComponentChange, admission_bytes, array_bytes, stage_component};

use crate::{
    Coords,
    Geometry,
    GeometryDeclaration,
    GeometryRefusal,
    GeometrySpace,
    GeometryWork,
    Gv,
    Kind,
    Size,
    TierBound,
    LARGE,
};

fn insert(
    value: Geometry,
    space: &GeometrySpace,
    members: &mut BTreeMap<Vec<u8>, Geometry>,
    work: &mut GeometryWork,
) -> Result<(), GeometryRefusal> {
    work.charge(1)?;
    if value.space != *space {
        return Err(crate::unsupported_space(
            "Union members require the same coordinate space",
        ));
    }
    if let Coords::Collection(children) = value.coords {
        for child in children {
            insert(child, space, members, work)?;
        }
        return Ok(());
    }
    if value.is_empty() {
        return Ok(());
    }
    let value = crate::standardize::standardize(value, work)?;
    let bytes = value.wkb_len();
    let log = union_step::search_size(members.len()).ilog2() as usize;
    work.charge(union_step::search_levels(bytes, log))?;
    work.allocate(bytes)?;
    let key = value.wkb();
    if !members.contains_key(&key) {
        if !union_step::leaf_fits(members.len(), LARGE.ring_coordinates) {
            return Err(LARGE.over("union component bound".into(), TierBound::Components));
        }
        work.allocate_retained(union_step::retained_charge(0, value.retained_bytes()))?;
        members.insert(key, value);
    }
    Ok(())
}

/// Private reduction state, independent of row, checkpoint and storage owners.
/// Multiplicity belongs to contributions, not the represented geometric set:
/// retracting one duplicate must not remove another row's contribution.
pub struct State {
    space: GeometrySpace,
    members: BTreeMap<Vec<u8>, (Geometry, Contributions)>,
}

impl State {
    pub fn new(space: GeometrySpace) -> Result<Self, GeometryRefusal> {
        space.validate_kernel()?;
        Ok(Self {
            space,
            members: BTreeMap::new(),
        })
    }

    pub fn space(&self) -> &GeometrySpace {
        &self.space
    }

    /// Normalize a whole contribution before touching retained state. A refusal
    /// spends work but leaves the previous state intact.
    pub fn add(&mut self, value: Geometry, work: &mut GeometryWork) -> Result<(), GeometryRefusal> {
        let mut leaves = BTreeMap::new();
        insert(value, &self.space, &mut leaves, work)?;
        self.add_members(leaves, |value| (value, Contributions::one()), work)
    }

    pub fn retract(
        &mut self,
        value: Geometry,
        work: &mut GeometryWork,
    ) -> Result<(), GeometryRefusal> {
        work.scoped(|work| {
            let mut leaves = BTreeMap::new();
            insert(value, &self.space, &mut leaves, work)?;
            let log = union_step::search_size(self.members.len()).ilog2() as usize;
            for key in leaves.keys() {
                work.charge(union_step::search_levels(key.len(), log))?;
                if !self.members.contains_key(key) {
                    return Err(crate::invalid(
                        "Union retraction has no retained contribution",
                    ));
                }
            }
            for key in leaves.into_keys() {
                let Some((_, count)) = self.members.get_mut(&key) else {
                    return Err(crate::invalid(
                        "Union retraction has no retained contribution",
                    ));
                };
                match count.retracted() {
                    Some(rest) => *count = rest,
                    None => {
                        self.members.remove(&key);
                    }
                }
            }
            Ok(())
        })
    }

    pub fn merge(&mut self, other: Self, work: &mut GeometryWork) -> Result<(), GeometryRefusal> {
        if self.space != other.space {
            return Err(crate::unsupported_space(
                "Union states require the same coordinate space",
            ));
        }
        self.add_members(other.members, std::convert::identity, work)
    }

    fn add_members<T>(
        &mut self,
        members: BTreeMap<Vec<u8>, T>,
        contribution: impl Fn(T) -> (Geometry, Contributions),
        work: &mut GeometryWork,
    ) -> Result<(), GeometryRefusal> {
        // Reserve before collecting, including transient duplicate keys. The
        // input iterator is an already bounded canonical map, never host rows.
        work.allocate(array_bytes(
            members.len(),
            std::mem::size_of::<(Vec<u8>, Geometry, Contributions)>(),
        ))?;
        let mut members = members
            .into_iter()
            .map(|(key, member)| {
                let (value, count) = contribution(member);
                (key, value, count)
            })
            .collect::<Vec<_>>();
        let mut added = 0usize;
        let log = union_step::search_size(self.members.len()).ilog2() as usize;
        for (key, value, count) in &mut members {
            work.charge(union_step::search_levels(key.len(), log))?;
            let retained = self.members.get(key.as_slice()).map(|(_, held)| *held);
            *count = match stage_component(retained, *count, &mut added) {
                ComponentChange::Insert(total) => {
                    work.allocate_retained(union_step::retained_charge(key.len(), value.retained_bytes()))?;
                    total
                }
                ComponentChange::Increment(total) => total,
                ComponentChange::Overflow => return Err(crate::invalid("Union contribution count exceeds u64")),
            };
        }
        if !components_fit(self.members.len(), added, LARGE.ring_coordinates) {
            return Err(LARGE.over("union component bound".into(), TierBound::Components));
        }
        for (key, value, count) in members {
            self.members
                .entry(key)
                .and_modify(|(_, retained)| *retained = count)
                .or_insert((value, count));
        }
        Ok(())
    }

    pub fn finish(self, work: &mut GeometryWork) -> Result<Geometry, GeometryRefusal> {
        finish(
            self.members.into_values().map(|(value, _)| value),
            &self.space,
            work,
        )
    }
}

/// Missing/null handling belongs to the aggregate contract. This kernel takes
/// admitted values in one space, removes empty/duplicate leaves and returns an
/// admitted GeometryCollection. It does not snap, repair or dissolve
/// boundaries.
pub fn reduce(
    values: impl IntoIterator<Item = Geometry>,
    space: &GeometrySpace,
    work: &mut GeometryWork,
) -> Result<Geometry, GeometryRefusal> {
    work.scoped(|work| {
        let mut state = State::new(space.clone())?;
        for value in values {
            state.add(value, work)?;
        }
        state.finish(work)
    })
}

fn finish(
    members: impl ExactSizeIterator<Item = Geometry>,
    space: &GeometrySpace,
    work: &mut GeometryWork,
) -> Result<Geometry, GeometryRefusal> {
    work.scoped(|work| {
        work.allocate(array_bytes(members.len(), std::mem::size_of::<Geometry>()))?;
        let value = Geometry {
            space: space.clone(),
            kind: Kind::GeometryCollection,
            coords: Coords::Collection(members.collect()),
            heights: union_step::needs_heights(space.is_ground()),
        };
        // Re-admission enforces the complete output's coordinate, ring, byte
        // and component bounds, including nested multipart members.
        work.allocate(admission_bytes(value.retained_bytes()))?;
        crate::admit_value_with_work(
            &Gv::from(&value),
            &GeometryDeclaration {
                space: space.clone(),
                size: Size::Large,
            },
            work,
        )
    })
}

#[cfg(test)]
mod tests {
    use serde_json::json;

    use super::*;

    #[test]
    fn union_charges_include_the_empty_search_and_saturate_at_capacity() {
        assert_eq!(array_bytes(0, usize::MAX), 0);
        assert_eq!(array_bytes(7, 3), 21);
        assert_eq!(array_bytes(usize::MAX, 2), usize::MAX);
        assert_eq!(admission_bytes(7), 112);
        assert_eq!(admission_bytes(usize::MAX / 16 + 1), usize::MAX);
        assert_eq!(union_step::search_size(0), 1);
        assert_eq!(union_step::search_levels(7, 0), 14);
        assert_eq!(union_step::search_levels(usize::MAX, 1), usize::MAX);
        assert_eq!(union_step::retained_charge(10, 4), 110);
        assert_eq!(union_step::retained_charge(1, usize::MAX), usize::MAX);
        assert!(!union_step::leaf_fits(usize::MAX, usize::MAX));
        let one = Contributions::one();
        let mut growth = 0;
        assert!(matches!(stage_component(Some(one), one, &mut growth), ComponentChange::Increment(_)));
        assert_eq!(growth, 0);
        assert!(matches!(stage_component(None, one, &mut growth), ComponentChange::Insert(_)));
        assert_eq!(growth, 1);
        assert!(components_fit(2, growth, 4));
        assert!(!components_fit(2, growth, 3));
        let mut full = usize::MAX;
        assert!(matches!(stage_component(None, one, &mut full), ComponentChange::Insert(_)));
        assert!(!components_fit(0, full, usize::MAX));
    }

    #[test]
    fn union_state_retracts_duplicate_contributions_and_refuses_atomically() -> anyhow::Result<()> {
        let space = GeometrySpace::wgs84_xy();
        let point = |x| Geometry::new(Kind::Point, Coords::Point([x, 0.]), space.clone());
        let mut state = State::new(space.clone())?;
        let a = point(1.);
        let b = point(2.);
        let collection = Geometry::new(
            Kind::GeometryCollection,
            Coords::Collection(vec![a.clone(), a.clone(), b.clone()]),
            space.clone(),
        );
        let mut work = GeometryWork::default();
        state.add(collection.clone(), &mut work)?;
        let mut partition = State::new(space.clone())?;
        partition.add(a.clone(), &mut work)?;
        state.merge(partition, &mut work)?;
        state.retract(collection, &mut work)?;
        assert!(state.retract(b.clone(), &mut work).is_err());
        assert!(state
            .add(b, &mut GeometryWork::with_limits(0, 1_000_000))
            .is_err());
        state.retract(a, &mut work)?;
        assert!(state.finish(&mut work)?.is_empty());
        Ok(())
    }

    #[test]
    fn overflow_on_the_second_union_leaf_cannot_increment_the_first() -> anyhow::Result<()> {
        let space = GeometrySpace::wgs84_xy();
        let point = |x| Geometry::new(Kind::Point, Coords::Point([x, 0.]), space.clone());
        let mut leaves = [point(1.), point(2.)];
        leaves.sort_by_key(Geometry::wkb);
        let [first, second] = leaves;
        let mut work = GeometryWork::default();
        let mut state = State::new(space.clone())?;
        state.add(first.clone(), &mut work)?;
        state.add(second.clone(), &mut work)?;
        let mut overflowing = State::new(space)?;
        overflowing.add(first.clone(), &mut work)?;
        let one = Contributions::one();
        let mut maximum = one;
        for _ in 1..64 {
            maximum = maximum.combined(maximum).unwrap().combined(one).unwrap();
        }
        assert!(maximum.combined(one).is_none());
        overflowing.members.insert(second.wkb(), (second.clone(), maximum));
        assert!(state.merge(overflowing, &mut work).is_err());
        state.retract(first, &mut work)?;
        state.retract(second, &mut work)?;
        assert!(state.finish(&mut work)?.is_empty());
        Ok(())
    }

    #[test]
    fn union_is_exact_associative_and_order_independent() -> anyhow::Result<()> {
        let space = GeometrySpace::wgs84_xy();
        let a = crate::admit_value(
            &Gv::from(&json!({"type":"LineString","coordinates":[[0.,0.],[3.,2.]]})),
            &GeometryDeclaration {
                space: space.clone(),
                size: Size::Large,
            },
        )?;
        let b = crate::admit_value(
            &Gv::from(&json!({"type":"LineString","coordinates":[[0.,1.],[3.,0.]]})),
            &GeometryDeclaration {
                space: space.clone(),
                size: Size::Large,
            },
        )?;
        let union = |values| reduce(values, &space, &mut GeometryWork::default());
        let expected = union(vec![a.clone(), b.clone()])?;
        assert_eq!(expected, union(vec![b.clone(), a.clone(), b.clone()])?);
        assert_eq!(
            expected,
            union(vec![
                union(vec![a.clone()])?,
                union(vec![b.clone(), a.clone()])?
            ])?
        );
        assert_eq!(expected.position_count(), 4); // no rounded intersection is introduced
        assert!(union(vec![])?.is_empty());
        assert!(reduce(
            vec![a],
            &space,
            &mut GeometryWork::with_limits(0, 1_000_000)
        )
        .is_err());
        Ok(())
    }
}

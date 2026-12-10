//! Learned place-local routing for a committed vector generation.

use std::{cmp::Ordering, collections::BTreeMap};

use rtdb_value::error::{Anomaly, Result};

use super::projection::VectorRouting;

const MAGIC: &[u8] = b"RTDBROUTER\x01";
const MIN_LEAF: usize = 64;
pub const FLAT_POPULATION: usize = 256;
const MAX_DEPTH: usize = 10;
const MAX_DIMENSIONS: usize = 4096;
const MAX_CALIBRATION_PROBES: usize = 16;
const MAX_CALIBRATION_NEIGHBOURS: usize = 128;
const BOUND_SLACK: f64 = 1e-8;

/// The learned payload of one place router. The writer binds it to its stage version.
#[derive(Clone, Debug, PartialEq)]
pub struct RouterModel {
    dimensions: usize,
    root: Node,
    calibration: Vec<Vec<u16>>,
}

#[derive(Clone, Debug, PartialEq)]
enum Node {
    Leaf { count: u64 },
    Branch { direction: Vec<f64>, boundary: f64, left: Box<Node>, right: Box<Node> },
}

/// A leaf and its conservative lower bound on omitted cosine distances.
#[derive(Clone, Debug, PartialEq)]
pub struct RouterCell {
    pub path: Vec<u32>,
    pub lower_bound: f64,
}

impl RouterModel {
    pub fn dimensions(&self) -> usize { self.dimensions }

    /// Learn deterministic cosine splits from the supplied population of one place.
    /// A tie across a split is kept together, even if this prevents creating two minimum-size clusters.
    pub fn train(dimensions: usize, population: &[&[f32]]) -> Result<Option<Self>> {
        if !(1..=MAX_DIMENSIONS).contains(&dimensions) { return Err(invalid_model()); }
        if population.len() <= FLAT_POPULATION { return Ok(None); }
        let mut points = population.iter().map(|point| {
            if point.len() != dimensions { return Err(invalid_model()); }
            normalized(point).ok_or_else(invalid_model)
        }).collect::<Result<Vec<_>>>()?;
        points.sort_unstable_by(|left, right| compare_vector(left, right));
        let ratio = population.len() / MIN_LEAF;
        let depth = (ratio.ilog2() as usize).div_ceil(2).min(MAX_DEPTH);
        let root = Node::train(points.clone(), depth);
        if matches!(root, Node::Leaf { .. }) { return Ok(None); }
        let calibration = Self::calibrate(&root, &points);
        Ok(Some(Self { dimensions, root, calibration }))
    }

    pub fn for_generation(&self, generation: u64) -> LearnedRouting<'_> { LearnedRouting { generation, model: self } }

    /// Ordered cells for a finite nonzero query of the model's dimensions.
    pub fn probe(&self, components: &[f32]) -> Result<Vec<RouterCell>> {
        if components.len() != self.dimensions { return Err(invalid_model()); }
        let point = normalized(components).ok_or_else(invalid_model)?;
        Ok(self.root.cells(&point))
    }

    /// A cell budget measured on the place's own leave-one-out probes.
    /// Readers independently verify the requested recall against the bound of unopened cells.
    pub fn calibrated_cells(&self, limit: usize, recall: f64) -> Option<usize> {
        if limit == 0 || !recall.is_finite() || !(0.0..=1.0).contains(&recall) || recall == 0.0 {
            return None;
        }
        let required = (limit as f64 * recall).ceil() as usize;
        if self.calibration.is_empty() { return None; }
        let mut budget = 0;
        for trial in &self.calibration {
            let mut cells = trial.get(..limit)?.to_vec();
            let (_, result, _) = cells.select_nth_unstable(required - 1);
            budget = budget.max(usize::from(*result));
        }
        Some(budget)
    }

    fn calibrate(root: &Node, points: &[Vec<f64>]) -> Vec<Vec<u16>> {
        let placement: Vec<_> = points.iter().map(|point| root.route(point)).collect();
        let probes = points.len().div_ceil(MAX_CALIBRATION_PROBES);
        (0..points.len()).step_by(probes).map(|test| {
            let probe = &points[test];
            let order: BTreeMap<_, _> = root.cells(probe).into_iter().enumerate()
                .map(|(index, cell)| (cell.path, (index + 1) as u16)).collect();
            let mut neighbours: Vec<_> = points.iter().enumerate().filter(|(index, _)| *index != test)
                .map(|(index, point)| (dot(probe, point), index)).collect();
            neighbours.sort_unstable_by(|left, right| right.0.total_cmp(&left.0).then(left.1.cmp(&right.1)));
            neighbours.into_iter().take(MAX_CALIBRATION_NEIGHBOURS).map(|(_, index)| order[&placement[index]]).collect()
        }).collect()
    }

    pub fn encode(&self) -> Vec<u8> {
        let mut bytes = MAGIC.to_vec();
        bytes.extend_from_slice(&(self.dimensions as u16).to_be_bytes());
        self.root.encode(&mut bytes);
        if !self.calibration.is_empty() {
            bytes.push(self.calibration.len() as u8);
            for trial in &self.calibration {
                bytes.push(trial.len() as u8);
                for cells in trial { bytes.extend_from_slice(&cells.to_be_bytes()); }
            }
        }
        bytes
    }

    pub fn decode(bytes: &[u8]) -> Result<Self> {
        let mut bytes = bytes.strip_prefix(MAGIC).ok_or_else(invalid_model)?;
        let dimensions = usize::from(u16::from_be_bytes(take(&mut bytes).ok_or_else(invalid_model)?));
        if !(1..=MAX_DIMENSIONS).contains(&dimensions) { return Err(invalid_model()); }
        let (root, count) = Node::decode(&mut bytes, dimensions, MAX_DEPTH).ok_or_else(invalid_model)?;
        if count <= FLAT_POPULATION as u64 || matches!(root, Node::Leaf { .. }) {
            return Err(invalid_model());
        }
        let mut calibration = Vec::new();
        if !bytes.is_empty() {
            let [probes] = take(&mut bytes).ok_or_else(invalid_model)?;
            if !(1..=MAX_CALIBRATION_PROBES).contains(&usize::from(probes)) { return Err(invalid_model()); }
            let leaves = root.leaves();
            for _ in 0..probes {
                let [neighbours] = take(&mut bytes).ok_or_else(invalid_model)?;
                if usize::from(neighbours) != MAX_CALIBRATION_NEIGHBOURS { return Err(invalid_model()); }
                let trial = (0..neighbours).map(|_| {
                    let cells = u16::from_be_bytes(take(&mut bytes).ok_or_else(invalid_model)?);
                    if cells == 0 || usize::from(cells) > leaves { return Err(invalid_model()); }
                    Ok(cells)
                }).collect::<Result<_>>()?;
                calibration.push(trial);
            }
        }
        if !bytes.is_empty() { return Err(invalid_model()); }
        Ok(Self { dimensions, root, calibration })
    }
}

impl Node {
    fn leaves(&self) -> usize {
        match self {
            Self::Leaf { .. } => 1,
            Self::Branch { left, right, .. } => left.leaves() + right.leaves(),
        }
    }

    fn route(&self, point: &[f64]) -> Vec<u32> {
        let mut path = Vec::new();
        let mut node = self;
        while let Self::Branch { direction, boundary, left, right } = node {
            let upper = dot(point, direction) > *boundary;
            path.push(upper as u32);
            node = if upper { right } else { left };
        }
        path
    }

    fn cells(&self, probe: &[f64]) -> Vec<RouterCell> {
        let mut cells = Vec::new();
        self.probe(probe, &mut Vec::new(), 0.0, &mut cells);
        cells.sort_unstable_by(|left, right| left.lower_bound.total_cmp(&right.lower_bound).then(left.path.cmp(&right.path)));
        cells
    }

    fn probe(&self, probe: &[f64], path: &mut Vec<u32>, bound: f64, cells: &mut Vec<RouterCell>) {
        match self {
            Self::Leaf { .. } => cells.push(RouterCell { path: path.clone(), lower_bound: bound }),
            Self::Branch { direction, boundary, left, right } => {
                let norm = dot(direction, direction).sqrt();
                let projection = dot(probe, direction);
                let query_unit = (projection / norm).clamp(-1.0, 1.0);
                let edge_unit = (boundary / norm).clamp(-1.0, 1.0);
                let similarity = query_unit * edge_unit + ((1.0 - query_unit.powi(2)) * (1.0 - edge_unit.powi(2))).sqrt();
                let distance = (1.0 - similarity - BOUND_SLACK).clamp(0.0, 2.0);
                path.push(0);
                left.probe(probe, path, if projection > *boundary { bound.max(distance) } else { bound }, cells);
                *path.last_mut().expect("the branch put its component on the path") = 1;
                right.probe(probe, path, if projection < *boundary { bound.max(distance) } else { bound }, cells);
                path.pop();
            }
        }
    }

    fn train(mut points: Vec<Vec<f64>>, depth: usize) -> Self {
        let leaf = Self::Leaf { count: points.len() as u64 };
        if depth == 0 || points.len() < 2 * MIN_LEAF { return leaf; }
        let farthest = |pivot: &[f64]| {
            points.iter().min_by(|left, right| dot(pivot, left).total_cmp(&dot(pivot, right))
                .then_with(|| compare_vector(left, right))).expect("a split has at least two nonempty leaves")
        };
        let left = farthest(&points[0]);
        let right = farthest(left);
        let direction: Vec<_> = left.iter().zip(right).map(|(left, right)| right - left).collect();
        let mut ordered: Vec<_> = points.iter().enumerate().map(|(index, point)| (dot(point, &direction), index)).collect();
        ordered.sort_unstable_by(|left, right| left.0.total_cmp(&right.0).then(left.1.cmp(&right.1)));
        let middle = points.len() / 2;
        let Some(split) = (MIN_LEAF..=points.len() - MIN_LEAF)
            .filter(|&at| ordered[at - 1].0 < ordered[at].0).min_by_key(|&at| (at.abs_diff(middle), at))
        else { return leaf };
        let boundary = ordered[split - 1].0;
        let mut left = Vec::with_capacity(split);
        let mut right = Vec::with_capacity(points.len() - split);
        for (index, (_, old)) in ordered.into_iter().enumerate() {
            let point = std::mem::take(&mut points[old]);
            if index < split { left.push(point); } else { right.push(point); }
        }
        Self::Branch {
            direction, boundary,
            left: Box::new(Self::train(left, depth - 1)), right: Box::new(Self::train(right, depth - 1)),
        }
    }

    fn encode(&self, bytes: &mut Vec<u8>) {
        match self {
            Self::Leaf { count } => {
                bytes.push(0);
                bytes.extend_from_slice(&count.to_be_bytes());
            }
            Self::Branch { direction, boundary, left, right } => {
                bytes.push(1);
                bytes.extend_from_slice(&boundary.to_bits().to_be_bytes());
                for value in direction { bytes.extend_from_slice(&value.to_bits().to_be_bytes()); }
                left.encode(bytes);
                right.encode(bytes);
            }
        }
    }

    fn decode(bytes: &mut &[u8], dimensions: usize, depth: usize) -> Option<(Self, u64)> {
        let [tag] = take(bytes)?;
        match tag {
            0 => {
                let count = u64::from_be_bytes(take(bytes)?);
                (count >= MIN_LEAF as u64).then_some((Self::Leaf { count }, count))
            }
            1 if depth > 0 => {
                let boundary = finite(bytes)?;
                let direction = (0..dimensions).map(|_| finite(bytes)).collect::<Option<Vec<_>>>()?;
                let norm = dot(&direction, &direction).sqrt();
                if norm == 0.0 || norm > 2.0 + BOUND_SLACK || boundary.abs() > norm + BOUND_SLACK { return None; }
                let (left, left_count) = Self::decode(bytes, dimensions, depth - 1)?;
                let (right, right_count) = Self::decode(bytes, dimensions, depth - 1)?;
                let count = left_count.checked_add(right_count)?;
                Some((Self::Branch { direction, boundary, left: Box::new(left), right: Box::new(right) }, count))
            }
            _ => None,
        }
    }
}

/// A model bound to the generation component of the signed section key.
pub struct LearnedRouting<'a> {
    generation: u64,
    model: &'a RouterModel,
}

impl VectorRouting for LearnedRouting<'_> {
    fn generation(&self) -> u64 { self.generation }

    fn route(&self, vector: &[f32]) -> Vec<u32> {
        let point = normalized(vector).expect("index projection admits a finite nonzero vector before routing");
        self.model.root.route(&point)
    }
}

fn compare_vector(left: &[f64], right: &[f64]) -> Ordering {
    left.iter().zip(right).map(|(left, right)| left.total_cmp(right))
        .find(|ordering| *ordering != Ordering::Equal).unwrap_or(Ordering::Equal)
}

fn dot(left: &[f64], right: &[f64]) -> f64 { left.iter().zip(right).map(|(left, right)| left * right).sum() }

fn normalized(point: &[f32]) -> Option<Vec<f64>> {
    let norm = point.iter().map(|&component| f64::from(component).powi(2)).sum::<f64>().sqrt();
    (norm.is_finite() && norm > 0.0).then(|| point.iter().map(|&component| f64::from(component) / norm).collect())
}

fn finite(bytes: &mut &[u8]) -> Option<f64> {
    let value = f64::from_bits(u64::from_be_bytes(take(bytes)?));
    value.is_finite().then_some(value)
}

fn take<const N: usize>(bytes: &mut &[u8]) -> Option<[u8; N]> {
    let (part, rest) = bytes.split_at_checked(N)?;
    *bytes = rest;
    part.try_into().ok()
}

fn invalid_model() -> Anomaly {
    Anomaly::from_code(crate::errors::INVALID_PROJECTION, "The learned router model has invalid dimensions, samples or cells")
}

#[cfg(test)]
mod tests {
    use std::collections::BTreeMap;

    use super::*;

    #[test]
    fn deterministic_router_keeps_tied_points_together_and_every_leaf_above_its_minimum() {
        let points: Vec<[f32; 2]> = (0..1024).map(|i| [1.0, (i / 2) as f32 - 256.0]).collect();
        let mut inputs: Vec<_> = points.iter().map(|point| point.as_slice()).collect();
        let model = RouterModel::train(2, &inputs).unwrap().unwrap();
        inputs.reverse();
        assert_eq!(model.encode(), RouterModel::train(2, &inputs).unwrap().unwrap().encode());
        let decoded = RouterModel::decode(&model.encode()).unwrap();
        assert_eq!(decoded, model);
        let routing = decoded.for_generation(17);
        assert_eq!(routing.generation(), 17);
        let mut leaves = BTreeMap::<_, usize>::new();
        for pair in points.chunks_exact(2) {
            let path = routing.route(&pair[0]);
            assert_eq!(path, routing.route(&pair[1]));
            *leaves.entry(path).or_default() += 2;
        }
        assert!(leaves.len() > 1);
        assert!(leaves.values().all(|&count| count >= MIN_LEAF));
        assert!(RouterModel::decode(&model.encode()[..model.encode().len() - 1]).is_err());
        assert!(RouterModel::train(2, &inputs[..256]).unwrap().is_none());
        assert!(RouterModel::train(2, &[&[1.0, 0.0]; 512]).unwrap().is_none());
    }

    #[test]
    fn calibrated_cell_order_bounds_the_distance_of_every_member() {
        let points: Vec<[f32; 2]> = (0..512).map(|row| [1.0, row as f32 - 256.0]).collect();
        let source: Vec<_> = points.iter().map(|point| point.as_slice()).collect();
        let model = RouterModel::train(2, &source).unwrap().unwrap();
        let probe = [-1.0, -0.5];
        let cells = model.probe(&probe).unwrap();
        assert!(cells.windows(2).all(|pair| pair[0].lower_bound <= pair[1].lower_bound));
        let budget = model.calibrated_cells(64, 0.95).unwrap();
        assert!((1..=cells.len()).contains(&budget));
        let query = normalized(&probe).unwrap();
        let routing = model.for_generation(1);
        for point in points {
            let path = routing.route(&point);
            let bound = cells.iter().find(|cell| cell.path == path).unwrap().lower_bound;
            assert!(bound <= 1.0 - dot(&query, &normalized(&point).unwrap()));
        }
    }
}

use super::{generation::{RouterGeneration, RouterGenerationState}, section::SectionKey};
use rtdb_value::coord::Version;

/// A learned model as signed section derivation sees it at one captured basis.
#[derive(Clone)]
pub struct CommittedRouter {
    pub generation: RouterGeneration,
    pub model: RouterModel,
    pub key: SectionKey,
}

impl CommittedRouter {
    pub fn activation(&self) -> Option<Version> {
        match self.generation.state() {
            RouterGenerationState::Active { activated_at } => Some(activated_at),
            RouterGenerationState::Staged | RouterGenerationState::Tainted { .. } | RouterGenerationState::Retired { .. } => None,
        }
    }
}

pub fn invalid_record() -> Anomaly {
    Anomaly::from_code(crate::errors::CORRUPT_SECTION, "An index router has an invalid committed row")
}

//! Learned place-local routing for a committed vector generation.

use std::{cmp::Ordering, collections::{BTreeMap, BinaryHeap}};

use rtdb_storage_encoding::coord::Version;
use {rtdb_value::error::{Anomaly, Result}, rtdb_storage_encoding::{field::array as take, order::TotalF64}};

use super::{
    direction::{Direction, direction},
    generation::RouterGeneration,
    projection::{MAX_DIMENSIONS, VectorRouting},
    router_rules,
    router_step::{self, SampleStatus},
    section::SectionKey,
};

#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod calibration;
pub use calibration::RouterCalibration;

const MAGIC: &[u8] = b"RTDBROUTER\x01";
const MIN_LEAF: usize = 64;
pub const FLAT_POPULATION: usize = 256;
const MAX_DEPTH: usize = 10;
pub const MAX_CALIBRATION_SAMPLE: usize = 1024;
const MAX_CALIBRATION_PROBES: usize = 16;
const MAX_CALIBRATION_NEIGHBOURS: usize = 128;
const BOUND_SLACK: f64 = 1e-8;

/// The learned payload of one place router. The writer binds it to its stage version.
#[derive(Clone, Debug, PartialEq)]
pub struct RouterModel {
    dimensions: usize,
    root: Node,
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
        if !router_step::dimensions_valid(dimensions, usize::from(MAX_DIMENSIONS)) { return Err(invalid_model()); }
        if !router_step::population_trains_router(population.len(), FLAT_POPULATION) { return Ok(None); }
        let mut points = population.iter().map(|point| {
            if point.len() != dimensions { return Err(invalid_model()); }
            normalized(point).ok_or_else(invalid_model)
        }).collect::<Result<Vec<_>>>()?;
        points.sort_unstable_by(|left, right| compare_vector(left, right));
        let ratio = population.len() / MIN_LEAF;
        let depth = (ratio.ilog2() as usize).div_ceil(2).min(MAX_DEPTH);
        let root = Node::train(points, depth);
        if matches!(root, Node::Leaf { .. }) { return Ok(None); }
        Ok(Some(Self { dimensions, root }))
    }

    pub fn for_generation(&self, generation: u64) -> LearnedRouting<'_> { LearnedRouting { generation, model: self } }

    /// Ordered cells for a finite nonzero query of the model's dimensions.
    pub fn probe(&self, components: &[f32]) -> Result<Vec<RouterCell>> {
        if components.len() != self.dimensions { return Err(invalid_model()); }
        let point = normalized(components).ok_or_else(invalid_model)?;
        Ok(self.root.cells(&point))
    }

    pub fn encode(&self) -> Vec<u8> {
        let mut bytes = MAGIC.to_vec();
        bytes.extend_from_slice(&(self.dimensions as u16).to_be_bytes());
        self.root.encode(&mut bytes);
        bytes
    }

    pub fn decode(bytes: &[u8]) -> Result<Self> {
        let mut bytes = bytes.strip_prefix(MAGIC).ok_or_else(invalid_model)?;
        let dimensions = usize::from(u16::from_be_bytes(take(&mut bytes).ok_or_else(invalid_model)?));
        if !router_step::dimensions_valid(dimensions, usize::from(MAX_DIMENSIONS)) { return Err(invalid_model()); }
        let (root, count) = Node::decode(&mut bytes, dimensions, MAX_DEPTH).ok_or_else(invalid_model)?;
        if !router_step::decoded_router_valid(count, FLAT_POPULATION as u64, matches!(root, Node::Leaf { .. })) {
            return Err(invalid_model());
        }
        // A model written before activation-cut calibration may carry training-time trials.
        // Validate that persisted encoding without admitting those trials for serving.
        if !bytes.is_empty() {
            decode_trials(&mut bytes, root.leaves())?;
        }
        if !bytes.is_empty() { return Err(invalid_model()); }
        Ok(Self { dimensions, root })
    }

    pub fn leaves(&self) -> usize { self.root.leaves() }
}

/// Least number of hits meeting the encoded binary64 target. Every other target asks for all of them.
pub fn recall_hits(limit: usize, recall: f64) -> usize {
    router_rules::target_hits(limit, recall.to_bits())
}

impl RouterCalibration {
    pub fn measure(model: &RouterModel, activated_at: Version, vectors: &[&[f32]]) -> Result<Self> {
        match router_step::calibration_sample_status(vectors.len(), MAX_CALIBRATION_SAMPLE) {
            SampleStatus::TooLarge => return Err(invalid_model()),
            SampleStatus::Trivial => return Ok(Self { activated_at, trials: Vec::new() }),
            SampleStatus::Measure => {}
        }
        let placement = vectors.iter().map(|vector| {
            if vector.len() != model.dimensions { return Err(invalid_model()); }
            normalized(vector).map(|point| model.root.route(&point)).ok_or_else(invalid_model)
        }).collect::<Result<Vec<_>>>()?;
        let stride = router_step::calibration_probe_stride(vectors.len(), MAX_CALIBRATION_PROBES);
        let trials = vectors.iter().enumerate().step_by(stride).map(|(test, &probe)| {
            let order: BTreeMap<_, _> = model.probe(probe)?.into_iter().enumerate()
                .map(|(index, cell)| (cell.path, (index + 1) as u16)).collect();
            let cosine = CosineProbe::new(probe);
            let mut neighbours: Vec<_> = vectors.iter().zip(&placement).enumerate().filter(|(index, _)| *index != test)
                .map(|(index, (point, path))| {
                    let distance = cosine.distance(point.iter().copied()).ok_or_else(invalid_model)?;
                    Ok((distance, index, path))
                }).collect::<Result<_>>()?;
            neighbours.sort_unstable_by(|left, right| left.0.total_cmp(&right.0).then(left.1.cmp(&right.1)));
            neighbours.into_iter().take(MAX_CALIBRATION_NEIGHBOURS)
                .map(|(_, _, path)| order.get(path).copied().ok_or_else(invalid_model)).collect::<Result<Vec<_>>>()
        }).collect::<Result<_>>()?;
        Ok(Self { activated_at, trials })
    }

    /// The smallest list count meeting the target on every measured trial.
    pub fn cells(&self, limit: usize, recall: f64, leaves: usize) -> usize {
        self.cell_budget(limit, recall.to_bits(), leaves)
    }

    pub fn encode(&self) -> Vec<u8> {
        let mut bytes = self.activated_at.0.to_be_bytes().to_vec();
        bytes.push(self.trials.len() as u8);
        for trial in &self.trials {
            bytes.push(trial.len() as u8);
            for cells in trial { bytes.extend_from_slice(&cells.to_be_bytes()); }
        }
        bytes
    }

    pub fn decode(mut bytes: &[u8], leaves: usize) -> Result<Self> {
        let activated_at = Version(u64::from_be_bytes(take(&mut bytes).ok_or_else(invalid_model)?));
        let trials = decode_trials(&mut bytes, leaves)?;
        if !bytes.is_empty() { return Err(invalid_model()); }
        Ok(Self { activated_at, trials })
    }
}

fn decode_trials(bytes: &mut &[u8], leaves: usize) -> Result<Vec<Vec<u16>>> {
    let [probes] = take(bytes).ok_or_else(invalid_model)?;
    if !router_step::trial_probes_valid(usize::from(probes), MAX_CALIBRATION_PROBES) { return Err(invalid_model()); }
    (0..probes).map(|_| {
        let [neighbours] = take(bytes).ok_or_else(invalid_model)?;
        if !router_step::trial_neighbours_valid(usize::from(neighbours), MAX_CALIBRATION_NEIGHBOURS) { return Err(invalid_model()); }
        (0..neighbours).map(|_| {
            let cells = u16::from_be_bytes(take(bytes).ok_or_else(invalid_model)?);
            if !router_step::trial_cell_position_valid(cells, leaves) { return Err(invalid_model()); }
            Ok(cells)
        }).collect()
    }).collect()
}

/// Certifies the requested fraction of neighbours against the next unopened cell.
pub struct FirstPageRecall {
    required: usize,
    best: BinaryHeap<TotalF64>,
}

impl FirstPageRecall {
    pub fn new(required: usize) -> Self {
        Self { required, best: BinaryHeap::new() }
    }

    pub fn observe(&mut self, distance: f64) {
        let distance = TotalF64::new(distance);
        if self.best.len() < self.required {
            self.best.push(distance);
        } else if let Some(mut worst) = self.best.peek_mut() && distance < *worst {
            *worst = distance;
        }
    }

    pub fn certifies(&self, omitted_bound: f64) -> bool {
        self.best.len() == self.required && self.best.peek().is_some_and(|score| score.get() < omitted_bound)
    }
}

/// Cosine rescoring and calibration use the same arithmetic on the original f32 components.
pub fn cosine_distance(
    stored: impl ExactSizeIterator<Item = f32>, probe: impl ExactSizeIterator<Item = f32>,
) -> Option<f64> {
    if stored.len() != probe.len() { return None; }
    let (dot, stored_norm, probe_norm) = stored.zip(probe).fold((0.0, 0.0, 0.0), |(dot, stored_norm, probe_norm), (stored, probe)| {
        let stored = f64::from(stored);
        let probe = f64::from(probe);
        (dot + stored * probe, stored_norm + stored * stored, probe_norm + probe * probe)
    });
    cosine_from_products(dot, stored_norm, probe_norm.sqrt())
}

/// The direction of a vector of these components.
pub fn direction_of(components: impl Iterator<Item = f32>) -> Direction {
    direction(&components.map(f32::to_bits).collect::<Vec<_>>())
}

/// Why a search refuses a row whose vector has no distance to a probe of `dimensions` components that has a direction: no
/// answer leaves such a row out in silence. `None` where the vector has a distance.
pub fn undirected(components: impl ExactSizeIterator<Item = f32>, dimensions: usize) -> Option<Anomaly> {
    if components.len() != dimensions {
        return Some(Anomaly::from_code(crate::errors::CORRUPT_SECTION, "A stored vector has another dimension than its column"));
    }
    match direction_of(components) {
        Direction::Given => None,
        Direction::Zero => Some(Anomaly::from_code(rtdb_value::errors::VECTOR_ZERO_NORM,
            "A row that a search by cosine distance reads holds a zero vector")),
        Direction::NotFinite => Some(Anomaly::from_code(rtdb_value::errors::VECTOR_COMPONENT,
            "A row that a search by cosine distance reads holds a vector with a component that is not finite")),
    }
}

/// The refusal of a row that has no distance to a probe of `dimensions` components ([`undirected`]).
pub fn no_distance(stored: impl ExactSizeIterator<Item = f32>, dimensions: usize) -> Anomaly {
    undirected(stored, dimensions)
        .unwrap_or_else(|| Anomaly::from_code(rtdb_value::errors::VECTOR_ZERO_NORM, "The probe of a search by cosine distance has no direction"))
}

/// A borrowed query and its length, inseparable for the lifetime of a ranking.
/// Keep the original components. Normalizing them before the dot changes rounding.
pub struct CosineProbe<'a, T> {
    components: &'a [T],
    norm: f64,
}

impl<'a, T: Copy + Into<f32>> CosineProbe<'a, T> {
    pub fn new(components: &'a [T]) -> Self {
        let norm = components.iter().fold(0.0_f64, |sum, &component| {
            let value = f64::from(Into::<f32>::into(component));
            sum + value * value
        }).sqrt();
        Self { components, norm }
    }

    /// The refusal of a stored vector that has no distance to this probe.
    pub fn no_distance(&self, stored: impl ExactSizeIterator<Item = f32>) -> Anomaly { no_distance(stored, self.components.len()) }

    pub fn distance(&self, stored: impl ExactSizeIterator<Item = f32>) -> Option<f64> {
        if stored.len() != self.components.len() { return None; }
        let (dot, squared) = stored.zip(self.components).fold((0.0, 0.0), |(dot, squared), (x, &y)| {
            let x = f64::from(x);
            (dot + x * f64::from(Into::<f32>::into(y)), squared + x * x)
        });
        cosine_from_products(dot, squared, self.norm)
    }
}

fn cosine_from_products(dot: f64, stored_norm: f64, probe_length: f64) -> Option<f64> {
    let divisor = stored_norm.sqrt() * probe_length;
    (divisor.is_finite() && divisor > 0.0).then(|| rtdb_storage_encoding::cosine_range::distance(dot / divisor))
}

/// Bound the opposite half-space. Rounding a unit projection to ±1
/// can erase a nonzero transverse component. Enlarge both squared
/// components before the square root, where that error is amplified.
fn split_distance(projection: f64, boundary: f64, squared_norm: f64) -> f64 {
    if !squared_norm.is_normal() { return 0.0; }
    let norm = squared_norm.sqrt();
    let query = (projection / norm).clamp(-1.0, 1.0);
    let edge = (boundary / norm).clamp(-1.0, 1.0);
    let transverse = |unit: f64| 1.0 - unit * unit + BOUND_SLACK;
    let similarity = query * edge + (transverse(query) * transverse(edge)).sqrt();
    (1.0 - similarity - BOUND_SLACK).clamp(0.0, 2.0)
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
                let projection = dot(probe, direction);
                let distance = split_distance(projection, *boundary, dot(direction, direction));
                path.push(0);
                left.probe(probe, path, if projection > *boundary { bound.max(distance) } else { bound }, cells);
                path.pop();
                path.push(1);
                right.probe(probe, path, if projection < *boundary { bound.max(distance) } else { bound }, cells);
                path.pop();
            }
        }
    }

    fn train(points: Vec<Vec<f64>>, depth: usize) -> Self {
        let leaf = Self::Leaf { count: points.len() as u64 };
        if !router_step::node_can_split(depth, points.len(), MIN_LEAF) { return leaf; }
        let Some(direction) = split_direction(&points) else { return leaf };
        let ordered = order_by_projection(points, &direction);
        let Some((split, boundary)) = select_split(&ordered) else { return leaf };
        let (left, right) = partition_ordered(ordered, split);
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
                let count = router_step::branch_count_sum(left_count, right_count)?;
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

    #[allow(clippy::expect_used, reason = "`Projection::derive` routes only a vector with finite components that are not all zero.")]
    fn route(&self, vector: &[f32]) -> Vec<u32> {
        let point = normalized(vector).expect("index projection admits a finite nonzero vector before routing");
        self.model.root.route(&point)
    }
}

fn split_direction(points: &[Vec<f64>]) -> Option<Vec<f64>> {
    let farthest = |pivot: &[f64]| {
        points.iter().min_by(|left, right| dot(pivot, left).total_cmp(&dot(pivot, right))
            .then_with(|| compare_vector(left, right)))
    };
    let left = farthest(points.first()?)?;
    let right = farthest(left)?;
    Some(left.iter().zip(right).map(|(left, right)| right - left).collect())
}

fn order_by_projection(points: Vec<Vec<f64>>, direction: &[f64]) -> Vec<(f64, usize, Vec<f64>)> {
    let mut ordered: Vec<_> = points.into_iter().enumerate().map(|(index, point)| (dot(&point, direction), index, point)).collect();
    ordered.sort_unstable_by(|left, right| left.0.total_cmp(&right.0).then(left.1.cmp(&right.1)));
    ordered
}

fn select_split(ordered: &[(f64, usize, Vec<f64>)]) -> Option<(usize, f64)> {
    let count = ordered.len();
    let middle = count / 2;
    ordered.iter().zip(ordered.iter().skip(1)).enumerate()
        .filter(|(last, (below, above))| router_step::split_position_valid(last + 1, count, MIN_LEAF, below.0 < above.0))
        .map(|(last, (below, _))| (last + 1, below.0))
        .min_by_key(|&(at, _)| (at.abs_diff(middle), at))
}

fn partition_ordered(ordered: Vec<(f64, usize, Vec<f64>)>, split: usize) -> (Vec<Vec<f64>>, Vec<Vec<f64>>) {
    let mut left = Vec::with_capacity(split);
    let mut right = Vec::with_capacity(ordered.len() - split);
    for (index, (_, _, point)) in ordered.into_iter().enumerate() {
        if index < split { left.push(point); } else { right.push(point); }
    }
    (left, right)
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

fn invalid_model() -> Anomaly {
    Anomaly::from_code(crate::errors::INVALID_PROJECTION, "The learned router model has invalid dimensions, samples or cells")
}

/// A learned model as signed section derivation sees it at one captured basis.
#[derive(Clone)]
pub struct CommittedRouter {
    pub generation: RouterGeneration,
    pub model: RouterModel,
    pub calibration: Option<RouterCalibration>,
    /// The database whose owner measured `calibration` on its own rows (SHARD-v2 R57 §3: calibration is per owner). A
    /// calibration another database measured reached this one with a handoff's copy of the model row: it seeds this owner's
    /// routing until the owner publishes its own, and never stands for it. `None` for a calibration recorded before the field,
    /// which only the database that holds it measured.
    pub calibrated_in: Option<[u8; 16]>,
    pub lifecycle_time: rtdb_value::timestamp::Timestamp,
    pub key: SectionKey,
}

impl CommittedRouter {
    /// Whether this router's calibration is the one `database` measured itself: what its owner's maintenance looks for before
    /// it measures, and what a seeded copy is not.
    pub fn calibrated_by(&self, database: [u8; 16]) -> bool {
        router_step::calibrated_by_owner(
            self.calibration.is_some(),
            self.calibrated_in.is_some(),
            self.calibrated_in == Some(database),
        )
    }

    pub fn activation(&self) -> Option<Version> { router_rules::activation(self.generation.state()) }

    /// Whether this router is active and was activated at or below `cut`.
    pub fn serves_at(&self, cut: Version) -> bool {
        crate::activation_step::serves(self.activation().map(|at| at.0), cut.0)
    }

    /// Whether a read at `cut` takes this router and not `held`, another one of the same place.
    pub fn takes_over(&self, held: Option<&Self>, cut: Version) -> bool {
        let at = |router: &Self| router.activation().map(|at| at.0);
        crate::activation_step::takes_over(held.and_then(at), at(self), cut.0)
    }
}

pub fn invalid_record() -> Anomaly {
    Anomaly::from_code(crate::errors::CORRUPT_SECTION, "An index router has an invalid committed row")
}

#[cfg(test)]
mod tests {
    use std::collections::BTreeMap;

    use super::*;

    #[test]
    fn recall_uses_the_encoded_fraction_even_at_integer_rounding_boundaries() {
        assert_eq!(recall_hits(0, 0.1), 0);
        assert_eq!(recall_hits(10, 0.1_f64.next_down()), 1);
        assert_eq!(recall_hits(10, 0.1), 2);
        assert_eq!(recall_hits(10, 0.5), 5);
        assert_eq!(recall_hits(128, f64::from_bits(1)), 1);
        assert_eq!(recall_hits(128, 1.0_f64.next_down()), 128);
        assert_eq!(recall_hits(128, 1.0), 128);
    }

    #[test]
    fn only_a_measured_calibration_with_a_valid_request_can_narrow_a_probe() {
        let calibration = RouterCalibration { activated_at: Version(23), trials: vec![vec![2, 4]] };
        assert_eq!(calibration.cells(2, 0.5, 7), 2);
        assert_eq!(calibration.cells(2, 1.0, 7), 4);
        assert_eq!(calibration.cells(2, f64::from_bits(1), 7), 2);
        assert_eq!(calibration.cells(0, 0.5, 7), 7);
        for recall in [0.0, -0.0, -0.5, 1.0_f64.next_up(), f64::INFINITY, f64::NEG_INFINITY, f64::NAN] {
            assert_eq!(calibration.cells(2, recall, 7), 7);
            assert_eq!(recall_hits(2, recall), 2);
        }
        let cleared = calibration.without_trials();
        assert_eq!(cleared.activated_at(), Version(23));
        assert_eq!(cleared.cells(2, 0.5, 7), 7);
    }

    #[test]
    fn the_tightest_trial_sets_the_budget_for_the_requested_prefix() {
        let calibration = RouterCalibration {
            activated_at: Version(23),
            trials: vec![vec![2, 1, 8], vec![7, 4], vec![3]],
        };
        assert_eq!(calibration.cells(1, 0.5, 9), 7);
        assert_eq!(calibration.cells(2, 0.5, 9), 4);
        assert_eq!(calibration.cells(2, 0.5_f64.next_up(), 9), 7);
        assert_eq!(calibration.cells(4, 1.0, 9), 8);
    }

    #[test]
    fn prepared_cosine_matches_full_scan_bits_and_undefined_inputs() {
        let cases: &[&[f32]] = &[
            &[], &[1.0], &[0.0, -0.0], &[f32::NAN, 1.0], &[1.0, f32::INFINITY],
            &[f32::MAX, f32::MIN_POSITIVE], &[0.1, 0.7], &[-0.1, -0.7], &[0.7, -0.1],
            &[1e20, 1.0, -1e20], &[1.0, 1.0, 1.0],
        ];
        for &query in cases {
            let prepared = CosineProbe::new(query);
            for &row in cases {
                let scan = cosine_distance(row.iter().copied(), query.iter().copied());
                assert_eq!(prepared.distance(row.iter().copied()).map(f64::to_bits), scan.map(f64::to_bits));
            }
        }
    }

    /// (Unrun.)
    #[test]
    fn a_vector_has_a_distance_exactly_where_it_has_a_direction() {
        let probe = [1.0, 0.0];
        for stored in [
            &[f32::from_bits(1), 0.0][..], &[f32::MAX, f32::MAX], &[0.0, -0.0], &[f32::NAN, 1.0], &[f32::INFINITY, 1.0], &[1.0], &[],
        ] {
            let distance = cosine_distance(stored.iter().copied(), probe.iter().copied());
            assert_eq!(distance.is_some(), undirected(stored.iter().copied(), probe.len()).is_none(), "{stored:?}");
        }
        assert!(undirected([0.0, -0.0].into_iter(), 2).is_some_and(|error| error.code.name == "rtdb.vector/zero-norm"));
    }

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
        assert!(RouterModel::train(2, &[&[1.0, 0.0][..]; 512]).unwrap().is_none());
    }

    #[test]
    fn a_model_gives_back_a_training_vector_to_a_reader_of_its_partner() {
        let points: Vec<[f32; 2]> = (0..512).map(|row| [1.0, row as f32 - 256.0]).collect();
        let inputs: Vec<_> = points.iter().map(|point| point.as_slice()).collect();
        let model = RouterModel::train(2, &inputs).unwrap().unwrap();
        let Node::Branch { direction, .. } = &model.root else { panic!("the model splits its population") };
        let trained: Vec<Vec<f64>> = points.iter().map(|point| normalized(point).unwrap()).collect();
        let (partner, erased) = trained.iter().flat_map(|left| trained.iter().map(move |right| (left, right)))
            .find(|(left, right)| left.iter().zip(*right).zip(direction).all(|((left, right), step)| right - left == *step))
            .expect("the first split runs between two training vectors");
        let rebuilt = partner.iter().zip(direction).map(|(left, step)| left + step);
        assert!(rebuilt.zip(erased).all(|(rebuilt, erased)| (rebuilt - erased).abs() < 1e-12));
    }

    #[test]
    fn activation_calibration_round_trips_and_budgets_the_exact_cosine_neighbours() {
        let training: Vec<[f32; 2]> = (0..512).map(|row| [1.0, row as f32 - 256.0]).collect();
        let inputs: Vec<_> = training.iter().map(|point| point.as_slice()).collect();
        let model = RouterModel::train(2, &inputs).unwrap().unwrap();
        let sample = [[1.0, 5.0], [1.0, 11.0], [1.0, -9.0], [1.0, -22.0]];
        let sample: Vec<_> = sample.iter().map(|vector| vector.as_slice()).collect();
        let calibration = RouterCalibration::measure(&model, Version(23), &sample).unwrap();
        let opened = calibration.cells(3, 2.0 / 3.0, model.leaves());
        for (probe, trial) in sample.iter().zip(&calibration.trials) {
            assert_eq!(trial.len(), 3);
            assert!(trial.iter().filter(|&&position| usize::from(position) <= opened).count() >= 2);
            let order = model.probe(probe).unwrap();
            let nearest = sample.iter().filter(|point| *point != probe)
                .min_by(|left, right| {
                    let distance = |point: &[f32]| cosine_distance(point.iter().copied(), probe.iter().copied()).unwrap();
                    distance(left).total_cmp(&distance(right))
                }).unwrap();
            assert_eq!(order[usize::from(trial[0]) - 1].path, model.for_generation(1).route(nearest));
        }
        let bytes = calibration.encode();
        let restored = RouterCalibration::decode(&bytes, model.leaves()).unwrap();
        assert_eq!(restored, calibration);
        assert_eq!(restored.activated_at(), Version(23));
        assert!(RouterCalibration::decode(&bytes[..bytes.len() - 1], model.leaves()).is_err());
    }

    #[test]
    fn rounded_split_endpoint_still_covers_a_transverse_component() {
        let mut points = vec![&[-1.0_f32, 0.0][..]; 129];
        points.extend(vec![&[1.0_f32, 0.0][..]; 128]);
        let model = RouterModel::train(2, &points).unwrap().unwrap();
        let probe = [0.0, 1.0];
        let row = [-1.0, 1.4e-8];
        let path = model.for_generation(1).route(&row);
        assert_eq!(path, model.for_generation(1).route(&[-1.0, 0.0]));
        let cells = model.probe(&probe).unwrap();
        let cell = cells.iter().find(|cell| cell.path == path).unwrap();
        let distance = CosineProbe::new(&probe).distance(row.into_iter()).unwrap();
        assert!(distance < 1.0 - BOUND_SLACK);
        assert!(cell.lower_bound <= distance);
        assert_eq!(split_distance(0.0, 0.0, f64::from_bits(1)), 0.0);
    }

    #[test]
    fn calibrated_cell_order_bounds_the_distance_of_every_member() {
        let points: Vec<[f32; 2]> = (0..512).map(|row| [1.0, row as f32 - 256.0]).collect();
        let source: Vec<_> = points.iter().map(|point| point.as_slice()).collect();
        let model = RouterModel::train(2, &source).unwrap().unwrap();
        let probe = [-1.0, -0.5];
        let cells = model.probe(&probe).unwrap();
        assert!(cells.windows(2).all(|pair| pair[0].lower_bound <= pair[1].lower_bound));
        let calibration = RouterCalibration::measure(&model, Version(8), &source).unwrap();
        let budget = calibration.cells(64, 0.95, model.leaves());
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

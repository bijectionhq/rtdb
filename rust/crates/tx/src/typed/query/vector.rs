use crate::typed::{filter::Predicate, model::{F32, F64, Row, Value}};

use super::{Answer, Nearness, RankedWindow, VectorServed};

struct Probe<'q> {
    components: &'q [F32],
    norm: f64,
    tail_norm: f64,
    split: usize,
}

impl<'q> Probe<'q> {
    fn new(components: &'q [F32]) -> Self {
        let split = components.len().div_ceil(2);
        let norm = components.iter().map(|value| f64::from(value.0).powi(2)).sum::<f64>().sqrt();
        let tail_norm = components[split..].iter().map(|value| f64::from(value.0).powi(2)).sum::<f64>().sqrt();
        Self { components, norm, tail_norm, split }
    }

    fn prepare<'r>(&self, stored: &'r [F32]) -> Option<Distance<'r>> {
        if stored.len() != self.components.len() || stored.iter().any(|value| !value.0.is_finite()) {
            return None;
        }
        let (mut norm_squared, mut dot) = (0.0, 0.0);
        for (value, query) in stored[..self.split].iter().zip(self.components) {
            let value = f64::from(value.0);
            norm_squared += value * value;
            dot += value * f64::from(query.0);
        }
        let mut tail_squared = 0.0;
        for value in &stored[self.split..] {
            let square = f64::from(value.0).powi(2);
            tail_squared += square;
            norm_squared += square;
        }
        let divisor = self.norm * norm_squared.sqrt();
        if divisor == 0.0 { return None; }
        // Cauchy-Schwarz bounds the remaining dot product.
        // Round outward by more than the accumulated binary64 error at MAX_VECTOR_DIMS.
        let upper_cosine = (dot + tail_squared.sqrt() * self.tail_norm) / divisor + 1e-10;
        let bound = 1.0 - upper_cosine.clamp(-1.0, 1.0);
        Some(Distance { tail: &stored[self.split..], dot, divisor, bound })
    }

    fn score(&self, distance: Distance<'_>) -> F64 {
        let dot = distance.tail.iter().zip(&self.components[self.split..]).fold(distance.dot, |dot, (stored, query)| {
            dot + f64::from(stored.0) * f64::from(query.0)
        });
        F64(1.0 - (dot / distance.divisor).clamp(-1.0, 1.0))
    }
}

struct Distance<'r> {
    tail: &'r [F32],
    dot: f64,
    divisor: f64,
    bound: f64,
}

pub(super) fn answer<'r, R: Clone + 'r>(
    column: &str, components: &[F32], mode: Nearness, predicate: &Predicate,
    visible: impl Iterator<Item = (&'r Row, &'r R)>, staged: impl Iterator<Item = (&'r Row, &'r R)>,
    mut window: RankedWindow<'_, R>,
) -> Answer<(Row, R)> {
    let probe = Probe::new(components);
    let prepare = |(row, extra): (&'r Row, &'r R)| {
        if !predicate.matches(row) { return None; }
        let Some(Value::Vector(stored)) = row.columns.get(column) else { return None; };
        Some((row, extra, probe.prepare(stored)?))
    };
    let mut examined = 0;
    for (row, extra, distance) in staged.filter_map(prepare) {
        window.add(row, extra, probe.score(distance));
        examined += 1;
    }
    let candidates = visible.filter_map(prepare);
    let mut bound = None;
    match mode {
        Nearness::Approximate { recall } if recall.0 < 1.0 => {
            let mut candidates: Vec<_> = candidates.collect();
            candidates.sort_unstable_by(|(left, _, a), (right, _, b)| {
                a.bound.total_cmp(&b.bound).then_with(|| left.id.cmp(&right.id))
                    .then_with(|| left.place.cmp(&right.place)).then_with(|| left.valid.from.cmp(&right.valid.from))
            });
            // Use the same probe set on every page, independent of the cursor.
            let chosen = ((recall.0 * candidates.len() as f64).ceil() as usize).max(window.limit());
            bound = candidates.get(chosen).map(|(_, _, distance)| distance.bound);
            for (row, extra, distance) in candidates.into_iter().take(chosen) {
                window.add(row, extra, probe.score(distance));
                examined += 1;
            }
        }
        Nearness::Exact | Nearness::Approximate { .. } => {
            for (row, extra, distance) in candidates {
                window.add(row, extra, probe.score(distance));
                examined += 1;
            }
        }
    }
    Answer::Nearest {
        page: window.finish(),
        served: VectorServed { mode, exact: bound.is_none(), bound: F64(bound.unwrap_or(2.0)), examined },
    }
}

use std::{fmt::Debug, str::FromStr};

use rtdb_budget::memory::MemoryBudget;
use rtdb_fold_core::temporal::AdmittedPolygonCalculator;
use rtdb_storage_encoding::{time::{EventHeader, EventOp, EventPosition, row_rank::precedes}, id::Iid, position::TxId};
use rtdb_value::{time::Interval, timestamp::Timestamp};

use super::{Disposition, emission};
use crate::compact::horizon_step::system_cell_closed;

const FIXTURE: &str = include_str!(concat!(
    env!("CARGO_MANIFEST_DIR"),
    "/../../../verification/rtdb/RTDB/Repr/fixtures/merge-stream.tsv"
));

enum Operation {
    Write(EventOp),
    Erase(Option<u64>),
}

struct Row {
    seed: u64,
    floor: i64,
    prune: Option<u64>,
    iid: u128,
    position: u64,
    order: (i64, u64),
    valid: Interval,
    operation: Operation,
    expected: (Disposition, u8, Option<i64>),
}

fn number<T: FromStr<Err: Debug>>(field: &str) -> T {
    field.parse().unwrap()
}

fn optional_number<T: FromStr<Err: Debug>>(field: &str) -> Option<T> {
    (field != "-").then(|| number(field))
}

impl Row {
    fn read(line: &str) -> Self {
        let fields = line.split('\t').collect::<Vec<_>>();
        let [
            seed,
            floor,
            prune,
            iid,
            position,
            system,
            ordinal,
            lower,
            upper,
            op,
            bound,
            disposition,
            coverage,
            recency,
        ] = fields.as_slice()
        else {
            panic!("Invalid merge stream row {line:?}")
        };
        let operation = match (*op, *bound) {
            ("put", "-") => Operation::Write(EventOp::Put),
            ("delete", "-") => Operation::Write(EventOp::Delete),
            ("redacted", "-") => Operation::Write(EventOp::Redacted),
            ("erase", "-") => Operation::Erase(None),
            ("inherited", bound) => Operation::Erase(Some(number(bound))),
            _ => panic!("Invalid stream operation {op:?} with bound {bound:?}"),
        };
        let recency = optional_number(recency);
        let disposition = match *disposition {
            "elided" => Disposition::MarkerBelow,
            "masked" => Disposition::Masked,
            "invisible" => Disposition::Invisible,
            "current" => Disposition::Current,
            "historical" => Disposition::RouteAt(recency.unwrap()),
            _ => panic!("Invalid stream disposition {disposition:?}"),
        };
        Self {
            seed: number(seed),
            floor: number(floor),
            prune: optional_number(prune),
            iid: number(iid),
            position: number(position),
            order: (number(system), number(ordinal)),
            valid: Interval::from_micros(number(lower), number(upper)).unwrap(),
            operation,
            expected: (disposition, number(coverage), recency),
        }
    }

    fn observed(
        &self,
        before: &[Self],
        resolver: &mut AdmittedPolygonCalculator,
    ) -> (Disposition, u8, Option<i64>) {
        let header = EventHeader {
            position: Some(EventPosition {
                transaction: TxId(self.position.try_into().unwrap()),
                ordinal: self.order.1,
            }),
            iid: Iid(self.iid.to_be_bytes()),
            system_from: Timestamp(self.order.0),
            commit_position: 0,
            valid_time: self.valid,
            op: match self.operation {
                Operation::Write(op) => op,
                Operation::Erase(_) => EventOp::Erase,
            },
        };
        if let Operation::Erase(bound) = self.operation {
            if bound.is_none() {
                resolver.visit(&header, |_| Ok(())).unwrap();
            }
            let disposition = emission(true, self.position, self.prune, false, None);
            return if disposition == Disposition::MarkerBelow {
                (disposition, 0, None)
            } else {
                (disposition, 0b11_1111, Some(i64::MAX))
            };
        }
        let masked = (emission(false, self.position, self.prune, true, None), 0, None);
        // No event of a merge has a bound, so the rule of the model is stated here. The rows of an entity come newest first.
        let inherited = before.iter().any(|marker| {
            marker.iid == self.iid
                && matches!(marker.operation, Operation::Erase(Some(bound)) if self.position < bound)
        });
        if inherited {
            return masked;
        }
        let Some((coverage, recency)) = resolver
            .visit(&header, |polygon| {
                let mut coverage = 0;
                let mut recency = None::<i64>;
                for (lower, upper, system_to) in polygon.ranges() {
                    if system_cell_closed(lower.0, upper.0, system_to.0, self.floor.max(self.order.0)) {
                        continue;
                    }
                    for point in 0..6 {
                        if lower.0 <= point && point < upper.0 {
                            coverage |= 1 << point;
                        }
                    }
                    let upper = upper.0.min(system_to.0);
                    recency = Some(recency.map_or(upper, |previous| previous.max(upper)));
                }
                Ok((coverage, recency.map(|recency| recency.max(self.order.0))))
            })
            .unwrap()
        else {
            return masked;
        };
        (
            emission(false, self.position, self.prune, false, recency),
            coverage,
            recency,
        )
    }
}

#[test]
fn refinement_checks_merge_stream_dispositions_and_coverage_against_lean() {
    let rows = FIXTURE.lines().map(Row::read).collect::<Vec<_>>();
    assert!(!rows.is_empty());
    for seed in rows.chunk_by(|previous, next| previous.seed == next.seed) {
        let mut resolver = AdmittedPolygonCalculator::new(None, MemoryBudget::new(1 << 20));
        let mut previous = None;
        for (index, row) in seed.iter().enumerate() {
            let key = (row.iid, row.order.0, (0, row.order.1), 0, 0, 0);
            assert!(previous.is_none_or(|previous| precedes(previous, key)));
            previous = Some(key);
            assert_eq!(
                row.observed(&seed[..index], &mut resolver),
                row.expected,
                "seed {}, event {} at {key:?}",
                row.seed,
                index + 1
            );
        }
    }
}

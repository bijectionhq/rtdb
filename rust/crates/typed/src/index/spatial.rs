//! Spatial predicate, location decoding, and cover-key helpers over pure `rtdb-geometry`.

use rtdb_geometry::predicates::{
    self, CoverPredicate, TopologyPredicate,
    prepared::{Preparation, PreparedGeometry},
};
use rtdb_geometry::spatial_index::{candidate_ranges, empty_key, point_key, shape_keys};
use rtdb_geometry::{
    Coords, Geometry, GeometryDeclaration, GeometrySpace, GeometryWork, KeyRange, Size,
};
use rtdb_value::{
    error::{Anomaly, Result},
    index_key::ordered_instant,
    spatial_geometry::SpatialValue,
};

pub const WORK_STEPS: usize = 10_000_000;
pub const WORK_BYTES: usize = 8 << 20;

pub const COVER_RECIPE: &str = rtdb_geometry::spatial_index::ENCODING;
pub const COVERING_GEOMETRY: u8 = 0;
/// This row requires exact evaluation even if a query's cover names no posting for it.
pub const GEOMETRY_RESIDUAL: u8 = 1;

pub fn covering_key(key: i64) -> [u8; 9] {
    let mut encoded = [COVERING_GEOMETRY; 9];
    encoded[1..].copy_from_slice(&ordered_instant(key));
    encoded
}

/// One version's spatial input, as supplied by its row representation.
pub enum SpatialImage<'a> {
    Null,
    Point { lon: f64, lat: f64 },
    Tagged(&'a [u8]),
    Residual,
}

impl SpatialImage<'_> {
    pub(super) fn project(self, mut post: impl FnMut(&[u8], &[u8])) {
        match self {
            Self::Null => {}
            Self::Point { lon, lat } => {
                if !lon.is_finite() || !lat.is_finite() { return; }
                let leaf = rtdb_geometry::cells::leaf_of([lon, lat]);
                let mut payload = [0; 16];
                payload[..8].copy_from_slice(&lon.to_be_bytes());
                payload[8..].copy_from_slice(&lat.to_be_bytes());
                post(&leaf.raw().to_be_bytes(), &payload);
            }
            Self::Tagged(bytes) => {
                let mut work = GeometryWork::with_limits(WORK_STEPS, WORK_BYTES);
                match Location::decode(bytes, &mut work).and_then(|location| location.keys(&mut work)) {
                    Ok(keys) => {
                        for &key in keys.as_slice() { post(&covering_key(key), &[]); }
                    }
                    Err(_) => post(&[GEOMETRY_RESIDUAL], &[]),
                }
            }
            Self::Residual => post(&[GEOMETRY_RESIDUAL], &[]),
        }
    }
}

pub struct Location {
    pub geometry: Geometry,
    position_accuracy: Option<Option<f64>>,
}

pub enum PostingKeys {
    One(i64),
    Cover(Vec<i64>),
}

impl PostingKeys {
    pub fn as_slice(&self) -> &[i64] {
        match self {
            Self::One(key) => std::slice::from_ref(key),
            Self::Cover(keys) => keys,
        }
    }
}

impl Location {
    pub fn is_point_geometry(&self) -> bool {
        self.position_accuracy.is_none()
            && self.geometry.heights.is_none()
            && matches!(&self.geometry.coords, Coords::Point(_))
    }

    pub fn decode(bytes: &[u8], work: &mut GeometryWork) -> Result<Self> {
        let (position_accuracy, wkb) = match SpatialValue::decode(bytes)? {
            SpatialValue::Geometry(wkb) => (None, wkb),
            SpatialValue::Position { point, accuracy } => (Some(accuracy), point),
        };
        let declaration = GeometryDeclaration {
            space: GeometrySpace::wgs84_xy(),
            size: Size::Large,
        };
        let geometry = rtdb_geometry::wkb::decode_with_work(
            wkb,
            &declaration.space,
            &declaration.limits(),
            work,
        )
        .map_err(geometry_error)?;
        if position_accuracy.is_some() && !matches!(&geometry.coords, Coords::Point(_)) {
            return Err(invalid("An observed position requires a nonempty Point"));
        }
        Ok(Self {
            geometry,
            position_accuracy,
        })
    }

    pub fn keys(&self, work: &mut GeometryWork) -> Result<PostingKeys> {
        match &self.geometry.coords {
            Coords::Point(coords) => point_key(coords, self.position_accuracy.unwrap_or(Some(0.0)))
                .map(PostingKeys::One)
                .map_err(|error| invalid(error.to_string())),
            _ if self.geometry.is_empty() => Ok(PostingKeys::One(empty_key())),
            _ => shape_keys(&self.geometry, work)
                .map(PostingKeys::Cover)
                .map_err(geometry_error),
        }
    }
}

#[derive(Clone, Copy, Debug)]
pub enum Predicate {
    All,
    Topology(TopologyPredicate),
    WithinDistance(f64),
    Classification(Classification),
    Nearest {
        radius_m: Option<f64>,
        reported_center: bool,
    },
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Classification {
    Inside,
    Outside,
    Uncertain,
    Unknown,
}

impl Predicate {
    pub fn parse(name: &str, radius_m: Option<f64>, reported_center: bool) -> Result<Self> {
        if radius_m.is_some_and(|radius| !radius.is_finite() || radius < 0.0) {
            return Err(invalid("Radius must be finite and nonnegative"));
        }
        if name != "nearest" && reported_center {
            return Err(invalid("Reported-center ordering requires nearest"));
        }
        if !matches!(name, "nearest" | "within_distance") && radius_m.is_some() {
            return Err(invalid("This predicate does not take a radius"));
        }
        Ok(Self::Topology(match name {
            "all" => return Ok(Self::All),
            "intersects" => TopologyPredicate::Intersects,
            "disjoint" => TopologyPredicate::Disjoint,
            "equals" => TopologyPredicate::Equals,
            "covers" => TopologyPredicate::Covers,
            "covered_by" => TopologyPredicate::CoveredBy,
            "contains" => TopologyPredicate::Contains,
            "within" => TopologyPredicate::Within,
            "touches" => TopologyPredicate::Touches,
            "crosses" => TopologyPredicate::Crosses,
            "overlaps" => TopologyPredicate::Overlaps,
            "within_distance" => {
                return Ok(Self::WithinDistance(
                    radius_m.ok_or_else(|| invalid("Distance requires a radius"))?,
                ));
            }
            "inside" => return Ok(Self::Classification(Classification::Inside)),
            "outside" => return Ok(Self::Classification(Classification::Outside)),
            "uncertain" => return Ok(Self::Classification(Classification::Uncertain)),
            "unknown" => return Ok(Self::Classification(Classification::Unknown)),
            "nearest" => {
                return Ok(Self::Nearest {
                    radius_m,
                    reported_center,
                });
            }
            _ => return Err(invalid("Unknown spatial predicate")),
        }))
    }

    pub fn cover_predicate(self) -> Option<CoverPredicate> {
        Some(match self {
            Self::All
            | Self::Topology(TopologyPredicate::Disjoint)
            | Self::Classification(Classification::Outside | Classification::Unknown)
            | Self::Nearest { radius_m: None, .. } => return None,
            Self::Topology(_) => CoverPredicate::Touches,
            Self::WithinDistance(distance_m)
            | Self::Nearest {
                radius_m: Some(distance_m),
                ..
            } => CoverPredicate::Within { distance_m },
            Self::Classification(Classification::Inside) => CoverPredicate::ClassifyInside,
            Self::Classification(Classification::Uncertain) => CoverPredicate::Classify,
        })
    }

    pub fn prepare_geometry(
        self,
        region: Geometry,
        work: &mut GeometryWork,
        mut account_references: impl FnMut(usize, usize) -> Result<()>,
    ) -> std::result::Result<PreparedGeometry, (Geometry, Anomaly)> {
        let mut prepared = PreparedGeometry::try_new(region, Preparation::Topology, work)
            .map_err(|(region, error)| (region, geometry_error(error)))?;
        let points = matches!(
            self,
            Self::Topology(_) | Self::WithinDistance(_) | Self::Nearest { .. }
        );
        let segments = matches!(
            self,
            Self::WithinDistance(_) | Self::Nearest { .. } | Self::Classification(_)
        );
        let mut reference = 0usize;
        if points {
            reference = prepared.reference_points_bound();
        }
        if segments {
            reference = reference.saturating_add(prepared.reference_segments_bound());
        }
        if let Err(error) = account_references(0, reference) {
            return Err((prepared.into_geometry(), error));
        }
        let before = prepared.retained_bytes();
        if points {
            prepared.prepare_reference_points();
        }
        if segments {
            prepared.prepare_reference_segments();
        }
        if let Err(error) = account_references(reference, prepared.retained_bytes() - before) {
            return Err((prepared.into_geometry(), error));
        }
        Ok(prepared)
    }

    pub fn cover(
        self,
        region: &PreparedGeometry,
        work: &mut GeometryWork,
    ) -> Result<Option<Vec<KeyRange>>> {
        self.cover_predicate()
            .map(|predicate| candidate_ranges(region, predicate, work).map_err(geometry_error))
            .transpose()
    }

    pub fn evaluate(
        self,
        value: &Location,
        region: &Geometry,
        prepared: Option<&PreparedGeometry>,
        work: &mut GeometryWork,
    ) -> Result<Option<Option<f64>>> {
        let distance = |work: &mut GeometryWork| match prepared {
            Some(prepared) => prepared.exact_distance_from(&value.geometry, work),
            None => predicates::distance(&value.geometry, region, work),
        };
        let exact = match self {
            Self::All => return Ok(Some(None)),
            Self::Topology(predicate) => match prepared {
                Some(prepared) => prepared.topology_from(&value.geometry, predicate, work),
                None => predicates::topology(&value.geometry, region, predicate, work),
            },
            Self::WithinDistance(radius_m) => {
                distance(work).map(|distance| distance.is_finite() && distance <= radius_m)
            }
            Self::Classification(expected) => {
                match (&value.geometry.coords, value.position_accuracy) {
                    (Coords::Point(point), Some(accuracy)) => match prepared {
                        Some(prepared) => prepared.classify_exact(*point, accuracy, work),
                        None => predicates::classify(*point, accuracy, region, work),
                    }
                    .map(|actual| {
                        actual
                            == match expected {
                                Classification::Inside => "inside",
                                Classification::Outside => "outside",
                                Classification::Uncertain => "uncertain",
                                Classification::Unknown => "unknown",
                            }
                    }),
                    _ => return Ok(None),
                }
            }
            Self::Nearest {
                radius_m,
                reported_center,
            } => {
                if value.position_accuracy.is_some() && !reported_center {
                    return Ok(None);
                }
                let distance = distance(work).map_err(geometry_error)?;
                return Ok((distance.is_finite()
                    && radius_m.is_none_or(|radius| distance <= radius))
                .then_some(Some(distance)));
            }
        };
        Ok(exact.map_err(geometry_error)?.then_some(None))
    }

    pub fn validate_region(self, region: &Location) -> Result<()> {
        if matches!(self, Self::Nearest { .. })
            && !matches!(region.geometry.coords, Coords::Point(_))
        {
            return Err(invalid("Nearest requires a nonempty Point origin"));
        }
        Ok(())
    }
}

pub fn invalid(message: impl Into<String>) -> Anomaly {
    Anomaly::from_code(crate::errors::INVALID_SPATIAL, message)
}

pub fn work_limit() -> Anomaly {
    Anomaly::from_code(crate::errors::SPATIAL_WORK_LIMIT, "Spatial read or build exceeds its bounded work allowance")
}

pub fn geometry_error(error: rtdb_geometry::GeometryRefusal) -> Anomaly {
    if error.bound.as_ref().is_some_and(|bound| {
        matches!(
            bound.kind,
            rtdb_geometry::TierBound::WorkSteps | rtdb_geometry::TierBound::AllocatedBytes
        )
    }) {
        return Anomaly::from_code(crate::errors::SPATIAL_WORK_LIMIT, error.to_string());
    }
    invalid(error.to_string())
}

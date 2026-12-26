//! UTM and UPS on the WGS84 ellipsoid.
//!
//! UTM is the transverse Mercator projection with Krüger's series to n^6
//! (Karney 2011, the order GeographicLib's `TransverseMercator` and PROJ's
//! exact transverse Mercator use): nanometre accuracy within a zone. UPS is
//! the polar stereographic projection with scale 0.994.
//!
//! The arithmetic is the TypeScript geometry library's and `formats.py`'s,
//! operation for operation and through `libm`, so a projected position has the
//! same bits everywhere.
use std::f64::consts::PI;

use crate::{
    geodesy::{
        ECCENTRICITY_SQUARED,
        SEMI_MAJOR_AXIS_METRES,
        THIRD_FLATTENING,
    },
    Pos,
};

#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod utm_step;

const A: f64 = SEMI_MAJOR_AXIS_METRES;
const DEGREE: f64 = PI / 180.0;
/// UTM central scale.
const UTM_K0: f64 = 0.9996;
/// UPS scale at the pole.
const UPS_K0: f64 = 0.994;
const FALSE_EASTING: f64 = 500_000.0;
const UPS_FALSE_ORIGIN: f64 = 2_000_000.0;

const N: f64 = THIRD_FLATTENING;
const N2: f64 = N * N;
const N3: f64 = N2 * N;
const N4: f64 = N3 * N;
const N5: f64 = N4 * N;
const N6: f64 = N5 * N;
/// The rectifying radius.
const TM_A: f64 = (A / (1.0 + N)) * (1.0 + N2 / 4.0 + N4 / 64.0 + N6 / 256.0);
/// Krüger's forward series: conformal latitude to rectifying coordinates.
const ALPHA: [f64; 6] = [
    N / 2.0 - (2.0 * N2) / 3.0 + (5.0 * N3) / 16.0 + (41.0 * N4) / 180.0 - (127.0 * N5) / 288.0
        + (7891.0 * N6) / 37800.0,
    (13.0 * N2) / 48.0 - (3.0 * N3) / 5.0 + (557.0 * N4) / 1440.0 + (281.0 * N5) / 630.0
        - (1983433.0 * N6) / 1935360.0,
    (61.0 * N3) / 240.0 - (103.0 * N4) / 140.0
        + (15061.0 * N5) / 26880.0
        + (167603.0 * N6) / 181440.0,
    (49561.0 * N4) / 161280.0 - (179.0 * N5) / 168.0 + (6601661.0 * N6) / 7257600.0,
    (34729.0 * N5) / 80640.0 - (3418889.0 * N6) / 1995840.0,
    (212378941.0 * N6) / 319334400.0,
];
/// Krüger's inverse series.
const BETA: [f64; 6] = [
    N / 2.0 - (2.0 * N2) / 3.0 + (37.0 * N3) / 96.0 - N4 / 360.0 - (81.0 * N5) / 512.0
        + (96199.0 * N6) / 604800.0,
    N2 / 48.0 + N3 / 15.0 - (437.0 * N4) / 1440.0 + (46.0 * N5) / 105.0
        - (1118711.0 * N6) / 3870720.0,
    (17.0 * N3) / 480.0 - (37.0 * N4) / 840.0 - (209.0 * N5) / 4480.0 + (5569.0 * N6) / 90720.0,
    (4397.0 * N4) / 161280.0 - (11.0 * N5) / 504.0 - (830251.0 * N6) / 7257600.0,
    (4583.0 * N5) / 161280.0 - (108847.0 * N6) / 3991680.0,
    (20648693.0 * N6) / 638668800.0,
];
/// Conformal to geodetic latitude.
const DELTA: [f64; 6] = [
    2.0 * N - (2.0 * N2) / 3.0 - 2.0 * N3 + (116.0 * N4) / 45.0 + (26.0 * N5) / 45.0
        - (2854.0 * N6) / 675.0,
    (7.0 * N2) / 3.0 - (8.0 * N3) / 5.0 - (227.0 * N4) / 45.0
        + (2704.0 * N5) / 315.0
        + (2323.0 * N6) / 945.0,
    (56.0 * N3) / 15.0 - (136.0 * N4) / 35.0 - (1262.0 * N5) / 105.0 + (73814.0 * N6) / 2835.0,
    (4279.0 * N4) / 630.0 - (332.0 * N5) / 35.0 - (399572.0 * N6) / 14175.0,
    (4174.0 * N5) / 315.0 - (144838.0 * N6) / 6237.0,
    (601676.0 * N6) / 22275.0,
];

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Hemisphere {
    North,
    South,
}

impl Hemisphere {
    fn is_north(self) -> bool { self == Self::North }
}

/// A projected position in metres.
#[derive(Clone, Copy, Debug, PartialEq)]
pub struct Projected {
    pub easting: f64,
    pub northing: f64,
}

fn central_meridian(zone: u8) -> f64 {
    f64::from(utm_step::meridian_degrees(zone))
}

fn false_northing(hemisphere: Hemisphere) -> f64 {
    f64::from(utm_step::false_northing(hemisphere.is_north()))
}

/// WGS84 [longitude, latitude] to UTM in `zone`. The series is accurate
/// within a zone's area of use and nine degrees of its meridian; the caller
/// chooses the zone.
pub fn utm_forward(position: Pos, zone: u8, hemisphere: Hemisphere) -> Projected {
    let [lon, lat] = position;
    let e = (2.0 * N.sqrt()) / (1.0 + N);
    let phi = lat * DEGREE;
    let dl = (lon - central_meridian(zone)) * DEGREE;
    let s = libm::sin(phi);
    let t = libm::sinh(libm::atanh(s) - e * libm::atanh(e * s));
    let xi = libm::atan2(t, libm::cos(dl));
    let eta = libm::atanh(libm::sin(dl) / (1.0 + t * t).sqrt());
    let (mut x, mut y) = (eta, xi);
    for (j, alpha) in ALPHA.iter().enumerate() {
        let k = utm_step::harmonic(j) as f64;
        x += alpha * libm::cos(k * xi) * libm::sinh(k * eta);
        y += alpha * libm::sin(k * xi) * libm::cosh(k * eta);
    }
    Projected {
        easting: FALSE_EASTING + UTM_K0 * TM_A * x,
        northing: false_northing(hemisphere) + UTM_K0 * TM_A * y,
    }
}

/// UTM in `zone` to WGS84 [longitude, latitude]. A position past the zone's
/// edge is not refused.
pub fn utm_inverse(projected: Projected, zone: u8, hemisphere: Hemisphere) -> Pos {
    let xi = (projected.northing - false_northing(hemisphere)) / (UTM_K0 * TM_A);
    let eta = (projected.easting - FALSE_EASTING) / (UTM_K0 * TM_A);
    let (mut xi1, mut eta1) = (xi, eta);
    for (j, beta) in BETA.iter().enumerate() {
        let k = utm_step::harmonic(j) as f64;
        xi1 -= beta * libm::sin(k * xi) * libm::cosh(k * eta);
        eta1 -= beta * libm::cos(k * xi) * libm::sinh(k * eta);
    }
    let chi = libm::asin(libm::sin(xi1) / libm::cosh(eta1));
    let mut phi = chi;
    for (j, delta) in DELTA.iter().enumerate() {
        phi += delta * libm::sin(utm_step::harmonic(j) as f64 * chi);
    }
    let lon = central_meridian(zone) + libm::atan2(libm::sinh(eta1), libm::cos(xi1)) / DEGREE;
    [lon, phi / DEGREE]
}

/// The UPS constant C = sqrt((1 + e)^(1 + e) (1 − e)^(1 − e)) and e.
fn ups_constants() -> (f64, f64) {
    let e = ECCENTRICITY_SQUARED.sqrt();
    (
        (libm::pow(1.0 + e, 1.0 + e) * libm::pow(1.0 - e, 1.0 - e)).sqrt(),
        e,
    )
}

/// WGS84 [longitude, latitude] to UPS; the hemisphere is the latitude's.
pub fn ups_forward(position: Pos) -> Projected {
    let [lon, lat] = position;
    let (c, e) = ups_constants();
    let phi = lat.abs() * DEGREE;
    let s = libm::sin(phi);
    let t = libm::tan(PI / 4.0 - phi / 2.0) / libm::pow((1.0 - e * s) / (1.0 + e * s), e / 2.0);
    let rho = (2.0 * A * UPS_K0 * t) / c;
    let lambda = lon * DEGREE;
    Projected {
        easting: UPS_FALSE_ORIGIN + rho * libm::sin(lambda),
        northing: UPS_FALSE_ORIGIN + f64::from(utm_step::northing_sign(utm_step::is_north(lat.to_bits()))) * rho * libm::cos(lambda),
    }
}

/// UPS in `hemisphere` to WGS84 [longitude, latitude]; the pole is at
/// longitude 0.
pub fn ups_inverse(projected: Projected, hemisphere: Hemisphere) -> Pos {
    let (c, _) = ups_constants();
    let north = hemisphere.is_north();
    let dx = projected.easting - UPS_FALSE_ORIGIN;
    let dy = projected.northing - UPS_FALSE_ORIGIN;
    let rho = libm::hypot(dx, dy);
    let t = (rho * c) / (2.0 * A * UPS_K0);
    let chi = PI / 2.0 - 2.0 * libm::atan(t);
    let e2 = ECCENTRICITY_SQUARED;
    let e4 = e2 * e2;
    let e6 = e4 * e2;
    let e8 = e4 * e4;
    let phi = chi
        + (e2 / 2.0 + (5.0 * e4) / 24.0 + e6 / 12.0 + (13.0 * e8) / 360.0) * libm::sin(2.0 * chi)
        + ((7.0 * e4) / 48.0 + (29.0 * e6) / 240.0 + (811.0 * e8) / 11520.0) * libm::sin(4.0 * chi)
        + ((7.0 * e6) / 120.0 + (81.0 * e8) / 1120.0) * libm::sin(6.0 * chi)
        + ((4279.0 * e8) / 161280.0) * libm::sin(8.0 * chi);
    let lambda = if utm_step::is_pole(rho.to_bits()) {
        0.0
    } else {
        libm::atan2(dx, if north { -dy } else { dy })
    };
    [
        lambda / DEGREE,
        f64::from(utm_step::latitude_sign(north)) * (phi / DEGREE),
    ]
}

#[cfg(test)]
#[path = "utm_tests.rs"]
mod tests;

use super::*;

#[test]
fn polar_comparisons_and_finite_frame_scales_agree_on_binary64_boundaries() {
    for (value, north, pole, scale) in [
        (-0.0, false, true, false),
        (0.0, false, true, false),
        (f64::from_bits(1), true, false, true),
        (-f64::from_bits(1), false, false, false),
        (f64::MAX, true, false, true),
        (f64::INFINITY, true, false, false),
        (f64::NEG_INFINITY, false, false, false),
        (f64::NAN, false, false, false),
        (-f64::NAN, false, false, false),
    ] {
        assert_eq!(utm_step::is_north(value.to_bits()), north);
        assert_eq!(utm_step::is_pole(value.to_bits()), pole);
        assert_eq!(crate::Positive::new(value).is_ok(), scale);
    }
}

fn close(actual: Pos, expected: Pos, tolerance: f64, context: &str) {
    for (a, e) in actual.iter().zip(expected) {
        assert!(
            (a - e).abs() <= tolerance,
            "{context}: {actual:?} {expected:?}"
        );
    }
}

/// Metres that the map examples of others give for a position, digits cut off (one
/// lies on a whole metre, but for the last bits):
/// Paris, Sydney and a position beside each pole.
#[test]
fn positions_project_to_the_metres_of_published_references() {
    let paris = utm_forward([2.3522, 48.8566], 31, Hemisphere::North);
    let sydney = utm_forward([151.2153, -33.8568], 56, Hemisphere::South);
    let north = ups_forward([0.9996456505181999, 88.99999659707431]);
    let south = ups_forward([120.0, -89.5]);
    for (projected, easting, northing) in [
        (paris, 452_482.0, 5_411_717.0),
        (sydney, 334_900.0, 6_252_288.0),
        (north, 2_001_937.0, 1_888_989.0),
        (south, 2_048_075.0, 1_972_243.0),
    ] {
        for (metres, whole) in [(projected.easting, easting), (projected.northing, northing)] {
            assert!((whole - 1e-6..whole + 1.0).contains(&metres), "{metres} {whole}");
        }
    }
}

/// The equator three degrees from a central meridian: the UTM grid's least
/// easting, 166,021.443 m, and the inverse back to the point.
#[test]
fn utm_matches_the_transverse_mercator_reference() {
    let projected = utm_forward([0.0, 0.0], 31, Hemisphere::North);
    assert!(
        (projected.easting - 166_021.443_081).abs() < 1e-3,
        "{projected:?}"
    );
    assert_eq!(projected.northing, 0.0);
    close(
        utm_inverse(projected, 31, Hemisphere::North),
        [0.0, 0.0],
        1e-12,
        "equator",
    );
    // Krüger's series to n^6 holds to nanometres across a zone and
    // beside it: forward and inverse agree far below a millimetre.
    for zone in [1, 17, 31, 32, 60] {
        let lon0 = central_meridian(zone);
        for lat in [-80.0, -45.5, -0.25, 0.0, 33.3, 64.0, 84.0] {
            for offset in [-9.0, -3.0, 0.0, 1.5, 3.0, 9.0] {
                let hemisphere = if lat < 0.0 {
                    Hemisphere::South
                } else {
                    Hemisphere::North
                };
                let position = [lon0 + offset, lat];
                let back = utm_inverse(utm_forward(position, zone, hemisphere), zone, hemisphere);
                close(back, position, 1e-10, &format!("{zone} {position:?}"));
            }
        }
    }
    for lat in [84.0, 87.5, 90.0, -80.5, -89.0, -90.0] {
        for lon in [-180.0, -135.0, -0.5, 0.0, 45.0, 179.0] {
            let hemisphere = if lat > 0.0 {
                Hemisphere::North
            } else {
                Hemisphere::South
            };
            let back = ups_inverse(ups_forward([lon, lat]), hemisphere);
            close([back[1], 0.0], [lat, 0.0], 1e-10, &format!("{lon} {lat}"));
            if lat.abs() < 90.0 {
                let wrapped = if back[0] - lon > 180.0 {
                    back[0] - 360.0
                } else {
                    back[0]
                };
                close([wrapped, 0.0], [lon, 0.0], 1e-9, &format!("{lon} {lat}"));
            }
        }
    }
}

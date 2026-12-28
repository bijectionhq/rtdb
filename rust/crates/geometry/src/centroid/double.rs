//! Numbers of twice the precision of binary64, each the unevaluated sum of two. The moments of opposite sides of a thin
//! strip cancel down to less than one rounding of either, so an edge is weighed in these.
use crate::arcs::Vector;

#[derive(Clone, Copy, Debug, Default)]
pub(super) struct Double {
    high: f64,
    low: f64,
}

/// The terms of the arctangent series that count below a tangent of 1/32: the next is under 2^-130.
const SERIES: u32 = 12;

/// Pi, whose second part is what binary64 loses of it.
const PI: Double = Double { high: core::f64::consts::PI, low: 1.2246467991473532e-16 };

/// Below this the square of a length loses digits to underflow, and in the end all of them.
const SHORT: f64 = 1e-100;
/// 2^600 and 2^-600: a product with either is exact, short of underflow.
const ENLARGED: f64 = f64::from_bits(0x6570_0000_0000_0000);
const REDUCED: f64 = f64::from_bits(0x1a70_0000_0000_0000);

impl Double {
    const ONE: Self = Self { high: 1.0, low: 0.0 };

    /// `high + low`, where `low` is no larger than `high`.
    fn settled(high: f64, low: f64) -> Self {
        let sum = high + low;
        Self { high: sum, low: low - (sum - high) }
    }

    /// The exact sum of two numbers.
    fn sum(a: f64, b: f64) -> Self {
        let sum = a + b;
        let other = sum - a;
        Self { high: sum, low: (a - (sum - other)) + (b - other) }
    }

    /// The exact product of two numbers.
    fn product(a: f64, b: f64) -> Self {
        let product = a * b;
        Self { high: product, low: libm::fma(a, b, -product) }
    }

    pub(super) fn plus(self, other: Self) -> Self {
        let (high, low) = (Self::sum(self.high, other.high), Self::sum(self.low, other.low));
        let sum = Self::settled(high.high, high.low + low.high);
        Self::settled(sum.high, sum.low + low.low)
    }

    fn opposite(self) -> Self {
        Self { high: -self.high, low: -self.low }
    }

    fn minus(self, other: Self) -> Self {
        self.plus(other.opposite())
    }

    fn times(self, other: Self) -> Self {
        let product = Self::product(self.high, other.high);
        Self::settled(product.high, product.low + (self.high * other.low + self.low * other.high))
    }

    /// The product with a power of two.
    fn scaled(self, power: f64) -> Self {
        Self { high: self.high * power, low: self.low * power }
    }

    fn over(self, other: Self) -> Self {
        let first = self.high / other.high;
        let rest = self.minus(other.times(Self { high: first, low: 0.0 }));
        let second = rest.high / other.high;
        let rest = rest.minus(other.times(Self { high: second, low: 0.0 }));
        Self::settled(first, second).plus(Self { high: rest.high / other.high, low: 0.0 })
    }

    /// The square root of a number that is not negative.
    fn root(self) -> Self {
        let root = libm::sqrt(self.high);
        if root == 0.0 {
            return Self::default();
        }
        Self::settled(root, self.minus(Self::product(root, root)).high / (2.0 * root))
    }

    pub(super) fn rounded(self) -> f64 {
        self.high + self.low
    }
}

fn dot(a: [Double; 3], b: [Double; 3]) -> Double {
    let ([x, y, z], [u, v, w]) = (a, b);
    x.times(u).plus(y.times(v)).plus(z.times(w))
}

fn cross(a: Vector, b: Vector) -> [Double; 3] {
    let minor = |x: f64, y: f64, z: f64, w: f64| Double::product(x, y).minus(Double::product(z, w));
    [minor(a[1], b[2], a[2], b[1]), minor(a[2], b[0], a[0], b[2]), minor(a[0], b[1], a[1], b[0])]
}

/// The angle whose sine and cosine are to each other as `sine`, above zero, and `cosine`.
fn angle(sine: Double, cosine: Double) -> Double {
    // Past a quarter turn, what is missing to half a turn is measured: there the length and the cosine cancel, and near half
    // a turn the square of the tangent overflows.
    let obtuse = cosine.high < 0.0;
    let cosine = if obtuse { cosine.opposite() } else { cosine };
    let length = sine.times(sine).plus(cosine.times(cosine)).root();
    // The tangent of half the angle, halved until its series is short.
    let mut tangent = sine.over(length.plus(cosine));
    let mut turns = 2.0;
    while tangent.high > 1.0 / 32.0 {
        tangent = tangent.over(Double::ONE.plus(Double::ONE.plus(tangent.times(tangent)).root()));
        turns *= 2.0;
    }
    let square = tangent.times(tangent);
    let series = (0..=SERIES).rev().fold(Double::default(), |rest, k| {
        let odd = Double { high: f64::from(2 * k + 1), low: 0.0 };
        Double::ONE.over(odd).minus(square.times(rest))
    });
    let angle = tangent.times(series).scaled(turns);
    if obtuse { PI.minus(angle) } else { angle }
}

/// Half the angle between two directions times the unit normal of their plane: what the arc from `a` to `b` adds to the
/// moment of the area on its left. None where the directions are opposite, which fixes no plane.
pub(super) fn arc_moment(a: Vector, b: Vector) -> Option<[Double; 3]> {
    let normal = cross(a, b);
    let longest = normal.iter().fold(0.0_f64, |longest, part| longest.max(part.high.abs()));
    let cosine = dot(a.map(|high| Double { high, low: 0.0 }), b.map(|high| Double { high, low: 0.0 }));
    if longest == 0.0 {
        return (cosine.high >= 0.0).then(Default::default);
    }
    // A normal however short fixes the plane, so its length is taken where the squares are in range.
    let (enlarged, reduced) = if longest < SHORT { (ENLARGED, REDUCED) } else { (1.0, 1.0) };
    let normal = normal.map(|part| part.scaled(enlarged));
    let length = dot(normal, normal).root();
    let share = angle(length.scaled(reduced), cosine).over(length).scaled(0.5);
    Some(normal.map(|part| part.times(share)))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn angles_keep_twice_the_precision_of_binary64() {
        // pi / 4 and pi / 2, and the part of each that binary64 loses.
        for (sine, cosine, high, low) in [
            (1.0, 1.0, std::f64::consts::FRAC_PI_4, 3.061616997868383e-17),
            (1.0, 0.0, std::f64::consts::FRAC_PI_2, 6.123233995736766e-17),
            (1.0, -1.0, 3.0 * std::f64::consts::FRAC_PI_4, 9.184850993605148e-17),
            (1e-155, -1.0, std::f64::consts::PI, 1.2246467991473532e-16),
            (1e-300, -1.0, std::f64::consts::PI, 1.2246467991473532e-16),
        ] {
            let found = angle(Double { high: sine, low: 0.0 }, Double { high: cosine, low: 0.0 });
            let off = found.minus(Double { high, low });
            assert!(off.rounded().abs() < 1e-30, "{found:?}");
        }
    }

    #[test]
    fn an_arc_between_opposite_directions_has_no_moment() {
        assert!(arc_moment([1.0, 0.0, 0.0], [-1.0, 0.0, 0.0]).is_none());
        let same = arc_moment([1.0, 0.0, 0.0], [1.0, 0.0, 0.0]).expect("no arc");
        assert_eq!(same.map(Double::rounded), [0.0; 3]);
    }

    #[test]
    fn an_arc_just_short_of_half_a_turn_has_the_moment_of_its_plane() {
        for height in [1e-20, 1e-99, 1e-101, 1e-155, 1e-167, 1e-300, f64::from_bits(1)] {
            let moment = arc_moment([1.0, 0.0, 0.0], [-1.0, 0.0, height]).expect("a plane").map(Double::rounded);
            assert!(moment[0] == 0.0 && moment[2] == 0.0, "{height}: {moment:?}");
            assert!((moment[1] + std::f64::consts::FRAC_PI_2).abs() < 1e-15, "{height}: {moment:?}");
        }
    }
}

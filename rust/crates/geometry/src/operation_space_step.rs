//! Space restrictions for each class of geometry operator.

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[derive(Clone, Copy)]
pub(super) enum SpaceRule {
    Xy,
    Wgs84Xy,
    Preserve,
    Xyz,
    CartesianXyz,
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (rule is Xy || rule is Wgs84Xy),
))]
pub(super) fn requires_ground(rule: SpaceRule) -> bool {
    matches!(rule, SpaceRule::Xy | SpaceRule::Wgs84Xy)
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (rule is Wgs84Xy ==> wgs84),
))]
pub(super) fn spherical_frame(rule: SpaceRule, wgs84: bool) -> bool {
    !matches!(rule, SpaceRule::Wgs84Xy) || wgs84
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == ((rule is Xyz || rule is CartesianXyz) ==> xyz),
))]
pub(super) fn height_dimension(rule: SpaceRule, xyz: bool) -> bool {
    !matches!(rule, SpaceRule::Xyz | SpaceRule::CartesianXyz) || xyz
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (rule is CartesianXyz ==> cartesian),
))]
pub(super) fn affine_frame(rule: SpaceRule, cartesian: bool) -> bool {
    !matches!(rule, SpaceRule::CartesianXyz) || cartesian
}

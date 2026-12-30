"""Mutations of the interval and position adapters in Value."""

from shell_tests.base import ShellCase


class TemporalAdapterTests(ShellCase):
    def test_typed_bounds_and_versions(self):
        for law, original, mutant in (
            ("certification keeps the exact cutoff and digest",
             "Self::certified(before, certificate_sha256,", "Self::certified(before, [0; 32],"),
            ("cutoff refusal carries the cutoff code",
             "from_code(rtdb_value::errors::TIMED_LOG_CUTOFF,", "from_code(rtdb_value::errors::TIME_OVERFLOW,"),
            ("the default interval spans all representable times",
             "lower: Timestamp::MIN, upper: Timestamp::MAX", "lower: Timestamp::MAX, upper: Timestamp::MAX"),
            ("the default interval spans all representable times",
             "fn default() -> Self { Self::ALL }", "fn default() -> Self { Self { lower: Timestamp(0), ..Self::ALL } }"),
            ("ordered construction receives lower then upper and the range refusal",
             "Self::ordered(lower, upper, reversed_range)", "Self::ordered(upper, lower, reversed_range)"),
            ("range refusal carries the interval code",
             "from_code(crate::errors::INVALID_TEMPORAL_RANGE,", "from_code(crate::errors::TIME_OVERFLOW,"),
            ("microsecond conversion preserves both endpoints",
             "Self::new(Timestamp(lower), Timestamp(upper))", "Self::new(Timestamp(lower), Timestamp(lower))"),
            ("a singleton uses the successor and propagates overflow",
             "Ok(end) => Self::new(at, end)", "Ok(end) => Self::new(at, at)"),
            ("a singleton uses the successor and propagates overflow",
             "Err(_) => Err(crate::epoch_timestamp::no_following_chronon()),", "Err(_) => Ok(Self::ALL),"),
            ("only the inclusive upper endpoint advances",
             "Self::new(lower, inclusive_upper.following_or_last())", "Self::new(lower, inclusive_upper)"),
            ("deserialization takes both endpoints through admission",
             "Self::new(parts.lower, parts.upper)", "Self::new(parts.upper, parts.lower)"),
            ("transaction version sees the original optional transaction",
             "event_order::transaction_version(transaction)", "event_order::transaction_version(None)"),
            ("event origins pass the commit ordinal and source to the encoder",
             "origin_bytes::encode(commit, ordinal, source.0)", "origin_bytes::encode(commit, 0, source.0)"),
        ):
            self.check_rejected_replacements("temporal-adapters", law, original, (mutant,))

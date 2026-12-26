"""Calendar and instant adapters preserve the spelling seen by the scanner."""

from shell_tests.base import ShellCase


class IsoClockShellTests(ShellCase):
    def test_calendar_and_instant_read_the_same_fraction(self):
        for law, original, mutant in (
            ("only a decimal point introduces a fraction and absence means zero",
             "[b'.', digits @ ..] => calendar_step::read_fraction(digits)", "[b',', digits @ ..] => Some(0)"),
            ("only a decimal point introduces a fraction and absence means zero",
             "[] => Some(0),", "[] => Some(1),"),
            ("local clocks preserve the fraction through second validation",
             "calendar_step::clock_nanos(hour, minute, second, u64::from(nanos))",
             "calendar_step::clock_nanos(hour, minute, second, 0)"),
            ("the year loses at most one sign and retains its original first byte",
             "year.bytes().next(), digits.as_bytes()", "digits.bytes().next(), digits.as_bytes()"),
            ("instant clocks validate all three pairs and return the checked second and fraction",
             "pair(s1, s2)?", "pair(s2, s1)?"),
            ("instant clocks validate all three pairs and return the checked second and fraction",
             "iso_step::clock_second(hour, minute, second, nanos)", "iso_step::clock_second(hour, minute, second, 0)"),
        ):
            self.check_rejected_replacements("iso-clocks", law, original, (mutant,))

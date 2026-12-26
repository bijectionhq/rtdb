"""Bindings of physical key components to the ordered number codec."""

from shell_tests.base import ShellCase


class OrderedNumberShellTests(ShellCase):
    def test_components_carry_the_supplied_bytes(self):
        for law, original, mutant in (
            ("the sixteen encoded bytes reach the formatter unchanged",
             "let bytes = fixed::encode(self.0);", "let bytes = fixed::encode(0);"),
            ("the standalone reader hands over every byte and only maps absence to a refusal",
             "shortest::read_either_case(value.as_bytes())", "shortest::read_either_case(value.trim().as_bytes())"),
            ("invalid components keep their complete text and typed refusal",
             'crate::errors::INVALID_KEY, format!("Invalid storage key: {value}")',
             'crate::errors::INVALID_KEY_RANGE, format!("Invalid storage key: {value}")'),
        ):
            self.check_rejected_replacements("ordered-number", law, original, (mutant,))

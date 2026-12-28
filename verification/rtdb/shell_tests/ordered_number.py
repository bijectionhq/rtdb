"""Bindings of physical key components to the ordered number codec."""

from shell_tests.base import ShellCase


class OrderedNumberShellTests(ShellCase):
    def test_physical_object_keys_keep_the_decoded_allocation(self):
        for law, original, mutant in (
            ("physical object names keep the checked UUID bytes and sequence",
             "database_id: Uuid::from_bytes(database), sequence", "database_id: Uuid::from_bytes(database), sequence: 0"),
            ("object names write the exact root, simple database and shortest sequence",
             "lex_hex(self.sequence)", "lex_hex(0)"),
            ("allocation recovery converts only the exact admitted UUID bytes",
             "object_step::producer_allocation(&self.0)?", "object_step::allocation_half(&self.0)"),
            ("allocation recovery converts only the exact admitted UUID bytes",
             "object_step::producer_allocation(&self.0)?", "object_step::producer_allocation(&self.0).unwrap_or_default()"),
            ("history names keep their database and original sequence",
             "space: ObjectSpace::producer(self.database_id)", "space: ObjectSpace::producer(Uuid::nil())"),
            ("producer namespaces use the space made from that same allocation",
             "SpaceId::producer(allocation).into()", "SpaceId::producer(Uuid::nil()).into()"),
            ("producer coordinates pass all sixteen original bytes to the space constructor",
             "coord_step::producer_name(allocation.into_bytes())", "coord_step::producer_name([0; 16])"),
            ("history resolution retains the sequence only for a recovered allocation",
             "name.space.allocation_uuid()?, sequence: name.seq", "name.space.allocation_uuid()?, sequence: 0"),
            ("unresolvable names never become published keys",
             "PhysicalObjectName::from_history_name(name).map(|name| name.to_string())", "Some(String::new())"),
        ):
            self.check_rejected_replacements("ordered-number", law, original, (mutant,))

    def test_components_carry_the_supplied_bytes(self):
        for law, original, mutant in (
            ("standalone identifiers use the exact physical key byte reader",
             "fixed::decode_id(text.as_bytes())?", "fixed::decode_id(text.trim().as_bytes())?"),
            ("the sixteen encoded bytes reach the formatter unchanged",
             "let bytes = fixed::encode(self.0);", "let bytes = fixed::encode(0);"),
            ("the standalone reader hands over every byte and only maps absence to a refusal",
             "shortest::read_either_case(value.as_bytes())", "shortest::read_either_case(value.trim().as_bytes())"),
            ("invalid components keep their complete text and typed refusal",
             'rtdb_value::errors::INVALID_KEY, format!("Invalid storage key: {value}")',
             'rtdb_value::errors::INVALID_KEY_RANGE, format!("Invalid storage key: {value}")'),
        ):
            self.check_rejected_replacements("ordered-number", law, original, (mutant,))

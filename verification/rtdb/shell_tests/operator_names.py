"""Mutations at the boundary between identifier grammar and typed operator requests."""

from shell_tests.base import ShellCase


class OperatorAdmissionTests(ShellCase):
    def test_operator_admission_uses_the_right_grammar_and_refusal(self):
        for law, original, mutant in (
            ("zones preserve exactly the admitted bytes",
             "is_zone_id(value.as_bytes())", "is_zone_id(value.trim().as_bytes())"),
            ("cell admission wraps the original segment or its cell refusal",
             "from_code(rtdb_value::errors::INVALID_CELL_NAME", "from_code(rtdb_value::errors::INVALID_DOMAIN_NAME"),
            ("pool admission uses the complete data pool grammar",
             "bool { valid_data_pool(name) }", "bool { valid_segment(name) }"),
            ("pool admission uses the complete data pool grammar",
             "if !valid_data_pool(name.as_str())", "if !valid_segment(name.as_str())"),
            ("domain admission wraps the original segment or its domain refusal",
             "from_code(rtdb_value::errors::INVALID_DOMAIN_NAME", "from_code(rtdb_value::errors::INVALID_CELL_NAME"),
            ("root admission preserves the full root alphabet",
             "if !valid_root_id(name.as_str())", "if !valid_segment(name.as_str())"),
            ("account admission preserves leading zeroes or returns the account refusal",
             "Ok(Self(account.to_owned()))", "Ok(Self(account.trim_start_matches('0').to_owned()))"),
            ("account conversion forwards the entire input",
             "Self::parse(account.as_str())", "Self::parse(account.trim())"),
            ("revision admission counts the full prefix of the distinct set and keeps exactly that set",
             "revisions.into_iter().collect()", "revisions.into_iter().take(MAX_REVISIONS).collect()"),
            ("revision admission counts the full prefix of the distinct set and keeps exactly that set",
             "take_while(|revision| is_full_commit(revision))", "take_while(|_| true)"),
            ("revision admission counts the full prefix of the distinct set and keeps exactly that set",
             "revision_set_admits(revisions.len(), checked)", "revision_set_admits(checked, checked)"),
            ("membership looks up the complete compiled commit",
             "self.0.contains(revision)", "self.0.iter().any(|build| build.starts_with(revision))"),
            ("revision conversion propagates the result of set admission",
             "Self::new(revisions).ok_or", "Some(Self(revisions)).ok_or"),
        ):
            self.check_rejected_replacements("operator-names", law, original, (mutant,))

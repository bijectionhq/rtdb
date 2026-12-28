"""Bindings between query terms, posting counts and the floating point scorer."""

from shell_tests.base import ShellCase


class TextScoringShellTests(ShellCase):
    def test_literal_terms_use_the_same_slots_as_exact_lookup(self):
        lookup = "exact lookup sorts just the literal slots from the parsed query"
        stream = "the literal stream keeps each original slot and its scoring flag"
        for law, original, mutant in (
            (lookup, "plain_operands(syntax.terms.len(), &syntax.patterns)", "plain_operands(0, &syntax.patterns)"),
            (lookup, "syntax.terms.get(left)", "syntax.terms.get(right)"),
            (stream, "query_step::is_literal(&self.syntax.patterns, *index)", "true"),
            (stream, "(term.as_str(), self.scores_term(index))", "(term.as_str(), self.scores_term(0))"),
        ):
            self.check_rejected_replacements("text-scoring", law, original, (mutant,))

    def test_rank_witnesses_compare_every_distinct_input_strictly(self):
        size = "the actual candidate count caps the prefix before any box is selected"
        split = "all outsiders face the last retained lower bound and every earlier winner supplies the next upper bound"
        outside = "each distinct outsider is strictly below the retained lower bound"
        order = "retained candidates climb in reverse with the previous winning upper bound"
        step = "a successful reverse step carries a tie or installs both coordinates of the winner"
        for law, original, mutant in (
            (size, "retained(prefix, candidates.len())", "retained(prefix, prefix)"),
            (size, "stability_step::boxing(candidates.len(), centers)", "stability_step::boxing(0, centers)"),
            (size, "TextBounds::uniform(center.frequencies.len(), stability_step::every_count())",
             "TextBounds::uniform(center.frequencies.len(), (0, 0))"),
            ("the empty ranking includes the full count range for every term", "vec![all; terms]", "vec![all; 1]"),
            ("the first proving box keeps the selected prefix and the supplied candidates",
             "bounds.proves_order(candidates, prefix)", "bounds.proves_order(candidates, 0)"),
            ("a weight uses the supplied count or zero when no documents are held", "self.idf_counts(frequency)", "self.idf_counts(0)"),
            ("an exact center or all the live box checks decide witness reuse",
             "bounds.average().contains(&now.average())", "true"),
            (split, "rank_partition(candidates, prefix)", "rank_partition(candidates, 0)"),
            (split, "lower > outside", "upper > outside"),
            (split, "every_winner(retained, last, upper,", "every_winner(&[], last, upper,"),
            (split, "every_winner(retained, last, upper,", "every_winner(retained, last, lower,"),
            (outside, "every_outsider(outsiders, |outsider|", "every_outsider(&outsiders[..1], |outsider|"),
            (outside, "lower > outside", "lower >= outside"),
            (order, "low > upper, high", "low >= upper, high"),
            (step, "return false;\n            }\n            Climb::Above(high)", "continue;\n            }\n            Climb::Above(high)"),
            (step, "upper = high;", "upper = initial;"),
            (step, "next = candidate;", "next = last;"),
            (step, "let candidate = &rows[left - 1];", "let candidate = &rows[0];"),
        ):
            self.check_rejected_replacements("text-scoring", law, original, (mutant,))

    def test_exact_frequencies_are_filled_from_the_same_visit(self):
        route = "pattern queries use expanded weights and only fitting exact queries use the stack"
        inline = "inline scoring exposes the active prefix and the same counted document length"
        for rule, original, mutant in (
            (route, "self.score_patterns(terms, visit)", "self.score_exact(visit)"),
            (route, 'document_step::plan(self.query.expanded_idfs.as_ref(), self.query().terms().len())', 'document_step::plan(None, self.query().terms().len())'),
            (route, "self.score_inline(width, visit)", "self.score_inline(0, visit)"),
            (inline, "tally_step::tally(&mut counts, width, query.exact_operand(token));",
             "tally_step::tally(&mut counts, width, None);"),
            (inline, "document_step::active_counts(&counts, width)", "&counts"),
            (inline, "document_step::active_counts(&counts, width), length", "document_step::active_counts(&counts, width), 0"),
        ):
            self.check_rejected_replacements("text-scoring", rule, original, (mutant,))
        law = "exact scoring counts the operand of each visited token and uses the same document length"
        for original, mutant in (
            ("score_step::empty_counts(self.query().terms().len())", "score_step::empty_counts(1)"),
            ("self.query().exact_operand(token)", "Some(0)"),
            ("self.score(&frequencies, length)", "self.score(&frequencies, 0)"),
        ):
            self.check_rejected_replacements("text-scoring", law, original, (mutant,))

    def test_scoring_uses_the_bound_term_and_its_own_weight(self):
        for law, original, mutant in (
            ("the average word selects unit normalization or divides the stored length",
             "super::counts::normalizer(average.map(f64::to_bits))", "super::counts::normalizer(None)"),
            ("the average word selects unit normalization or divides the stored length",
             "B * length / f64::from_bits(bits)", "B * frequency / f64::from_bits(bits)"),
            ("posting weights use the paired scoring flags and the same corpus average",
             "score_step::posting_frequency(scores, frequency)", "score_step::posting_frequency(true, frequency)"),
            ("posting weights use the paired scoring flags and the same corpus average",
             "statistics.frequencies.iter().zip(scoring)", "statistics.frequencies.iter().rev().zip(scoring)"),
            ("the scorer forwards the full frequencies and stored length",
             "self.weights.score(frequencies, length)", "self.weights.score(frequencies, 0)"),
            ("the scorer forwards the query slot and the posting of that slot",
             "self.weights.term_score(term, frequency, length)", "self.weights.term_score(0, frequency, length)"),
            ("raw text uses the bound analyzer and the counted token length",
             "visit_counted_tokens(text, visit).len()", "visit_counted_tokens(text, visit).len() + 1"),
            ("the initial exact slots use the absent weight and their own scoring flags",
             "score_step::initial_weight(query.scores_term(term),", "score_step::initial_weight(true,"),
            ("the initial exact slots use the absent weight and their own scoring flags",
             "score_step::scored_operand(operand), idf.to_bits()", "score_step::scored_operand(operand), absent.to_bits()"),
            ("the initial exact slots use the absent weight and their own scoring flags",
             "weights.into_iter().map(f64::from_bits)", "weights.into_iter().rev().map(f64::from_bits)"),
            ("patterns count each matching token then use its published weight or the absent fallback",
             "score_step::first_match(self.query().scores_token(token))", "score_step::first_match(true)"),
            ("patterns count each matching token then use its published weight or the absent fallback",
             "score_step::expanded_weight(found,", "score_step::expanded_weight(None,"),
            ("expanded terms keep their weight and bound average",
             "contribution(idf, self.average, frequency, length)", "contribution(idf, None, frequency, length)"),
            ("absent terms skip lookup and signed zeros skip the contribution",
             "super::counts::term_index(term, frequency)", "Some(term)"),
            ("absent terms skip lookup and signed zeros skip the contribution",
             "super::counts::nonzero_weight(self.idfs[index].to_bits())", "Some(self.idfs[index].to_bits())"),
        ):
            self.check_rejected_replacements("text-scoring", law, original, (mutant,))

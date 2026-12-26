"""Bindings between query terms, posting counts and the floating point scorer."""

from shell_tests.base import ShellCase


class TextScoringShellTests(ShellCase):
    def test_rank_witnesses_compare_every_distinct_input_strictly(self):
        size = "the actual candidate count caps the prefix before any box is selected"
        order = "all outsiders face the last retained lower bound and every earlier winner supplies the next upper bound"
        for law, original, mutant in (
            (size, "retained(prefix, candidates.len())", "retained(prefix, prefix)"),
            (size, "bounds.proves_order(candidates, prefix)", "bounds.proves_order(candidates, 0)"),
            (order, "for outsider in outsiders {", "for outsider in outsiders.iter().take(1) {"),
            (order, "lower > outside", "lower >= outside"),
            (order, "low > upper, high", "low >= upper, high"),
            (order, "Climb::Unproved => return false,", "Climb::Unproved => continue,"),
            (order, "upper = high;", "upper = lower;"),
            (order, "next = candidate;", "next = last;"),
        ):
            self.check_rejected_replacements("text-scoring", law, original, (mutant,))

    def test_scoring_uses_the_bound_term_and_its_own_weight(self):
        for law, original, mutant in (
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

"""Named Rust witnesses and the source controls their artifacts must bind."""

from dataclasses import dataclass
from hashlib import sha256
import json
import re


@dataclass(frozen=True)
class Case:
    name: str
    package: str
    target: str
    tests: tuple[str, ...] = ()
    features: tuple[str, ...] = ()
    mutation: tuple[str, str, str] | None = None
    failure: str | None = None
    standalone: str | None = None

    def identity(self, revision, system, machine):
        fields = {key: value for key, value in vars(self).items() if key != "standalone" or value is not None}
        recipe = json.dumps(fields, sort_keys=True, separators=(",", ":")).encode()
        return {
            "revision": revision,
            "system": system,
            "machine": machine,
            "case": self.name,
            "package": self.package,
            "target": self.target,
            "recipe_sha256": sha256(recipe).hexdigest(),
        }

    def check(self, test, result):
        if self.failure is not None:
            if (result.returncode != 101 or f"{test} ... FAILED" not in result.stdout
                    or self.failure not in result.stdout or "0 passed; 1 failed" not in result.stdout):
                raise ValueError(f"{self.name}: {test} did not fail at its declared assertion")
        else:
            passed = (f"{test} ... ok" in result.stdout and "1 passed; 0 failed" in result.stdout
                      if test else re.search(r"[1-9][0-9]* passed; 0 failed", result.stdout))
            if result.returncode or not passed:
                raise ValueError(f"{self.name}: the baseline did not pass")


def baseline_and_controls(name, package, target, test, controls, *, features=(), baseline="baseline"):
    yield Case(name + (f"-{baseline}" if baseline else ""), package, target, (test,), features)
    for suffix, file, before, after, failure in controls:
        yield Case(f"{name}-{suffix}", package, target, (test,), features, (file, before, after), failure)


CATALOG = "rust/crates/fold-persisted/src/"
MAINTENANCE = "rust/crates/maintenance/src/"
HISTORICAL = "historical_l1_waits_for_current_file_and_covered_l0_stays_in_source_inventory"
COMPLETE = "four_iid_parts_promote_together_and_garbage_deletion_keeps_watermark_4946"
CLOCK_PREDECESSOR = "(head.basis.position() > 0).then_some(head.system_time.0)"
CLOCK_ASSIGNMENT = f"""                {CLOCK_PREDECESSOR},
                crate::system_time::TimeReq::Observed(now.0),"""
RANK_WITNESS = "rust/crates/text/src/score/weights.rs"
RANK_TEST = "tests::a_rounded_frequency_reversal_still_has_a_conservative_window_bound"
CASES = {case.name: case for case in (
    Case("rust-generated-trace", "rtdb-fold-core", "visibility",
         ("the_production_resolver_agrees_with_the_reference_trace",)),
    *baseline_and_controls(
        "rust-naming-epoch", "rtdb-fold-persisted", "catalogs",
        "reset_relocates_the_compacted_primary_from_a_checkpoint", (
            ("omit-recovered-epoch", CATALOG + "catalog/trie_catalog/naming.rs",
             "if shard.level > 0 {", "if false {",
             'left: {"l01-rc-b01"}'),
        )),
    Case("rust-catalog-baseline", "rtdb-fold-persisted", "catalogs",
         (HISTORICAL, COMPLETE, "a_newer_nascent_sibling_cannot_complete_an_older_group")),
    Case("rust-catalog-forget-pending", "rtdb-fold-persisted", "catalogs", (HISTORICAL,),
         mutation=(CATALOG + "catalog/trie_catalog.rs",
                   "self.l1h_recencies.entry(block).or_default().insert(recency);", ""),
         failure='left: {"l00-rc-b02", "l01-rc-b01"}'),
    Case("rust-catalog-skip-last-bucket", "rtdb-fold-persisted", "catalogs", (COMPLETE,),
         mutation=(CATALOG + "catalog/tiered_publication.rs", "\n        && is_usable(members[3], block)", ""),
         failure='left: {"l02-rc-p0-b00", "l02-rc-p1-b00", "l02-rc-p2-b00"}'),
    *baseline_and_controls(
        "rust-system-time", "rtdb-writer", "lib", "multi::tests::placed_writer_advances_the_replayed_system_time_after_clock_regression", (
            ("no-predecessor", "rust/crates/tx/src/transact/decide.rs", CLOCK_ASSIGNMENT,
             CLOCK_ASSIGNMENT.replace(CLOCK_PREDECESSOR, "None"),
             "the successor's receipt must advance the applied system time"),
        )),
    *baseline_and_controls(
        "rust-merge", "rtdb-maintenance", "lib", "merge::tests::row_heap_matches_flatten_and_sort_without_losing_occurrences", (
            ("choose-later-child", MAINTENANCE + "merge/row_heap.rs", "precedes(right_key, child_key)",
             "precedes(child_key, right_key)", "merge order differs from sorting the input"),
            ("drop-final-row", MAINTENANCE + "merge/row_heap.rs", "if row == page_length {\n        let last",
             "if row.saturating_add(1) >= page_length {\n        let last", "merge did not consume every input occurrence"),
            ("return-first-coordinate", MAINTENANCE + "merge/row_heap.rs", "\n    result\n}", "\n    (result.0, 0)\n}",
             "merge skipped or repeated a row in a stream"),
            ("reverse-iid-bytes", MAINTENANCE + "compact/key.rs", "u128::from_be_bytes", "u128::from_le_bytes",
             "page is not IID ascending and system-position descending"),
        )),
    *baseline_and_controls(
        "rust-same-time", "rtdb-maintenance", "lib", "merge::tests::same_time_compaction_preserves_the_winning_put_or_delete_at_each_valid_time", (
            ("keep-shadowed-fragment", MAINTENANCE + "compact/step.rs", "system_to > event.system_from",
             "system_to >= event.system_from", "resolved same-time fragments overlap"),
            ("drop-visible-start", MAINTENANCE + "compact/step.rs", "system_to > event.system_from",
             "system_to > event.system_from && event.valid_time.lower() != valid_from",
             "same-time resolution changed the winning command"),
        )),
    Case("rust-rank-baseline", "rtdb-text", "weights", (RANK_TEST,), standalone=RANK_WITNESS),
    Case("rust-rank-unpadded", "rtdb-text", "weights", (RANK_TEST,), standalone=RANK_WITNESS,
         mutation=(RANK_WITNESS, " * (1.0 + 16.0 * f64::EPSILON)", ""),
         failure="rounded score exceeds its window bound"),
    Case("rust-azure-blob-baseline", "rtdb-azure", "lib"),
    Case("rust-azure-blocklist-precondition", "rtdb-azure", "lib",
         ("blob_store::tests::azure_open_refuses_missing_container_and_handles_staged_blocklist_and_abort",),
         mutation=("rust/crates/azure/src/blob_store.rs",
                   '&[("if-none-match", "*"), ("content-type", "application/xml")]',
                   '&[("content-type", "application/xml")]'),
         failure="if-none-match"),
)}

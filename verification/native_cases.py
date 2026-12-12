"""Named Cargo witnesses and the source controls their artifacts must bind."""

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

    def identity(self, revision, system, machine):
        recipe = json.dumps(vars(self), sort_keys=True, separators=(",", ":")).encode()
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
S3 = "rust/crates/s3/src/blob_store.rs"
NODE = "rust/crates/session/src/node_runtime/database.rs"
HISTORICAL = "a_checkpoint_preserves_pending_historical_promotion_for_each_block"
COMPLETE = "four_iid_parts_promote_together_and_garbage_deletion_keeps_watermark_4946"
CLOCK_PREDECESSOR = "(head.basis.position() > 0).then_some(head.system_time.0)"
CLOCK_ASSIGNMENT = f"""            {CLOCK_PREDECESSOR},
            crate::system_time::TimeReq::Observed(now.max(receiver_time).0),"""
HISTORY_PROMOTION = """            for (shard, value) in &state.shards {
                let (1, Some(recency), []) = (shard.level, shard.recency, shard.part.as_slice()) else { continue; };
                for (block, trie) in &value.tries {
                    if trie.state == TrieState::Nascent {
                        state.l1h_recencies.entry(*block).or_default().insert(recency);
                    }
                }
            }
"""

CASES = {case.name: case for case in (
    Case("rust-generated-trace", "rtdb-fold-core", "visibility",
         ("the_production_resolver_agrees_with_the_reference_trace",)),
    *baseline_and_controls(
        "rust-naming-epoch", "rtdb-fold-persisted", "catalogs",
        "a_delayed_notice_removes_or_adopts_only_its_named_incarnation", (
            ("old-publication", CATALOG + "partition.rs",
             "tries.iter().filter(|trie| trie.key.level() == 0 || trie.key.epoch() == epoch)", "tries.iter()",
             "a delayed publication from before reset must not be adopted"),
            ("old-removal", CATALOG + "trie_catalog.rs",
             "trie.key == *key && matches!(trie.state, TrieState::Garbage { .. })",
             "matches!(trie.state, TrieState::Garbage { .. })", "a delayed retirement must preserve the replacement"),
        )),
    *baseline_and_controls(
        "rust-s3-object-version", "rtdb-s3", "lib", "tests::retirement_observation_accepts_only_exact_version_ids", (
            ("bypass", S3, ".filter(|v| crate::valid_object_version(v.as_bytes()))", "",
             "retirement observation returned an unusable provider version"),
        )),
    *baseline_and_controls(
        "rust-s3-exact-retirement", "rtdb-s3", "lib",
        "versions::tests::an_exact_version_retires_only_when_the_fresh_inventory_confirms_absence", (
            ("trust-delete-reply", S3, "if self.contains_version(path.as_ref(), &observed.version).await? {",
             "if false {", "a delete reply alone must not settle retirement"),
            ("forget-request-version", S3, ".key(path.as_ref()).version_id(&observed.version)", ".key(path.as_ref())",
             'right: Some("old+/=")'),
            ("accept-partial-inventory", S3, 'Some(true) => {},\n                None => return Err(unavailable("S3 omitted',
             'Some(true) => return Ok(false),\n                None => return Err(unavailable("S3 omitted',
             "an incomplete inventory must not settle retirement"),
            ("trust-version-without-key", S3, "if listed_key == key && listed_version == version {",
             "if listed_version == version {", "pagination must bind the key and version together"),
        ), features=("versioning",)),
    *baseline_and_controls(
        "rust-trie-gc-retry", "rtdb-host", "native", "a_successor_retires_an_old_leaders_trie_only_after_its_query_finishes", (
            ("only-block-signals", NODE, "_ = trie_retry.tick(), if self.options.automatic_gc && region.is_some() => {",
             "_ = trie_retry.tick(), if false => {",
             "the successor must finish the installed retirement after the query releases its hold"),
        ), baseline=""),
    *baseline_and_controls(
        "rust-transaction-catalog-hold", "rtdb-tx", "lib", "resolver::tests::a_transaction_cursor_retains_its_catalog_until_dropped",
        (), baseline=""),
    Case("rust-transaction-cursor-without-hold", "rtdb-tx", "lib",
         ("resolver::tests::a_transaction_cursor_retains_its_catalog_until_dropped",),
         mutation=(CATALOG + "snapshot/snapshot.rs", "        for (table, segment) in segments { next.layered",
                   "        next.catalog_read = None;\n        for (table, segment) in segments { next.layered"),
         failure="the transaction cursor must retain its catalog after resolution"),
    *baseline_and_controls(
        "rust-publication-read", "rtdb-store-remote", "remote_lifetime",
        "publication_versions_come_from_the_acknowledgement_or_verified_existing_bytes", (
            ("control", "rust/crates/unit-store/src/publication.rs", "if meta.size == intent.size && actual_digest == intent.digest",
             "if meta.size == intent.size", "the same read must supply the body and version"),
        )),
    *baseline_and_controls(
        "rust-replay-prefix", "rtdb-host", "native", "startup_selects_a_newer_checkpoint_when_its_initial_replica_prefix_was_trimmed", (
            ("skip-admission", NODE, "let recovered = if self.options.replication.enabled {",
             "let recovered = if false && self.options.replication.enabled {",
             "startup completed before admitting its replica cursor"),
        )),
    Case("rust-catalog-baseline", "rtdb-fold-persisted", "catalogs",
         (HISTORICAL, COMPLETE, "checkpoint_replay_preserves_overlapping_group_publication")),
    Case("rust-catalog-forget-pending", "rtdb-fold-persisted", "catalogs", (HISTORICAL,),
         mutation=(CATALOG + "trie_catalog.rs", HISTORY_PROMOTION, ""),
         failure='left: {"l00-rc-b01", "l01-rc-b00"}'),
    Case("rust-catalog-skip-last-bucket", "rtdb-fold-persisted", "catalogs", (COMPLETE,),
         mutation=(CATALOG + "tiered_publication.rs", "\n        && is_usable(members[3], block)", ""),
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
        "rust-planner", "rtdb-maintenance", "merge", "mixed_trie_depths_preserve_every_row_in_the_requested_partition", (
            ("drop-coarse-page", MAINTENANCE + "merge/planner.rs", "_ => children.push((segment, index)),", "_ => (),",
             "compaction changed row occurrences for partition []"),
            ("skip-recency-branch", MAINTENANCE + "merge/planner.rs",
             "MetadataNode::RecencyBranch(children) => for (_, child) in children { expand(segment, *child, inputs, output); },",
             "MetadataNode::RecencyBranch(_) => (),", "compaction changed row occurrences for partition []"),
            ("skip-job-clip", MAINTENANCE + "merge.rs", "if job.part.len() > task.path.len() { &job.part } else { &task.path }",
             "&task.path", "compaction changed row occurrences for partition [1, 0]"),
        )),
    *baseline_and_controls(
        "rust-same-time", "rtdb-maintenance", "lib", "merge::tests::same_time_compaction_preserves_the_winning_put_or_delete_at_each_valid_time", (
            ("keep-shadowed-fragment", MAINTENANCE + "compact/step.rs", "system_to > event.system_from",
             "system_to >= event.system_from", "resolved same-time fragments overlap"),
            ("drop-visible-start", MAINTENANCE + "compact/step.rs", "system_to > event.system_from",
             "system_to > event.system_from && event.valid_time.lower() != valid_from",
             "same-time resolution changed the winning command"),
        )),
    *baseline_and_controls(
        "rust-compaction-history", "rtdb-maintenance", "merge", "same_time_clipping_and_erase_preserve_the_surrounding_history", (
            ("drop-erase", MAINTENANCE + "merge.rs", "buckets.entry(target).or_default().push(event);",
             "if event.op != EventOp::Erase { buckets.entry(target).or_default().push(event); }",
             "compaction changed the historical point"),
        )),
    Case("rust-azure-blob-baseline", "rtdb-azure", "lib"),
    Case("rust-azure-blocklist-precondition", "rtdb-azure", "lib",
         ("azure_open_refuses_missing_container_and_handles_staged_blocklist_and_abort",),
         mutation=("rust/crates/azure/src/blob_store.rs",
                   '&[("if-none-match", "*"), ("content-type", "application/xml")]',
                   '&[("content-type", "application/xml")]'),
         failure="if-none-match"),
)}

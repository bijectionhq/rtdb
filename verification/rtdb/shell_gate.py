"""Check the thin-shell rules in verification/rtdb/shells/<shell>.json.

Each rule file has a checks array.
Each check lists path globs and named require and forbid regular expressions or a Cargo HTTPS feature law.
Every glob must match a file.
A required expression must match at least one file in the check.
"""

import argparse
import json
from pathlib import Path
import re
import sys
import tempfile
import tomllib
import unittest

from gate import ERRORS, HERE, ROOT

RULES = HERE / "shells"
LOGKEEPER_ROLL = HERE / "dependencies" / "logkeeper-seat-roll.json"
LOGKEEPER_PAGE_SUCCESSORS = HERE / "dependencies" / "logkeeper-page-successors.json"
LOGKEEPER_FRAME_COMMITMENT = HERE / "dependencies" / "logkeeper-frame-commitment.json"
LOGKEEPER_RESTORABLE_FLOOR = HERE / "dependencies" / "logkeeper-restorable-floor.json"
LOGKEEPER_SPLIT_DIGESTS = HERE / "dependencies" / "logkeeper-split-digests.json"
LOGKEEPER_SEGMENT_CONTINUITY = HERE / "dependencies" / "logkeeper-segment-continuity.json"
LOGKEEPER_UNBORN_RETIREMENT = HERE / "dependencies" / "logkeeper-unborn-retirement.json"
STALE_ALLOW = HERE / "selftest-stale.allow"
FROZEN_STALE_CONTROLS = frozenset()


def shell_paths(root, patterns):
    resolved_root = root.resolve()
    files = set()
    for pattern in patterns:
        path = Path(pattern)
        if path.is_absolute() or ".." in path.parts:
            raise ValueError(f"shell path must stay in the repository: {pattern}")
        matched = {path for path in root.glob(pattern) if path.is_file() and path.resolve().is_relative_to(resolved_root)}
        if not matched:
            raise ValueError(f"shell path matched no files: {pattern}")
        files.update(matched)
    return sorted(files)


def cargo_aws_https_failures(root, sources, shell, laws):
    manifests = {path: tomllib.loads(source) for path, source in sources.items()}
    workspaces = {path.parent.resolve(): manifest["workspace"].get("dependencies", {})
                  for path, manifest in manifests.items() if "workspace" in manifest}
    connector_features = {
        "default", "default-https-client", "client-hyper", "tls-rustls", "legacy-client", "rustls",
        "default-client", "legacy-https-client", "legacy-rustls-ring", "rustls-aws-lc",
        "rustls-aws-lc-fips", "rustls-ring", "s2n-tls", "__rustls", "wire-mock",
    }

    def fields(dependency):
        return dependency if isinstance(dependency, dict) else {}

    for path, manifest in manifests.items():
        if workspace_path := manifest.get("package", {}).get("workspace"):
            workspace = workspaces.get((path.parent / workspace_path).resolve(), {})
        else:
            workspace = next((workspaces[parent] for parent in path.resolve().parents if parent in workspaces), {})
        tables = [manifest, *manifest.get("target", {}).values()]
        dependencies = [table.get(key, {}) for table in tables
                        for key in ("dependencies", "dev-dependencies", "build-dependencies")]
        dependencies.append(manifest.get("workspace", {}).get("dependencies", {}))
        aliases = {}
        for table in dependencies:
            for name, dependency in table.items():
                local = fields(dependency)
                inherited = fields(workspace.get(name)) if local.get("workspace") else {}
                package = local.get("package", inherited.get("package", name))
                sdk_defaults = package.startswith("aws-sdk-") or package == "aws-config"
                if sdk_defaults or package in {"aws-smithy-runtime", "aws-smithy-http-client"}:
                    law, forbidden = laws["sdk"], connector_features
                elif package == "logkeeper-net":
                    law, forbidden = laws["logkeeper"], {"default-https"}
                else:
                    continue
                aliases.setdefault(name, {})[law] = forbidden
                defaults = local.get("default-features", inherited.get("default-features", True))
                features = forbidden.intersection(local.get("features", []))
                if features or (sdk_defaults and defaults):
                    yield f"{path.relative_to(root)}: {shell}: forbidden {law} ({name})"
        for entries in manifest.get("features", {}).values():
            for entry in entries:
                alias, _, feature = entry.partition("/")
                for law, forbidden in aliases.get(alias.removesuffix("?"), {}).items():
                    if feature in forbidden:
                        yield f"{path.relative_to(root)}: {shell}: forbidden {law} ({entry})"


def check_shell(root, manifest):
    checks = json.loads(manifest.read_text())["checks"]
    if not checks:
        raise ValueError(f"{manifest.name}: no shell checks")
    failures = []
    for check in checks:
        allowed = {"paths", "require", "forbid", "cargo_aws_https", "note"}
        if not check.get("paths") or check.keys() - allowed:
            raise ValueError(f"{manifest.name}: invalid shell check {check}")
        if not any(check.get(key) for key in ("require", "forbid", "cargo_aws_https")):
            raise ValueError(f"{manifest.name}: shell check has no expressions")
        sources = {path: path.read_text() for path in shell_paths(root, check["paths"])}
        if law := check.get("cargo_aws_https"):
            failures.extend(cargo_aws_https_failures(root, sources, manifest.stem, law))
        for name, expression in check.get("forbid", {}).items():
            regex = re.compile(expression, re.MULTILINE)
            for path, source in sources.items():
                for match in regex.finditer(source):
                    line = source.count("\n", 0, match.start()) + 1
                    failures.append(f"{path.relative_to(root)}:{line}: {manifest.stem}: forbidden {name}")
        for name, expression in check.get("require", {}).items():
            regex = re.compile(expression, re.MULTILINE)
            if not any(regex.search(source) for source in sources.values()):
                failures.append(f"{manifest.stem}: missing {name} in {', '.join(check['paths'])}")
    return failures


VISIBLE_DISPATCH = "at N > 1 a scoped write is refused and every other write reaches its shard writer carrying the admitted caller's visibility (SHARD-v2 §4)"


# SHARD-v2 model laws (V5', V6', V7', V9', V10) bound to the checkers that carry them in the testkit model
# (`rust/crates/writer/src/multi/shard/model`): each row is (law, source text, mutants); every mutant must fail the law.
MODEL_LAWS = (
    ("V5' no owed copy or committed frame at or below a reported version lands after the report",
     'filter(|record| record.step > report.step)',
     ('filter(|record| record.step < report.step)', 'filter(|record| false)')),
    ("V5' a frame at or below the reported version that landed later breaks the report",
     'if at <= report.version {',
     ('if at < report.version {', 'if false {')),
    ("V7' every participant holds exactly one copy at v",
     'let [(copy_at, kind)] = copies[..] else',
     ('let [(copy_at, kind), ..] = copies[..] else', 'let [.., (copy_at, kind)] = copies[..] else')),
    ("V7' every copy is the coordinator's decision: Xact, Refuse, or Void when no Xact is durable",
     'if kind != expected {',
     ('if false {', 'if kind == expected {')),
    ("V7' the coordinator's Xact is the record at v + 1",
     'version(record)? == Version(v.0 + 1)',
     ('version(record)? == v', 'version(record)? == Version(v.0)')),
    ("V7' a participant writes no frame above v before its copy",
     'is_frame(&record.body) && version(record)? > v {',
     ('is_frame(&record.body) && version(record)? >= v {', 'is_frame(&record.body) && false {')),
    ("V7' a grant above v follows the participant's hold acknowledgement",
     'acked.is_none_or(|step| step > granted.step)',
     ('acked.is_none_or(|step| false)', 'acked.is_some_and(|step| step > granted.step)')),
    ("V6' a Place between a and b delays a grant to neither of the other shards",
     'GlobalKind::Place { from, to } => refusal.shard != from && refusal.shard != to,',
     ('GlobalKind::Place { from, to } => false,', 'GlobalKind::Place { from, to } => refusal.shard != from,')),
    ("V6' no grant to a shard a gating global reaches is issued above it before it ended",
     'Some((step, _)) if step <= granted.step => {}',
     ('Some(_) => {}', 'Some((step, _)) if step >= granted.step => {}')),
    ("V6' an erase is applied on a shard before any grant above it to that shard",
     'applied.shard == granted.shard && applied.vg == global.vg && applied.step <= granted.step',
     ('applied.shard == granted.shard && applied.vg == global.vg', 'applied.shard == granted.shard && applied.vg == global.vg && applied.step >= granted.step')),
    ("V6' a global that ended committed is a record of home's stream at its version",
     'matches!(record.body, Body::Global { .. }) && record.version().is_ok_and(|at| at == global.vg)',
     ('matches!(record.body, Body::Global { .. }) && record.version().is_ok_and(|at| at != global.vg)', 'record.version().is_ok_and(|at| at == global.vg)')),
    ("V9' a home epoch grants only after every shard registered it or was failed over",
     'registration.home_epoch == epoch && registration.shard == shard && registration.step <= first',
     ('registration.home_epoch == epoch && registration.shard == shard', 'registration.home_epoch == epoch && registration.shard == shard && registration.step >= first')),
    ("V9' a shard that registered a newer home epoch accepts no grant of an older one",
     'registration.home_epoch > granted.home_epoch && registration.step <= granted.step',
     ('registration.home_epoch > granted.home_epoch', 'registration.home_epoch < granted.home_epoch && registration.step <= granted.step')),
    ("V9' no frame granted under an old epoch lands above the successor's first beacon",
     'if at > beacon {',
     ('if at >= beacon {', 'if false {')),
    ("V9' strict serializability holds in real time across failover",
     'real_time_order(history, "V9\'")',
     ('Ok(())',)),
    ("V9 a frame under an older home epoch is valid only below the successor's first beacon",
     'is_some_and(|beacon| at < beacon)',
     ('is_some_and(|beacon| true)', 'is_some_and(|beacon| at > beacon)')),
    ("V10 a shard's log bytes beside other traffic are the bytes it holds alone",
     'if left != right {',
     ('if false {', 'if left == right {')),
    ("the model's participant fails the coordinator over before it voids a copy (X7)",
     '        self.fail_over(coordinator);\n        let kind = self.xact_outcome(coordinator, v).map_or(CopyOf::Void, copy_of);',
     ('        let kind = self.xact_outcome(coordinator, v).map_or(CopyOf::Void, copy_of);', '        self.fail_over(coordinator);\n        let kind = CopyOf::Void;')),
    ("the model's participant appends no frame above v before its copy (X4)",
     'let held = self.nodes[index].holds.range(..pending.v).next().is_some();',
     ('let held = false;', 'let held = self.nodes[index].holds.range(..pending.v).next().is_none();')),
    ("the model's Mark lists the versions at which a participant owes its copy (V5')",
     'let last = last_grant(home, shard, omit);',
     ('let last = last_grant(home, shard, true);', 'let last = Version(0);')),
    ("the model's reader takes the earliest Mark with w at or above v (V5')",
     'found.iter().position(|(w, ..)| *w >= v) else',
     ('found.iter().position(|(w, ..)| *w > v) else', 'found.iter().rposition(|(w, ..)| *w >= v) else')),
    ("the model's reader counts a shard complete at a frame at or above min(last_grant, v) (V5')",
     'vector.get(&shard).copied().unwrap_or(Version(0)).min(v);',
     ('vector.get(&shard).copied().unwrap_or(Version(0)).max(v);', 'vector.get(&shard).copied().unwrap_or(Version(0));')),
    ("the model's reader needs the shard's own frame at or above the need (V5')",
     'record.version().is_ok_and(|at| at >= need)',
     ('record.version().is_ok_and(|at| at <= need)', 'record.version().is_ok_and(|at| true)')),
    ("the model's shard fences its own database before it releases a grant (V5')",
     'let fence = !self.config.bugs.release_unfenced;',
     ('let fence = false;',)),
    ("the model's coordinator appends its Xact only after the participants' earlier copies (X4)",
     'if node.pending.is_some() || node.holds.range(..open.v).next().is_some() { return; }',
     ('', 'if node.pending.is_some() { return; }')),
    ("the model's participant answers Ready only once every grant below v is durable (X2)",
     'node.pending.as_ref().is_none_or(|pending| pending.v > **v)',
     ('true', 'node.pending.as_ref().is_some_and(|pending| pending.v > **v)')),
    ("the model's replaced coordinator process cannot append its Xact (X7)",
     'if epoch != self.nodes[index].epoch && !self.config.bugs.void_on_timeout { return; }',
     ('', 'if false { return; }')),
    ("the model's sequencer grants nothing while a new home's registration round is open (V9')",
     'home.registry.is_some() && !bugs.grant_before_registered',
     ('false', 'home.registry.is_none() && !bugs.grant_before_registered')),
    ("the model's shard refuses a grant of an older home epoch than it registered (V9')",
     '.registered > epoch)',
     ('.registered < epoch)', '.registered == 0)')),
    ("the model's deposed home grants only within its lease (V9')",
     'if who == Who::Zombie && !bugs.ignore_lease { return Err(Denied::Wait); }',
     ('', 'if false { return Err(Denied::Wait); }')),
    ("the model's sequencer withholds grants from a shard whose hold is unacknowledged (X1)",
     '!bugs.grant_before_ack && shards.iter().any',
     ('false && shards.iter().any', 'bugs.grant_before_ack && shards.iter().any')),
    ("the model's resumed home reads the armed global back from home's installed end (§7 condition 4)",
     'record.version().is_ok_and(|at| at == gate.vg))',
     ('record.version().is_ok_and(|at| at != gate.vg))', 'record.version().is_ok_and(|at| false))')),
    ("the model's resumed home ends a read-back global committed or abandoned by whether it landed (§7 condition 4)",
     'let end = if landed { GlobalEnd::Committed } else { GlobalEnd::Abandoned };',
     ('let end = if landed { GlobalEnd::Abandoned } else { GlobalEnd::Committed };', 'let end = GlobalEnd::Committed;')),
    ("the model's resumed home keeps the gate of a global it did not forget (§7 condition 4)",
     'let gate = self.home.gate.clone()?;',
     ('let gate: Gate = return None;',)),
    ("the model's erase gates a shard until the shard applied it (V6')",
     'GlobalKind::Erase => !(bugs.erase_unblocks_at_append || self.applied.contains(&shard)),',
     ('GlobalKind::Erase => false,', 'GlobalKind::Erase => !bugs.erase_unblocks_at_append,')),
    ("the model's global is appended only after every Xact below it is decided (A20)",
     'node.holds.range(..vg).next().is_none() && node.open.as_ref().is_none_or(|open| open.v > vg)',
     ('true', 'node.holds.range(..vg).next().is_none()')),
    ("the model's Place gates its two shards and no other (V6')",
     '(GlobalKind::Place { from, to }, vec![from, to])',
     ('(GlobalKind::Place { from, to }, (0..shards).map(ShardId).collect())', '(GlobalKind::Place { from, to }, vec![from])')),
    ("the model's grant takes no lease, registry or gate at N = 1",
     'if !n1 {',
     ('if true {', 'if n1 {')),
    ("V7' a frame resolved over a Void copy is not kept",
     'if *shard == frame.shard && version(record)? == frame.on {',
     ('if false {', 'if *shard == frame.shard && version(record)? == frame.version {')),
    ("V9' a frame over a home Xact above home's installed end is voided (condition 5)",
     'if xact_at.is_none_or(|at| at > end) {',
     ('if false {', 'if xact_at.is_none_or(|at| at < end) {')),
    ("the model's frame resolved over a voided Xact is dropped unless the defect keeps it (X7)",
     'self.copy_is_void(shard, v) && !(self.config.bugs.keep_dependent_frame && coordinator == ShardId::HOME)',
     ('false', 'self.copy_is_void(shard, v) && false')),
    ("the model's successor home decides a held Xact from its installed end (§7 condition 5)",
     'let kind = self.xact_outcome(ShardId::HOME, v).map_or(CopyOf::Void, copy_of);\n            self.nodes[index].decided.entry(v).or_insert(kind);',
     ('let kind = CopyOf::Xact;\n            self.nodes[index].decided.entry(v).or_insert(kind);', 'let kind = CopyOf::Void;\n            self.nodes[index].decided.entry(v).or_insert(kind);')),
    ("the model's database refuses an append sent under an epoch it was fenced past (V9)",
     'if self.nodes[index].storage_epoch != storage_epoch && !self.config.bugs.skip_storage_fence { return true; }',
     ('', 'if false { return true; }')),
    ("the model's Place handoff cuts a span strictly inside so the giver keeps its anchor (V3)",
     'let cut = span.cut_point(&mut rng)?;',
     ('let cut = span.start;', 'let cut = span.start.saturating_add(0);')),
)


# Owner-declared error codes a shell law binds by name (passes N and H, D12): each declaration keeps its code text and
# its kind, so a raise site bound through the code's name is as strong as one that spelled the text and category.
# Each row is (shell, law, declaration, mutants); every mutant must fail the law.
OWNER_CODES = (
    ('suspension', 'WRITER_EPOCH_STALE is declared WRITER_EPOCH_STALE with kind Kind::Conflict(ConflictKind::WriterEpochStale)',
     'pub const WRITER_EPOCH_STALE: Code =\n    Code::new(rtdb_value::error::WRITER_EPOCH_STALE, Kind::Conflict(ConflictKind::WriterEpochStale));',
     ('pub const WRITER_EPOCH_STALE: Code =\n    Code::new(rtdb_value::error::WRITER_EPOCH_STALE, Kind::Conflict(ConflictKind::Conflict));', 'pub const WRITER_EPOCH_STALE: Code =\n    Code::new("rtdb/renamed", Kind::Conflict(ConflictKind::WriterEpochStale));')),
    ('write-kinds', 'SHARD_UNSUPPORTED is declared SHARD_UNSUPPORTED with kind Kind::Unsupported',
     'pub const SHARD_UNSUPPORTED: Code = Code::new(crate::multi::shard::SHARD_UNSUPPORTED, Kind::Unsupported(UnsupportedKind::Unsupported));',
     ('pub const SHARD_UNSUPPORTED: Code = Code::new(crate::multi::shard::SHARD_UNSUPPORTED, Kind::Fault(FaultKind::Internal));', 'pub const SHARD_UNSUPPORTED: Code = Code::new("rtdb/renamed", Kind::Unsupported(UnsupportedKind::Unsupported));')),
    ('suspension', 'SUSPENSION_NON_ERASE_RECORD is declared rtdb.multi/suspension-non-erase-record with kind Kind::Fault(FaultKind::NonEraseRecord)',
     'pub const SUSPENSION_NON_ERASE_RECORD: Code =\n    Code::new("rtdb.multi/suspension-non-erase-record", Kind::Fault(FaultKind::NonEraseRecord));',
     ('pub const SUSPENSION_NON_ERASE_RECORD: Code =\n    Code::new("rtdb.multi/suspension-non-erase-record", Kind::Fault(FaultKind::Internal));', 'pub const SUSPENSION_NON_ERASE_RECORD: Code =\n    Code::new("rtdb.multi/suspension-non-erase-record-renamed", Kind::Fault(FaultKind::NonEraseRecord));')),
    ('seal-evidence', 'SUBMIT_UNSEALED is declared rtdb.adapter/submit-unsealed with kind Kind::Fault(FaultKind::Internal)',
     'pub const SUBMIT_UNSEALED: Code = Code::new("rtdb.adapter/submit-unsealed", Kind::Fault(FaultKind::Internal));',
     ('pub const SUBMIT_UNSEALED: Code = Code::new("rtdb.adapter/submit-unsealed", Kind::Unsupported(UnsupportedKind::Unsupported));', 'pub const SUBMIT_UNSEALED: Code = Code::new("rtdb.adapter/submit-unsealed-renamed", Kind::Fault(FaultKind::Internal));')),
    ('placed-erase-receipt', 'ERASURE_DEADLINE_UNKNOWN is declared rtdb.multi/erasure-deadline-unknown with kind Kind::Fault(FaultKind::Internal)',
     'pub const ERASURE_DEADLINE_UNKNOWN: Code =\n    Code::new("rtdb.multi/erasure-deadline-unknown", Kind::Fault(FaultKind::Internal));',
     ('pub const ERASURE_DEADLINE_UNKNOWN: Code =\n    Code::new("rtdb.multi/erasure-deadline-unknown", Kind::Unsupported(UnsupportedKind::Unsupported));', 'pub const ERASURE_DEADLINE_UNKNOWN: Code =\n    Code::new("rtdb.multi/erasure-deadline-unknown-renamed", Kind::Fault(FaultKind::Internal));')),
    ('global-gate', 'TRANSACTION_ORDER is declared rtdb/transaction-order with kind Kind::Fault(FaultKind::Internal)',
     'pub const TRANSACTION_ORDER: Code = Code::new("rtdb/transaction-order", Kind::Fault(FaultKind::Internal));',
     ('pub const TRANSACTION_ORDER: Code = Code::new("rtdb/transaction-order", Kind::Unsupported(UnsupportedKind::Unsupported));', 'pub const TRANSACTION_ORDER: Code = Code::new("rtdb/transaction-order-renamed", Kind::Fault(FaultKind::Internal));')),
    ('frame-commitment', 'PLAIN_COMMITMENT is declared rtdb.log/plain-commitment with kind Kind::Fault(FaultKind::PlainCommitment)',
     'pub const PLAIN_COMMITMENT: Code = Code::new("rtdb.log/plain-commitment", Kind::Fault(FaultKind::PlainCommitment));',
     ('pub const PLAIN_COMMITMENT: Code = Code::new("rtdb.log/plain-commitment", Kind::Fault(FaultKind::Internal));', 'pub const PLAIN_COMMITMENT: Code = Code::new("rtdb.log/plain-commitment-renamed", Kind::Fault(FaultKind::PlainCommitment));')),
    ('write-kinds', 'WINDOW_EXPIRED is declared rtdb/window-expired with kind Kind::Conflict(ConflictKind::Conflict)',
     'pub const WINDOW_EXPIRED: Code = Code::new("rtdb/window-expired", Kind::Conflict(ConflictKind::Conflict));',
     ('pub const WINDOW_EXPIRED: Code = Code::new("rtdb/window-expired", Kind::Fault(FaultKind::Internal));', 'pub const WINDOW_EXPIRED: Code = Code::new("rtdb/window-expired-renamed", Kind::Conflict(ConflictKind::Conflict));')),
    ('window-pending', 'WINDOW_EXPIRED is declared rtdb/window-expired with kind Kind::Conflict(ConflictKind::Conflict)',
     'pub const WINDOW_EXPIRED: Code = Code::new("rtdb/window-expired", Kind::Conflict(ConflictKind::Conflict));',
     ('pub const WINDOW_EXPIRED: Code = Code::new("rtdb/window-expired", Kind::Fault(FaultKind::Internal));', 'pub const WINDOW_EXPIRED: Code = Code::new("rtdb/window-expired-renamed", Kind::Conflict(ConflictKind::Conflict));')),
    ('window-pending', 'INVALID_WINDOW is declared rtdb/invalid-window with kind Kind::Incorrect(IncorrectKind::Invalid)',
     'pub const INVALID_WINDOW: Code = Code::new("rtdb/invalid-window", Kind::Incorrect(IncorrectKind::Invalid));',
     ('pub const INVALID_WINDOW: Code = Code::new("rtdb/invalid-window", Kind::Fault(FaultKind::Internal));', 'pub const INVALID_WINDOW: Code = Code::new("rtdb/invalid-window-renamed", Kind::Incorrect(IncorrectKind::Invalid));')),
    ('window-pending', 'WINDOW_PENDING is declared rtdb/window-pending with kind Kind::Busy(BusyKind::Busy)',
     'pub const WINDOW_PENDING: Code = Code::new("rtdb/window-pending", Kind::Busy(BusyKind::Busy));',
     ('pub const WINDOW_PENDING: Code = Code::new("rtdb/window-pending", Kind::Fault(FaultKind::Internal));', 'pub const WINDOW_PENDING: Code = Code::new("rtdb/window-pending-renamed", Kind::Busy(BusyKind::Busy));')),
    ('timed-global', 'WINDOW_EXPIRED is declared rtdb/window-expired with kind Kind::Conflict(ConflictKind::Conflict)',
     'pub const WINDOW_EXPIRED: Code = Code::new("rtdb/window-expired", Kind::Conflict(ConflictKind::Conflict));',
     ('pub const WINDOW_EXPIRED: Code = Code::new("rtdb/window-expired", Kind::Fault(FaultKind::Internal));', 'pub const WINDOW_EXPIRED: Code = Code::new("rtdb/window-expired-renamed", Kind::Conflict(ConflictKind::Conflict));')),
    ('stream-order', 'STREAM_REGRESSED is declared rtdb/stream-regressed with kind Kind::Fault(FaultKind::Internal)',
     'pub const STREAM_REGRESSED: Code = Code::new("rtdb/stream-regressed", Kind::Fault(FaultKind::Internal));',
     ('pub const STREAM_REGRESSED: Code = Code::new("rtdb/stream-regressed", Kind::Unsupported(UnsupportedKind::Unsupported));', 'pub const STREAM_REGRESSED: Code = Code::new("rtdb/stream-regressed-renamed", Kind::Fault(FaultKind::Internal));')),
    ('placed-row-keys', 'PLACEMENT_LOCALITY is declared PLACEMENT_LOCALITY with kind Kind::Incorrect(IncorrectKind::Invalid)',
     'pub const PLACEMENT_LOCALITY: Code =\n    Code::new(rtdb_value::id::PLACEMENT_LOCALITY, Kind::Incorrect(IncorrectKind::Invalid));',
     ('pub const PLACEMENT_LOCALITY: Code =\n    Code::new(rtdb_value::id::PLACEMENT_LOCALITY, Kind::Fault(FaultKind::Internal));', 'pub const PLACEMENT_LOCALITY: Code =\n    Code::new("rtdb/renamed", Kind::Incorrect(IncorrectKind::Invalid));')),
    ('multiplexed-replay', 'SHARD_FRAME_STALE is declared rtdb/shard-frame-stale with kind Kind::Fault(FaultKind::Internal)',
     'pub const SHARD_FRAME_STALE: Code = Code::new("rtdb/shard-frame-stale", Kind::Fault(FaultKind::Internal));',
     ('pub const SHARD_FRAME_STALE: Code = Code::new("rtdb/shard-frame-stale", Kind::Unsupported(UnsupportedKind::Unsupported));', 'pub const SHARD_FRAME_STALE: Code = Code::new("rtdb/shard-frame-stale-renamed", Kind::Fault(FaultKind::Internal));')),
    ('funded-clock-range', 'UNKNOWN_BASIS is declared rtdb/unknown-basis with kind Kind::Incorrect(IncorrectKind::UnknownBasis)',
     'pub const UNKNOWN_BASIS: Code = Code::new("rtdb/unknown-basis", Kind::Incorrect(IncorrectKind::UnknownBasis));',
     ('pub const UNKNOWN_BASIS: Code = Code::new("rtdb/unknown-basis", Kind::Fault(FaultKind::Internal));', 'pub const UNKNOWN_BASIS: Code = Code::new("rtdb/unknown-basis-renamed", Kind::Incorrect(IncorrectKind::UnknownBasis));')),
    ('cross-fold', 'SHARE_INVALID is declared rtdb.shard/share-invalid with kind Kind::Incorrect(IncorrectKind::Invalid)',
     'pub const SHARE_INVALID: Code = Code::new("rtdb.shard/share-invalid", Kind::Incorrect(IncorrectKind::Invalid));',
     ('pub const SHARE_INVALID: Code = Code::new("rtdb.shard/share-invalid", Kind::Fault(FaultKind::Internal));', 'pub const SHARE_INVALID: Code = Code::new("rtdb.shard/share-invalid-renamed", Kind::Incorrect(IncorrectKind::Invalid));')),
    ('own-wake', 'COPIED_FRAME_AMBIGUOUS is declared rtdb.shard/copied-frame-ambiguous with kind Kind::Incorrect(IncorrectKind::Invalid)',
     'pub const COPIED_FRAME_AMBIGUOUS: Code =\n    Code::new("rtdb.shard/copied-frame-ambiguous", Kind::Incorrect(IncorrectKind::Invalid));',
     ('pub const COPIED_FRAME_AMBIGUOUS: Code =\n    Code::new("rtdb.shard/copied-frame-ambiguous", Kind::Fault(FaultKind::Internal));', 'pub const COPIED_FRAME_AMBIGUOUS: Code =\n    Code::new("rtdb.shard/copied-frame-ambiguous-renamed", Kind::Incorrect(IncorrectKind::Invalid));')),
    ('copied-tail', 'COPIED_FRAME_AMBIGUOUS is declared rtdb.shard/copied-frame-ambiguous with kind Kind::Incorrect(IncorrectKind::Invalid)',
     'pub const COPIED_FRAME_AMBIGUOUS: Code =\n    Code::new("rtdb.shard/copied-frame-ambiguous", Kind::Incorrect(IncorrectKind::Invalid));',
     ('pub const COPIED_FRAME_AMBIGUOUS: Code =\n    Code::new("rtdb.shard/copied-frame-ambiguous", Kind::Fault(FaultKind::Internal));', 'pub const COPIED_FRAME_AMBIGUOUS: Code =\n    Code::new("rtdb.shard/copied-frame-ambiguous-renamed", Kind::Incorrect(IncorrectKind::Invalid));')),
    ('seal-evidence', 'PREDECESSOR_UNSIGNED is declared rtdb/predecessor-unsigned with kind Kind::Fault(FaultKind::Internal)',
     'pub const PREDECESSOR_UNSIGNED: Code = Code::new("rtdb/predecessor-unsigned", Kind::Fault(FaultKind::Internal));',
     ('pub const PREDECESSOR_UNSIGNED: Code = Code::new("rtdb/predecessor-unsigned", Kind::Unsupported(UnsupportedKind::Unsupported));', 'pub const PREDECESSOR_UNSIGNED: Code = Code::new("rtdb/predecessor-unsigned-renamed", Kind::Fault(FaultKind::Internal));')),
    ('fold-subfolds', 'HISTORY_WINDOW is declared rtdb.multi/history-window with kind Kind::Incorrect(IncorrectKind::Invalid)',
     'pub const HISTORY_WINDOW: Code = Code::new("rtdb.multi/history-window", Kind::Incorrect(IncorrectKind::Invalid));',
     ('pub const HISTORY_WINDOW: Code = Code::new("rtdb.multi/history-window", Kind::Fault(FaultKind::Internal));', 'pub const HISTORY_WINDOW: Code = Code::new("rtdb.multi/history-window-renamed", Kind::Incorrect(IncorrectKind::Invalid));')),
    ('terminal-retention', 'DISPOSAL_RETAINED is declared rtdb.multi/disposal-retained with kind Kind::Busy(BusyKind::Busy)',
     'pub const DISPOSAL_RETAINED: Code = Code::new("rtdb.multi/disposal-retained", Kind::Busy(BusyKind::Busy));',
     ('pub const DISPOSAL_RETAINED: Code = Code::new("rtdb.multi/disposal-retained", Kind::Fault(FaultKind::Internal));', 'pub const DISPOSAL_RETAINED: Code = Code::new("rtdb.multi/disposal-retained-renamed", Kind::Busy(BusyKind::Busy));')),
    ('terminal-disposal', 'DISPOSAL_RETAINED is declared rtdb.multi/disposal-retained with kind Kind::Busy(BusyKind::Busy)',
     'pub const DISPOSAL_RETAINED: Code = Code::new("rtdb.multi/disposal-retained", Kind::Busy(BusyKind::Busy));',
     ('pub const DISPOSAL_RETAINED: Code = Code::new("rtdb.multi/disposal-retained", Kind::Fault(FaultKind::Internal));', 'pub const DISPOSAL_RETAINED: Code = Code::new("rtdb.multi/disposal-retained-renamed", Kind::Busy(BusyKind::Busy));')),
    ('terminal-disposal', 'DISPOSED_MARK_LOST is declared rtdb.erasure/disposed-mark-lost with kind Kind::Fault(FaultKind::DisposedMarkLost)',
     'pub const DISPOSED_MARK_LOST: Code = Code::new("rtdb.erasure/disposed-mark-lost", Kind::Fault(FaultKind::DisposedMarkLost));',
     ('pub const DISPOSED_MARK_LOST: Code = Code::new("rtdb.erasure/disposed-mark-lost", Kind::Fault(FaultKind::Internal));', 'pub const DISPOSED_MARK_LOST: Code = Code::new("rtdb.erasure/disposed-mark-lost-renamed", Kind::Fault(FaultKind::DisposedMarkLost));')),
    ('reverse-birth', 'DISPOSED_MARK_LOST is declared rtdb.erasure/disposed-mark-lost with kind Kind::Fault(FaultKind::DisposedMarkLost)',
     'pub const DISPOSED_MARK_LOST: Code = Code::new("rtdb.erasure/disposed-mark-lost", Kind::Fault(FaultKind::DisposedMarkLost));',
     ('pub const DISPOSED_MARK_LOST: Code = Code::new("rtdb.erasure/disposed-mark-lost", Kind::Fault(FaultKind::Internal));', 'pub const DISPOSED_MARK_LOST: Code = Code::new("rtdb.erasure/disposed-mark-lost-renamed", Kind::Fault(FaultKind::DisposedMarkLost));')),
    ('reclaim-wiring', 'DISPOSED_MARK_LOST is declared rtdb.erasure/disposed-mark-lost with kind Kind::Fault(FaultKind::DisposedMarkLost)',
     'pub const DISPOSED_MARK_LOST: Code = Code::new("rtdb.erasure/disposed-mark-lost", Kind::Fault(FaultKind::DisposedMarkLost));',
     ('pub const DISPOSED_MARK_LOST: Code = Code::new("rtdb.erasure/disposed-mark-lost", Kind::Fault(FaultKind::Internal));', 'pub const DISPOSED_MARK_LOST: Code = Code::new("rtdb.erasure/disposed-mark-lost-renamed", Kind::Fault(FaultKind::DisposedMarkLost));')),
    ('page-successors', 'MISSING_OBJECT is declared rtdb.storage/missing-object with kind Kind::NotFound(NotFoundKind::MissingObject)',
     'pub const MISSING_OBJECT: Code = Code::new("rtdb.storage/missing-object", Kind::NotFound(NotFoundKind::MissingObject));',
     ('pub const MISSING_OBJECT: Code = Code::new("rtdb.storage/missing-object", Kind::Fault(FaultKind::Internal));', 'pub const MISSING_OBJECT: Code = Code::new("rtdb.storage/missing-object-renamed", Kind::NotFound(NotFoundKind::MissingObject));')),
    ('page-successors', 'UNIT_UNREADABLE is declared rtdb/unit-unreadable with kind Kind::Fault(FaultKind::KeyLost)',
     'pub const UNIT_UNREADABLE: Code = Code::new("rtdb/unit-unreadable", Kind::Fault(FaultKind::KeyLost));',
     ('pub const UNIT_UNREADABLE: Code = Code::new("rtdb/unit-unreadable", Kind::Fault(FaultKind::Internal));', 'pub const UNIT_UNREADABLE: Code = Code::new("rtdb/unit-unreadable-renamed", Kind::Fault(FaultKind::KeyLost));')),
    ('page-successors', 'UNIT_KEY_MISSING is declared rtdb/unit-key-missing with kind Kind::Unavailable(UnavailableKind::KeyMissing)',
     'pub const UNIT_KEY_MISSING: Code = Code::new("rtdb/unit-key-missing", Kind::Unavailable(UnavailableKind::KeyMissing));',
     ('pub const UNIT_KEY_MISSING: Code = Code::new("rtdb/unit-key-missing", Kind::Unavailable(UnavailableKind::Unavailable));', 'pub const UNIT_KEY_MISSING: Code = Code::new("rtdb/unit-key-missing-renamed", Kind::Unavailable(UnavailableKind::KeyMissing));')),
    ('fork-discard-fence', 'NOT_ENDED is declared NOT_ENDED with kind Kind::Incorrect(IncorrectKind::NotEnded)',
     'pub const NOT_ENDED: Code = Code::new(crate::ended::NOT_ENDED, Kind::Incorrect(IncorrectKind::NotEnded));',
     ('pub const NOT_ENDED: Code = Code::new(crate::ended::NOT_ENDED, Kind::Incorrect(IncorrectKind::Invalid));', 'pub const NOT_ENDED: Code = Code::new("rtdb/renamed", Kind::Incorrect(IncorrectKind::NotEnded));')),
    ('collector', 'COLLECTION_DATABASE is declared rtdb/collection-database with kind Kind::Fault(FaultKind::Internal)',
     'pub const COLLECTION_DATABASE: Code = Code::new("rtdb/collection-database", Kind::Fault(FaultKind::Internal));',
     ('pub const COLLECTION_DATABASE: Code = Code::new("rtdb/collection-database", Kind::Unsupported(UnsupportedKind::Unsupported));', 'pub const COLLECTION_DATABASE: Code = Code::new("rtdb/collection-database-renamed", Kind::Fault(FaultKind::Internal));')),
    ('predicate-erasure', 'INVALID_TYPED_RANGE is declared INVALID_TYPED_RANGE with kind Kind::Incorrect(IncorrectKind::Invalid)',
     'pub const INVALID_TYPED_RANGE: Code = Code::new(crate::id::INVALID_TYPED_RANGE, Kind::Incorrect(IncorrectKind::Invalid));',
     ('pub const INVALID_TYPED_RANGE: Code = Code::new(crate::id::INVALID_TYPED_RANGE, Kind::Fault(FaultKind::Internal));', 'pub const INVALID_TYPED_RANGE: Code = Code::new("rtdb/renamed", Kind::Incorrect(IncorrectKind::Invalid));')),
    ('terminal-successor', 'FORK_PARENT_CONFLICT is declared rtdb/fork-parent-conflict with kind Kind::Fault(FaultKind::Internal)',
     'pub const FORK_PARENT_CONFLICT: Code = Code::new("rtdb/fork-parent-conflict", Kind::Fault(FaultKind::Internal));',
     ('pub const FORK_PARENT_CONFLICT: Code = Code::new("rtdb/fork-parent-conflict", Kind::Unsupported(UnsupportedKind::Unsupported));', 'pub const FORK_PARENT_CONFLICT: Code = Code::new("rtdb/fork-parent-conflict-renamed", Kind::Fault(FaultKind::Internal));')),
    ('reverse-birth', 'LINEAGE_CYCLE is declared rtdb/lineage-cycle with kind Kind::Fault(FaultKind::Internal)',
     'pub const LINEAGE_CYCLE: Code = Code::new("rtdb/lineage-cycle", Kind::Fault(FaultKind::Internal));',
     ('pub const LINEAGE_CYCLE: Code = Code::new("rtdb/lineage-cycle", Kind::Unsupported(UnsupportedKind::Unsupported));', 'pub const LINEAGE_CYCLE: Code = Code::new("rtdb/lineage-cycle-renamed", Kind::Fault(FaultKind::Internal));')),
    ('frame-commitment', 'PLAIN_COMMITMENT is declared rtdb.log/plain-commitment with kind Kind::Fault(FaultKind::PlainCommitment)',
     'pub const PLAIN_COMMITMENT: Code = Code::new("rtdb.log/plain-commitment", Kind::Fault(FaultKind::PlainCommitment));',
     ('pub const PLAIN_COMMITMENT: Code = Code::new("rtdb.log/plain-commitment", Kind::Fault(FaultKind::Internal));', 'pub const PLAIN_COMMITMENT: Code = Code::new("rtdb.log/plain-commitment-renamed", Kind::Fault(FaultKind::PlainCommitment));')),
    ('frame-commitment', 'RANDOMNESS is declared rtdb.crypt/randomness with kind Kind::Fault(FaultKind::Internal)',
     'pub const RANDOMNESS: Code = Code::new("rtdb.crypt/randomness", Kind::Fault(FaultKind::Internal));',
     ('pub const RANDOMNESS: Code = Code::new("rtdb.crypt/randomness", Kind::Unsupported(UnsupportedKind::Unsupported));', 'pub const RANDOMNESS: Code = Code::new("rtdb.crypt/randomness-renamed", Kind::Fault(FaultKind::Internal));')),
    ('page-successors', 'SUCCESSOR_MOVED is declared rtdb.storage/successor-moved with kind Kind::Conflict(ConflictKind::SuccessorMoved)',
     'pub const SUCCESSOR_MOVED: Code = Code::new("rtdb.storage/successor-moved", Kind::Conflict(ConflictKind::SuccessorMoved));',
     ('pub const SUCCESSOR_MOVED: Code = Code::new("rtdb.storage/successor-moved", Kind::Conflict(ConflictKind::Conflict));', 'pub const SUCCESSOR_MOVED: Code = Code::new("rtdb.storage/successor-moved-renamed", Kind::Conflict(ConflictKind::SuccessorMoved));')),
    ('shard-placement', 'ABSENT_SNAPSHOT is declared rtdb.history/absent-snapshot with kind Kind::Incorrect(IncorrectKind::Invalid)',
     'pub const ABSENT_SNAPSHOT: Code = Code::new("rtdb.history/absent-snapshot", Kind::Incorrect(IncorrectKind::Invalid));',
     ('pub const ABSENT_SNAPSHOT: Code = Code::new("rtdb.history/absent-snapshot", Kind::Fault(FaultKind::Internal));', 'pub const ABSENT_SNAPSHOT: Code = Code::new("rtdb.history/absent-snapshot-renamed", Kind::Incorrect(IncorrectKind::Invalid));')),
    ('disposal-tombstone', 'PLANNED_ENDED is declared rtdb.multi/planned-ended with kind Kind::Conflict(ConflictKind::Conflict)',
     'pub const PLANNED_ENDED: Code = Code::new("rtdb.multi/planned-ended", Kind::Conflict(ConflictKind::Conflict));',
     ('pub const PLANNED_ENDED: Code = Code::new("rtdb.multi/planned-ended", Kind::Fault(FaultKind::Internal));', 'pub const PLANNED_ENDED: Code = Code::new("rtdb.multi/planned-ended-renamed", Kind::Conflict(ConflictKind::Conflict));')),
    ('fork-filter-opening', 'FORK_RANGE is declared rtdb/fork-range with kind Kind::Incorrect(IncorrectKind::Invalid)',
     'pub const FORK_RANGE: Code = Code::new("rtdb/fork-range", Kind::Incorrect(IncorrectKind::Invalid));',
     ('pub const FORK_RANGE: Code = Code::new("rtdb/fork-range", Kind::Fault(FaultKind::Internal));', 'pub const FORK_RANGE: Code = Code::new("rtdb/fork-range-renamed", Kind::Incorrect(IncorrectKind::Invalid));')),
    ('inherited-restore', 'RESTORE_SCOPE is declared rtdb.multi/restore-scope with kind Kind::Fault(FaultKind::Internal)',
     'pub const RESTORE_SCOPE: Code = Code::new("rtdb.multi/restore-scope", Kind::Fault(FaultKind::Internal));',
     ('pub const RESTORE_SCOPE: Code = Code::new("rtdb.multi/restore-scope", Kind::Unsupported(UnsupportedKind::Unsupported));', 'pub const RESTORE_SCOPE: Code = Code::new("rtdb.multi/restore-scope-renamed", Kind::Fault(FaultKind::Internal));')),
    ('placed-erase-receipt', 'UNKNOWN_ERASURE is declared rtdb.adapter/unknown-erasure with kind Kind::NotFound(NotFoundKind::NotFound)',
     'pub const UNKNOWN_ERASURE: Code = Code::new("rtdb.adapter/unknown-erasure", Kind::NotFound(NotFoundKind::NotFound));',
     ('pub const UNKNOWN_ERASURE: Code = Code::new("rtdb.adapter/unknown-erasure", Kind::Fault(FaultKind::Internal));', 'pub const UNKNOWN_ERASURE: Code = Code::new("rtdb.adapter/unknown-erasure-renamed", Kind::NotFound(NotFoundKind::NotFound));')),
    ('predicate-erasure', 'UNWITNESSED is declared rtdb.clock/unwitnessed with kind Kind::Unavailable(UnavailableKind::Unavailable)',
     'pub const UNWITNESSED: Code = Code::new("rtdb.clock/unwitnessed", Kind::Unavailable(UnavailableKind::Unavailable));',
     ('pub const UNWITNESSED: Code = Code::new("rtdb.clock/unwitnessed", Kind::Fault(FaultKind::Internal));', 'pub const UNWITNESSED: Code = Code::new("rtdb.clock/unwitnessed-renamed", Kind::Unavailable(UnavailableKind::Unavailable));')),
    ('predicate-erasure', 'ERASED_SINCE_BASIS is declared ERASED_SINCE_BASIS with kind Kind::Busy(BusyKind::Busy)',
     'pub const ERASED_SINCE_BASIS: Code = Code::new(crate::erasure::ERASED_SINCE_BASIS, Kind::Busy(BusyKind::Busy));',
     ('pub const ERASED_SINCE_BASIS: Code = Code::new(crate::erasure::ERASED_SINCE_BASIS, Kind::Fault(FaultKind::Internal));', 'pub const ERASED_SINCE_BASIS: Code = Code::new("rtdb/renamed", Kind::Busy(BusyKind::Busy));')),
    ('suspension', 'SUSPENDED is declared SUSPENDED with kind Kind::Conflict(ConflictKind::Suspended)',
     'pub const SUSPENDED: Code = Code::new(rtdb_value::error::SUSPENDED, Kind::Conflict(ConflictKind::Suspended));',
     ('pub const SUSPENDED: Code = Code::new(rtdb_value::error::SUSPENDED, Kind::Conflict(ConflictKind::Conflict));', 'pub const SUSPENDED: Code = Code::new("rtdb/renamed", Kind::Conflict(ConflictKind::Suspended));')),
    ('terminal-split', 'SPLIT_CHILD_WRONG_CUT is declared rtdb.multi/split-child-wrong-cut with kind Kind::Conflict(ConflictKind::Conflict)',
     'pub const SPLIT_CHILD_WRONG_CUT: Code = Code::new("rtdb.multi/split-child-wrong-cut", Kind::Conflict(ConflictKind::Conflict));',
     ('pub const SPLIT_CHILD_WRONG_CUT: Code = Code::new("rtdb.multi/split-child-wrong-cut", Kind::Fault(FaultKind::Internal));', 'pub const SPLIT_CHILD_WRONG_CUT: Code = Code::new("rtdb.multi/split-child-wrong-cut-renamed", Kind::Conflict(ConflictKind::Conflict));')),
    ('terminal-split', 'SPLIT_CHILD_WRONG_FILTER is declared rtdb.multi/split-child-wrong-filter with kind Kind::Conflict(ConflictKind::Conflict)',
     'pub const SPLIT_CHILD_WRONG_FILTER: Code = Code::new("rtdb.multi/split-child-wrong-filter", Kind::Conflict(ConflictKind::Conflict));',
     ('pub const SPLIT_CHILD_WRONG_FILTER: Code = Code::new("rtdb.multi/split-child-wrong-filter", Kind::Fault(FaultKind::Internal));', 'pub const SPLIT_CHILD_WRONG_FILTER: Code = Code::new("rtdb.multi/split-child-wrong-filter-renamed", Kind::Conflict(ConflictKind::Conflict));')),
    ('terminal-successor', 'DATABASE_NOT_HELD is declared rtdb.node/database-not-held with kind Kind::Route(RouteRefusal::NotHere { redirect: None })',
     'pub const DATABASE_NOT_HELD: Code = Code::new("rtdb.node/database-not-held", Kind::Route(RouteRefusal::NotHere { redirect: None }));',
     ('pub const DATABASE_NOT_HELD: Code = Code::new("rtdb.node/database-not-held", Kind::Unavailable(UnavailableKind::Unavailable));', 'pub const DATABASE_NOT_HELD: Code = Code::new("rtdb.node/database-not-held-renamed", Kind::Route(RouteRefusal::NotHere { redirect: None }));')),
    ('terminal-successor', 'TERMINAL_SUCCESSOR_UNRECORDED is declared rtdb.multi/terminal-successor-unrecorded with kind Kind::Unavailable(UnavailableKind::Unavailable)',
     'pub const TERMINAL_SUCCESSOR_UNRECORDED: Code = Code::new("rtdb.multi/terminal-successor-unrecorded", Kind::Unavailable(UnavailableKind::Unavailable));',
     ('pub const TERMINAL_SUCCESSOR_UNRECORDED: Code = Code::new("rtdb.multi/terminal-successor-unrecorded", Kind::Fault(FaultKind::Internal));', 'pub const TERMINAL_SUCCESSOR_UNRECORDED: Code = Code::new("rtdb.multi/terminal-successor-unrecorded-renamed", Kind::Unavailable(UnavailableKind::Unavailable));')),
)


class ShellTests(unittest.TestCase):
    logkeeper_root = None

    @classmethod
    def setUpClass(cls):
        cls.allowed_stale = {}
        cls.seen_stale = set()
        try:
            lines = STALE_ALLOW.read_text().splitlines()
        except FileNotFoundError:
            return
        for number, line in enumerate(lines, start=1):
            control, _, reason = line.partition("\t")
            if control not in FROZEN_STALE_CONTROLS or not reason.strip() or control in cls.allowed_stale:
                raise ValueError(f"{STALE_ALLOW.name}:{number}: invalid stale control {control!r}")
            cls.allowed_stale[control] = reason

    @classmethod
    def tearDownClass(cls):
        unused = cls.allowed_stale.keys() - cls.seen_stale
        if unused:
            raise AssertionError(f"Remove controls that are no longer stale from {STALE_ALLOW.name}: {', '.join(sorted(unused))}")

    def stale_control(self, control_id, message):
        if control_id not in self.allowed_stale:
            self.fail(message)
        self.seen_stale.add(control_id)
        reason = self.allowed_stale[control_id]
        print(f"Listed stale mutation {control_id}: {reason}", file=sys.stderr)
        self.skipTest(reason)

    def check_rejected_replacements(self, shell, law, original, replacements, *, source_root=ROOT, manifest=None,
                                    control_id=None, occurrences=1):
        manifest = manifest or RULES / f"{shell}.json"
        check = next((check for check in json.loads(manifest.read_text())["checks"]
                      if law in check.get("require", {})), None)
        if check is None:
            self.stale_control(control_id, f"{shell}: no bound law {law!r}")
        paths = check["paths"]
        sources = {path.relative_to(source_root): path.read_text() for path in shell_paths(source_root, paths)}
        matches = [relative for relative, source in sources.items() if original in source]
        if not matches:
            self.stale_control(control_id, f"{shell}: {law}: mutation source is absent: {original!r}")
        self.assertEqual(len(matches), 1, (law, original))
        relative, = matches
        self.assertEqual(sources[relative].count(original), occurrences, (law, original))
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            driver = root / relative
            for path, source in sources.items():
                target = root / path
                target.parent.mkdir(parents=True, exist_ok=True)
                target.write_text(source)
            manifest = root / f"{shell}.json"
            manifest.write_text(json.dumps({"checks": [{"paths": paths, "require": {law: check["require"][law]}}]}))
            self.assertEqual(check_shell(root, manifest), [])
            for replacement in replacements:
                with self.subTest(replacement=replacement):
                    driver.write_text(sources[relative].replace(original, replacement, occurrences))
                    self.assertEqual(check_shell(root, manifest), [f"{shell}: missing {law} in {', '.join(paths)}"])

    def check_forbidden_replacements(self, shell, law, original, replacements, *, source_root=ROOT, manifest=None):
        manifest = manifest or RULES / f"{shell}.json"
        check = next((check for check in json.loads(manifest.read_text())["checks"]
                      if law in check.get("forbid", {})), None)
        self.assertIsNotNone(check, f"{shell}: no bound forbid law {law!r}")
        paths = check["paths"]
        sources = {path.relative_to(source_root): path.read_text() for path in shell_paths(source_root, paths)}
        matches = [relative for relative, source in sources.items() if original in source]
        self.assertEqual(len(matches), 1, (law, original))
        relative, = matches
        self.assertEqual(sources[relative].count(original), 1, (law, original))
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            driver = root / relative
            for path, source in sources.items():
                target = root / path
                target.parent.mkdir(parents=True, exist_ok=True)
                target.write_text(source)
            trial = root / f"{shell}.json"
            trial.write_text(json.dumps({"checks": [{"paths": paths, "forbid": {law: check["forbid"][law]}}]}))
            self.assertEqual(check_shell(root, trial), [])
            for replacement in replacements:
                with self.subTest(replacement=replacement):
                    driver.write_text(sources[relative].replace(original, replacement, 1))
                    failures = check_shell(root, trial)
                    self.assertTrue(failures, (law, replacement))
                    self.assertIn(f"{shell}: forbidden {law}", failures[0])

    def test_a_remote_register_is_a_finite_lease(self):
        shell = "home-mark"
        self.check_rejected_replacements(
            shell, "home answers a registration a finite lease of ATTACH_TTL, in process and over the wire (SHARD-v2 §3)",
            "Registration { id, ttl: ATTACH_TTL }", ("Registration { id, ttl: Duration::MAX }", "Registration { id, ttl: LEASE }"))
        self.check_forbidden_replacements(
            shell, "a remote Register is never answered an unbounded ttl: Duration::MAX is only the default port's, which writes no Mark (SHARD-v2 §3)",
            "Registration { id, ttl: ATTACH_TTL }", ("Registration { id, ttl: Duration::MAX }",))

    def test_captured_family_mask_only_advances_across_committed_ledger_entries(self):
        shell = "captured-erasure"
        for law, original, mutant in (
            ("masking reads reject both a prepared suffix and a missing marked entry",
             "positions.truncate(positions.partition_point(|position| *position <= through));", ""),
            ("masking reads reject both a prepared suffix and a missing marked entry",
             "if positions.last() != Some(&through) {", "if false {"),
            ("both fresh capture and remasking use the marked ledger prefix",
             "Some(mark) => listed_through(store, domain, *db, *mark).await?,",
             "Some(_) => listed(store, domain, *db).await?,"),
            ("both fresh capture and remasking use the marked ledger prefix",
             "for position in listed_through(store, domain, db, mark).await?.into_iter()",
             "for position in listed(store, domain, db).await?.into_iter()"),
            ("an older refresh cannot replace a newer cached ledger prefix",
             "read.retain(|db, (newest, _)| cache.ledgers.get(db).is_none_or(|(current, _)| *newest > *current));",
             ""),
        ):
            self.check_rejected_replacements(shell, law, original, (mutant,))

    def test_aws_and_logkeeper_default_https_features_are_forbidden_in_every_manifest(self):
        manifest = RULES / "aws-sdk-https.json"
        sdk = "an AWS SDK default HTTPS connector"
        logkeeper = "the Logkeeper default-https feature"
        workspace = (
            '[workspace.dependencies]\n'
            'aws-sdk-s3 = { version = "1", default-features = false }\n'
            'keeper-wire = { package = "logkeeper-net", version = "1", default-features = false }\n'
        )
        for path, source, law in (
            ("Cargo.toml", workspace.replace('false }', 'false, features = ["default-https-client"] }', 1), sdk),
            ("rust/crates/s3/Cargo.toml", '[dependencies]\naws-sdk-s3 = { workspace = true, features = ["default-https-client"] }\n', sdk),
            ("rust/crates/s3/Cargo.toml", '[dependencies]\naliased = { package = "aws-sdk-s3", version = "1" }\n', sdk),
            ("rust/crates/s3/Cargo.toml", '[dependencies]\naliased = { package = "aws-config", version = "1", default-features = false }\n'
             '[features]\nhttps = ["aliased?/client-hyper"]\n', sdk),
            ("rust/crates/outbound/Cargo.toml", '[package]\nname = "rtdb-outbound"\n'
             '[dependencies]\naws-sdk-s3 = { workspace = true, features = ["legacy-https-client"] }\n', sdk),
            ("bench/probe/Cargo.toml", '[target.\'cfg(unix)\'.build-dependencies]\naws-sdk-s3 = "1"\n', sdk),
            ("Cargo.toml", workspace.replace('package = "logkeeper-net", version = "1", default-features = false',
             'package = "logkeeper-net", version = "1", default-features = false, features = ["default-https"]'), logkeeper),
            ("rust/crates/log/Cargo.toml", '[dev-dependencies]\nkeeper-wire = { workspace = true, features = ["default-https"] }\n', logkeeper),
            ("entirely/new/workspace/Cargo.toml", '[dependencies]\nkeeper = { package = "logkeeper-net", version = "1", optional = true }\n'
             '[features]\ncloud = ["keeper?/default-https"]\n', logkeeper),
            ("bench/probe/Cargo.toml", '[package]\nworkspace = ".."\n'
             '[dependencies]\nnetworker.workspace = true\n[features]\ncloud = ["networker/default-https"]\n', logkeeper),
        ):
            with self.subTest(path=path, source=source), tempfile.TemporaryDirectory() as directory:
                root = Path(directory)
                (root / "Cargo.toml").write_text(workspace)
                (root / "bench").mkdir()
                (root / "bench/Cargo.toml").write_text('[workspace.dependencies]\nnetworker = { package = "logkeeper-net", version = "1" }\n')
                self.assertEqual(check_shell(root, manifest), [])
                driver = root / path
                driver.parent.mkdir(parents=True, exist_ok=True)
                driver.write_text(source)
                self.assertTrue(any(f"{path}: {manifest.stem}: forbidden {law}" in failure
                                    for failure in check_shell(root, manifest)))

    def test_the_manifest_shell_allows_logkeeper_s3_with_injected_transport(self):
        manifest = RULES / "aws-sdk-https.json"
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            (root / "Cargo.toml").write_text(
                '[dependencies]\nlogkeeper-net = { version = "1", features = ["s3"] }\n'
                'helper = { version = "1", features = ["default-https"] }\n'
                'aws-sdk-s3 = { version = "1", default-features = false, features = ["rt-tokio"] }\n'
            )
            self.assertEqual(check_shell(root, manifest), [])

    def test_segment_unit_filters_cannot_omit_rows_or_claim_unproved_absence(self):
        shell = "segment-unit-filter"
        for law, original, mutant in (
            ("every flushed data page supplies its attached units",
             "units.observe_page(page, memory)?;", ""),
            ("a flushed descriptor carries the segment unit filter",
             "unit_filter: Some(units.encode()?),", "unit_filter: None,"),
            ("each compaction output collects units from its final data pages",
             "self.units.observe_page(batch, self.memory)?;", ""),
            ("a compaction descriptor carries its own output's filter",
             "unit_filter: Some(unit_filter),", "unit_filter: None,"),
            ("a missing filter cannot rule out a segment",
             "let Some(filter) = self.unit_filter.as_deref() else { return Ok(true) };",
             "let Some(filter) = self.unit_filter.as_deref() else { return Ok(false) };"),
            ("the filter hashes every binary attachment in each written put",
             "for unit in units.iter() {", "for unit in units.iter().take(1) {"),
            ("a candidate is retained when any probed digest is positive",
             "std::iter::once(first).chain(units).any(|unit| {",
             "std::iter::once(first).chain(units).all(|unit| {"),
            ("a filter negative skips exact data page lookup while a candidate still needs exact matching",
             "if !may_hold_unit_versions(table, file, erased, segments.closed_units)? { return Ok(Some(BTreeSet::new())) }", ""),
            ("whole-row and derived model erases cannot be skipped by an attachment filter",
             "|| erased.of(table).is_some()", ""),
            ("whole-row and derived model erases cannot be skipped by an attachment filter",
             "|| !rtdb_typed::model::typed_table(&table.schema, &table.table)", ""),
        ):
            self.check_rejected_replacements(shell, law, original, (mutant,))

    def test_segment_purge_matches_are_shared_by_view_and_keep_section_evidence(self):
        shell = "segment-unit-filter"
        for law, original, mutants in (
            ("retained forks reuse exact matches only for the same table and physical data view",
             "let identity = (table.clone(), key);",
             ("let identity = table.clone();", "let identity = (table.clone(), trie.base_key());")),
            ("retained forks reuse exact matches only for the same table and physical data view",
             "return Ok(Some(pages));", ("return Ok(Some(BTreeSet::new()));",)),
            ("one exact data view search is shared by the attempt's retained roots",
             "let index = pages.at(catalog);",
             ("let index = SegmentPages::new(&self.storage, erased.closed_units).at(catalog);",)),
            ("a clean data view does not skip independent section evidence",
             "&& content.index_sections(self.storage.store().as_ref(), table, descriptor).await? == Read::Clean",
             ("",)),
            ("a clean data view does not skip independent section evidence",
             "if seen_metadata.contains(&metadata) { continue; }",
             ("if seen_metadata.contains(&view) { continue; }",)),
        ):
            self.check_rejected_replacements(shell, law, original, mutants)

    def test_fusion_cannot_drop_one_projections_dependencies(self):
        self.check_rejected_replacements(
            "derived-read-footprint", "fusion carries the witnessed dependencies of both component reads",
            ".map(|(text, vector)| text.combine(vector));",
            (".map(|(text, _)| text);", ".map(|(_, vector)| vector);"),
        )

    def test_opening_a_derived_read_witness_needs_its_seal_and_read_context(self):
        self.check_rejected_replacements(
            "derived-read-footprint",
            "read witness redemption authenticates the envelope before opening its evidence and checks its context",
            "let payload = tokens::open_derived_read(self.database_id, self.keys.as_ref(), token).await?;",
            ("let payload = token;",),
        )
        self.check_rejected_replacements(
            "derived-read-footprint",
            "read witness redemption authenticates the envelope before opening its evidence and checks its context",
            "witness.check_context(*self.database_id.as_bytes(), incarnation, scope)?;",
            ("let _ = (incarnation, scope);",),
        )

    def test_a_witnessed_guard_checks_ordered_signed_commits_at_the_predecessor(self):
        self.check_rejected_replacements(
            "derived-read-footprint", "one matcher judges every complete signed commit in version order (SHARD-v2 ix-guard)",
            "matcher.commit(&writes, new_member, |_, _| true, |_| true) == Matched::Recheck",
            ("false", "matcher.commit(&writes, new_member, |_, _| false, |_| true) == Matched::Recheck",
             "matcher.commit(&writes, false, |_, _| true, |_| true) == Matched::Recheck"),
        )
        self.check_rejected_replacements(
            "derived-read-footprint", "the ordered judge matches authenticated witness evidence from complete commits",
            "let context = witness.check_context(head.basis.database_id(), incarnation, scope);",
            ("let context = Ok(());",),
        )

    def test_witness_admission_requires_its_cut_above_both_floors(self):
        law = "both witness modes require a retained floor and the authenticated exact cut"
        for original, mutants in (
            ("meta.raised_floor().is_some_and(|floor| since < floor.position)", ("false",)),
            ("rtdb_fold_persisted::read::within_floor(at, view.head.catalog().fold().read_floor()).is_err()", ("false",)),
            ("match view.exact(at.basis) {", ("match Ok(at) {",)),
            ("if confirmed != at {", ("if false {",)),
        ):
            self.check_rejected_replacements("derived-read-footprint", law, original, mutants)

    def test_an_oversized_witness_tries_intermediate_covers_before_places(self):
        law = "an oversized witness tries intermediate covers before covering places"
        for original, mutants in (
            ("while covered.footprint.merge_neighbours() {", ("while false {",)),
            ("if let Some(bytes) = covered.try_encode()? { return Ok(Some(bytes)); }", ("let _ = covered.try_encode();",)),
            ("if covered.footprint.cover_places() { return covered.try_encode(); }", ("return Ok(None);",)),
        ):
            self.check_rejected_replacements("derived-read-footprint", law, original, mutants)

    def test_live_summaries_bind_the_exact_scope_and_net_the_whole_commit(self):
        live = "live summaries use the signed answer matcher on their exact candidate ranges"
        arithmetic = "counts, groups and totals compare the value after the complete commit"
        for law, original, mutants in (
            (live, "(Sections::Summary(_, summary), Use::Live)", ("(Sections::Summary(_, summary), Use::Unchanged)",)),
            (live, "keys.contains_candidate(&entry.key) && residual(entry)", ("residual(entry)",)),
            (arithmetic, "delta += i128::from(entry.signed_summary().rows);", ("delta += i128::from(entry.summary.rows);",)),
            (arithmetic, "answer(inputs) != before", ("true",)),
            (arithmetic, "crate::total::observed_sum(before, *overflow) != crate::total::observed_sum(after, *overflow)", ("before != after",)),
        ):
            self.check_rejected_replacements("derived-read-footprint", law, original, mutants)

    def test_an_indexed_family_depends_on_its_admitted_membership_group(self):
        read = "an indexed family reads its membership section under the same read scope and binds it to the data footprint"
        commits = "indexed membership changes join the complete data commit and supersede synthetic new family members"
        for law, original, mutants in (
            (read, "footprint.derived = Some(data.with_membership(membership));", ("footprint.derived = Some(data);",)),
            (read, "keys.insert(key);\n            }\n        }\n        Some(admitted_versions(captured, defined, keys, None, budget).await?)", ("keys.insert(key);\n            }\n        }\n        Some(BTreeSet::new())",)),
            (read, "read.with_admitted_versions(admitted.as_ref()).entries(&dependency.range", ("read.with_admitted_versions(None).entries(&dependency.range",)),
            (commits, "commits.entry(position).or_default().extend(writes);", ("let _ = (position, writes);",)),
            (commits, "!predicate.families.is_empty() && membership.is_none() &&", ("!predicate.families.is_empty() &&",)),
        ):
            self.check_rejected_replacements("derived-read-footprint", law, original, mutants)

    def test_kept_counts_join_their_own_admitted_commit(self):
        selected = "a selected kept count joins its own commit once inside the valid window"
        ordered = "the live ordered judge combines retained kept counts under the same place authority"
        for law, original, mutants in (
            (selected, "entry.time >= valid_until || !projection.keys.contains_candidate(&key)", ("false",)),
            (selected, "!observed.insert((place.clone(), entry.time))", ("false",)),
            (selected, "kept_at(section, &place, Timestamp(entry.time))", ("kept_at(section, &place, Timestamp::MAX)",)),
            (ordered, "!owned(place) || !rtdb_typed::total::admits_carry(access, label, place)", ("!owned(place)",)),
            (ordered, "meta.kept_count_at(section, place, time)", ("None",)),
            (ordered, "*writes = with_carries;", ("drop(with_carries);",)),
        ):
            self.check_rejected_replacements("derived-read-footprint", law, original, mutants)

    def test_a_witness_over_several_owners_is_judged_by_each_owners_places_under_one_cut(self):
        shell = "derived-read-footprint"
        self.check_rejected_replacements(
            shell, "each place belongs to the part of the shard that owns it at the pinned cut (SHARD-v2 ix-guard)",
            "Ok(owner) => owner.shard == shard,",
            ("Ok(_owner) => true,", "Ok(owner) => owner.shard != shard,"),
        )
        self.check_rejected_replacements(
            shell, "places route by owner_at at the cut's own version",
            "self.owner_at(locate(&table, place), version)",
            ("self.owner_at(locate(&table, place), Version(u64::MAX))", "self.owner_at(locate(&table, place), Version(0))"),
        )
        self.check_rejected_replacements(
            shell, "every owning shard's part is read at the head the cut published for it",
            "for part in cut.parts() {",
            ("for part in cut.parts().take(1) {",),
        )
        self.check_rejected_replacements(
            shell, "an owner that cannot be named at the cut refuses the read instead of dropping its place",
            "if let Some(error) = refused.into_inner().expect(\"the refusal lock is not poisoned\") {",
            ("if let Some(error) = None::<Anomaly> {",),
        )
        self.check_rejected_replacements(
            shell, "the parts are judged together at the cut's version",
            "judge_witness_parts(witness, parts, version, now)",
            ("judge_witness_parts(witness, parts, Version(u64::MAX), now)", "judge_witness_parts(witness, Vec::new(), version, now)"),
        )

    def test_the_parts_of_a_witness_are_merged_and_bounded_by_the_cut(self):
        shell = "derived-read-footprint"
        self.check_rejected_replacements(
            shell, "every owner's commits are merged by version and judged by the one matcher (SHARD-v2 ix-guard)",
            "first_recheck(witness, Use::Live, merged)",
            ("first_recheck(witness, Use::Live, BTreeMap::new())",),
        )
        self.check_rejected_replacements(
            shell, "an owner's part above the pinned cut cannot invalidate it",
            ".filter(|(position, _)| *position <= through.0)",
            (".filter(|(position, _)| *position >= through.0)", ".filter(|(_position, _)| true)"),
        )
        self.check_rejected_replacements(
            shell, "a part's stale definition, erase or restore invalidates at any version",
            "if parts.iter().any(|part| part.conflict.is_some()) {",
            ("if parts.iter().any(|part| part.conflict.is_none()) {", "if false {"),
        )
        self.check_rejected_replacements(
            shell, "a witness minted above the pinned cut is invalid there",
            "if witness.cut().basis.position() > through.0 {",
            ("if witness.cut().basis.position() < through.0 {", "if false {"),
        )
        self.check_rejected_replacements(
            shell, "the commits of one version across owners are one commit",
            "let slot = merged.entry(position).or_default();",
            ("let slot = &mut (BTreeMap::new(), false);",),
        )

    def test_an_owners_part_reads_only_its_places_and_a_sharded_part_is_judged_by_the_cut(self):
        shell = "derived-read-footprint"
        self.check_rejected_replacements(
            shell, "a witness part is judged by the caller's pinned cut, not by the owner's own batch (SHARD-v2 ix-guard)",
            "let part = owns.is_some();",
            ("let part = false;",),
        )
        self.check_rejected_replacements(
            shell, "an owner's part reports only the places it owns at the cut (SHARD-v2 ix-guard)",
            "entries.retain(|entry| split_ordered_place(&entry.key).is_none_or(|(place, _)| owned(&place)));",
            ("entries.retain(|entry| split_ordered_place(&entry.key).is_none_or(|(_place, _)| true));",
             "entries.retain(|entry| split_ordered_place(&entry.key).is_none_or(|(place, _)| !owned(&place)));"),
        )
        self.check_rejected_replacements(
            shell, "an owner's expiring rows and router changes are its own places' only",
            "if !owned(&row.place) { return None; }",
            ("if !owned(&row.place) { return Some(Timestamp(0)); }",),
        )
        self.check_rejected_replacements(
            shell, "an unsharded witness is still refused where the database is placed",
            "|| (!part && !meta.shard_placement().is_absent())",
            ("|| false",),
        )

    def test_each_owner_shard_confirms_its_kept_totals_and_the_purge_waits_for_every_one(self):
        shell = "shard-kept-totals"
        for law, original, mutants in (
            ("a shard database confirms each kept total under its own database name (SHARD-v2 ix-guard, R28)",
             "KeptTotalIdentity { database: *shard, ..total.clone() }", ("KeptTotalIdentity { database: total.database, ..total.clone() }",)),
            ("the carry settles only once every shard database confirmed every kept total (SHARD-v2 ix-guard, R28)",
             ".map(|owed| self.kept_totals.get(&owed).cloned()).collect()", (".map(|owed| Some(owed)).collect()",)),
            ("a purge is pending until every shard database confirmed the totals the erase kept (SHARD-v2 ix-guard, R28)",
             "if !carries_confirmed(&entry, &evidence) {\n            return Ok(ErasureState::Pending",
             ("if false && !carries_confirmed(&entry, &evidence) {\n            return Ok(ErasureState::Pending",)),
            ("a family member's resolution is purged only once its shards confirmed their totals (SHARD-v2 ix-guard, R28)",
             "if !carries_confirmed(&entry, &evidence) { return Ok(None); }", ("if false { return Ok(None); }",)),
            ("the carry check asks every shard database the entry names",
             "evidence.confirmed_kept_totals(&shards, &entry.kept_totals).is_some()",
             ("evidence.confirmed_kept_totals(&shards, &entry.kept_totals).is_none()",)),
            ("a shard confirms an erase's totals only once it applied the erase (SHARD-v2 ix-guard, R28)",
             "!carried.is_empty() && self.applied_through() <= erased_at",
             ("false", "!carried.is_empty() && self.applied_through() >= erased_at")),
            ("a shard names its own stream database in each confirmation",
             "KeptTotalIdentity { database: *database.as_bytes(), ..total.clone() }",
             ("KeptTotalIdentity { database: total.database, ..total.clone() }",)),
            ("a shard another node runs confirms for itself, and a local owner reports through Sharded (SHARD-v2 ix-guard, R28)",
             "if self.runs_elsewhere(&placement, shard) { continue; }", ("",)),
            ("every local owner shard's confirmation is collected",
             "confirmed.extend(writer.kept_total_witnesses(database, erased_at, carried).await?);",
             ("writer.kept_total_witnesses(database, erased_at, carried).await?;",)),
            ("the erase job confirms the kept totals of the shards seated on this node (SHARD-v2 ix-guard, R28)",
             "self.retire_routers(db).await?;\n        self.confirm_kept_totals(db).await", ("self.retire_routers(db).await",)),
            ("a shard that confirms records its totals among the erase's progress records",
             "progress.write(issuer.0, position, &EraseProgress::KeptTotal(total)).await?;", ("let _ = total;",)),
            ("a node that seats a shard reports its owed carry confirmations on every reconcile pass (SHARD-v2 ix-guard, R28)",
             "routers.and(totals)", ("routers",)),
        ):
            self.check_rejected_replacements(shell, law, original, mutants)

    def test_live_witness_registration_and_matching_use_admitted_evidence(self):
        self.check_rejected_replacements(
            "derived-read-footprint", "live registration redeems the seal under its own authority before admitting its read",
            "let witness = attachment.read_tokens().open_witness(",
            ("let witness = unchecked_open(",),
        )
        self.check_rejected_replacements(
            "derived-read-footprint", "the live evaluator consumes the same ordered evidence with the live matcher",
            "witness_part_at(view, &definitions(view)?, witness, scope, Use::Live, None)",
            ("witness_part_at(view, &definitions(view)?, witness, scope, Use::Unchanged, None)", "Ok(None)"),
        )
        self.check_rejected_replacements(
            "derived-read-footprint", "the live evaluator consumes the same ordered evidence with the live matcher",
            "judge_witness_parts(witness, vec![part], head.cut().basis.version(), now)",
            ("judge_witness_parts(witness, Vec::new(), head.cut().basis.version(), now)",),
        )

    def test_a_live_summary_compares_the_net_clock_and_commit(self):
        fixed = "a fixed-window clock nets expirations at a commit with the signed writes before comparing"
        merged = "all owners' summary expirations and commits reach the same live clock fold"
        for law, original, mutants in (
            (fixed, "time.0 < expires", ("time.0 <= expires",)),
            (fixed, "inverse.sign = match entry.sign { Sign::Plus => Sign::Minus, Sign::Minus => Sign::Plus };", ("inverse.sign = entry.sign;",)),
            (fixed, "entries.extend(self.pending.remove(&time).into_iter().flatten());", ("self.pending.remove(&time);",)),
            (merged, "summary_expirations.extend(part.summary_expirations);", ("drop(part.summary_expirations);",)),
            (merged, "clock.advance(now, &mut matcher) == Matched::Recheck", ("false",)),
        ):
            self.check_rejected_replacements("derived-read-footprint", law, original, mutants)

    def test_text_statistics_epoch_keeps_the_erase_and_frequency_boundaries(self):
        self.check_rejected_replacements(
            "text-statistics-epoch", "epoch replay checks both the published and live term axes before restoring them",
            "published.frequencies.keys().chain(live.frequencies.keys())",
            ("live.frequencies.keys()",),
        )
        self.check_rejected_replacements(
            "text-statistics-epoch", "the corpus delta counts each posting once under its sign and place",
            "*delta.corpus.frequencies.entry(term).or_default() += sign;",
            ("*delta.corpus.frequencies.entry(term).or_default() += sign * i128::from(entry.summary.length);",
             "*delta.corpus.frequencies.entry(term).or_default() += 1;"),
        )

        self.check_rejected_replacements(
            "text-statistics-epoch", "transaction staging and replay fold statistics and signed sections together",
            "let index = crate::typed::derive::derive_write(&write, cut.basis.position(), histories, base, &mut meta)?;",
            ("let index = IndexDelta::new();",),
        )
        self.check_rejected_replacements(
            "text-statistics-epoch", "the authenticated root validates the epoch checkpoint at its own cut",
            "text_epochs.validate(cut.basis.version())?;",
            ("text_epochs.validate(Version(u64::MAX))?;", ""),
        )
        self.check_rejected_replacements(
            "text-statistics-epoch", "epoch scoring consumes the published place statistics under whole-corpus admission",
            "captured.text_statistics(&key, place, &terms, access, remaining)",
            ("captured.text_statistics(&key, place, &terms, RowAccess::All, remaining)",),
        )
        self.check_rejected_replacements(
            "text-statistics-epoch", "whole-corpus admission spends the same budget at every place",
            "let Some(local) = select(place, access, budget.remaining())? else { return Ok(None); };\n        budget.spend(&local.epochs);",
            (
                "let Some(local) = select(place, access, 64)? else { return Ok(None); };\n        budget.spend(&local.epochs);",
                "let Some(local) = select(place, access, budget.remaining())? else { return Ok(None); };",
                "let Some(local) = select(place, access, budget.remaining())? else { continue; };\n        budget.spend(&local.epochs);",
            ),
        )
        self.check_rejected_replacements(
            "text-statistics-epoch", "the same guard and live matcher include authenticated epoch advances",
            ".chain(part.router).chain(part.epoch).min();",
            (".chain(part.router).min();",),
        )

        self.check_rejected_replacements(
            "fold-subfolds", "restore adds its cap while preserving monotone subfolds",
            "index.definitions.restore(cap, head.basis);\n        index.text_epochs.rewind(rtdb_value::coord::Version(position));",
            ("index.definitions.restore(cap, head.basis);",),
        )

        self.check_rejected_replacements(
            "text-statistics-epoch", "erasure replaces the affected text corpus before the same stage is installed",
            "crate::typed::derive::republish_erased_corpora(&write, effects, histories, base, &mut meta)?;",
            ("",),
        )
        self.check_rejected_replacements(
            "text-statistics-epoch", "replacement statistics are rebuilt under complete staged and exact-version erase masks",
            "erasures.erase_version(table, *iid, *version, cut.system_time);",
            ("",),
        )
        self.check_rejected_replacements(
            "text-statistics-epoch", "replacement statistics are rebuilt under complete staged and exact-version erase masks",
            "meta.clear_text_place_epochs(table, &place);",
            ("",),
        )
        self.check_rejected_replacements(
            "text-statistics-epoch", "an unapplied ancestor mask refuses the old text statistics",
            "if !head.meta.admits_text_statistics(&key.table, erasures) {",
            ("if false {",),
        )

        self.check_rejected_replacements(
            "text-statistics-epoch", "the authenticated root validates the epoch checkpoint at its own cut",
            'None => return Err(invalid("The admitted text statistics snapshot is absent")),',
            ("None => TextEpochs::default(),",),
        )

    def test_text_statistics_axis_publication_and_exact_postings(self):
        for law, original, mutants in (
            ("a SQL validity transition applies the signed difference under ordinary drift",
             "previous.apply(cut, observed.corpus, floor)?",
             ("CorpusEpochs::from_corpus(cut, observed.corpus)?",)),
            ("a SQL validity transition applies the signed difference under ordinary drift",
             "observed.corpus.documents -= live.documents;", ("",)),
            ("each scoring denominator independently checks its own drift and zero boundary",
             "advance_count(&mut next.length, cut, counts.length);",
             ("advance_count(&mut next.length, cut, counts.documents);", "")),
            ("only frequent terms publish and each changed term checks its own drift and threshold",
             "advance_frequency(axis, cut, live);", ("", "axis.publish(cut, Some(live));")),
            ("only frequent terms publish and each changed term checks its own drift and threshold",
             "match (axis.latest(), live >= FREQUENT_TERM_THRESHOLD) {",
             ("match (axis.latest(), live != 0) {",)),
            ("replay validates cut ordering and the drift of every live and published frequency axis",
             "self.terms.keys().chain(live.terms.keys()).all(term_admitted)",
             ("live.terms.keys().all(term_admitted)",)),
            ("a witness observes changes only to the frequent terms it read and its scoring denominators",
             "self.first_after(since).into_iter().chain(terms).min()", ("self.first_after(since)",)),
            ("signed changes keep the owner clock with the live sample and each publication",
             "self.values.insert(cut.at, Sampled { clock: cut.clock, value });",
             ("self.values.insert(cut.at, Sampled { clock: None, value });",)),
            ("signed changes keep the owner clock with the live sample and each publication",
             "live.clock = cut.clock;", ("", "live.clock = None;")),
            ("restore copies the original clock with each retained axis value",
             "if result.latest() != sample.value { result.values.insert(at, sample); }",
             ("if result.latest() != sample.value { result.values.insert(at, Sampled { clock: None, ..sample }); }",)),
            ("the authenticated checkpoint persists the sampled axis values across reopen",
             "let bytes = snapshot.partitions_with_sample_clocks;",
             ("let bytes = snapshot.partitions_with_axes;",)),
            ("rare and mixed document frequencies include exactly the admitted posting contributions",
             "if mode.admits(label) { df += 1; }", ("df += 1;",)),
            ("SQL reads rare document frequencies from admitted postings at the pinned place",
             "if mode.admits(label) { *count += 1; }", ("*count += 1;",)),
        ):
            self.check_rejected_replacements("text-statistics-epoch", law, original, mutants)

    def test_text_statistics_epoch_visibility_cannot_be_widened(self):
        shell = "text-statistics-epoch"
        self.check_rejected_replacements(
            shell, "a restricted corpus selects only readable label digests",
            "epochs.select(at, clock.0, allowed, &terms, limit)",
            ("epochs.select(at, clock.0, None, &terms, limit)",),
        )
        self.check_rejected_replacements(
            shell, "unreadable partitions neither contribute statistics nor invalidate a restricted epoch selection",
            "if !selected.all || selected.versions.contains_key(label) { return None; }",
            ("if selected.versions.contains_key(label) { return None; }",),
        )
        self.check_rejected_replacements(
            shell, "only touched partitions publish from a complete signed label delta",
            "let epoch = match self.images.partitions.get(&label) {\n                Some(previous) => previous.apply",
            ("let epoch = match self.images.partitions.get(&None) {\n                Some(previous) => previous.apply",),
        )
        self.check_rejected_replacements(
            shell, "each sign uses the visibility of the version that produced it",
            "partitions.entry(*label).or_default().push(entry);",
            ("partitions.entry(None).or_default().push(entry);",),
        )

    def test_text_statistics_epoch_respects_deadlines_and_sweeps(self):
        shell = "text-statistics-epoch"
        self.check_rejected_replacements(
            shell, "due unswept documents in an admitted partition require exact statistics",
            ".is_some_and(|expiry| expiry <= now))",
            (".is_some_and(|expiry| expiry < now))",),
        )
        self.check_rejected_replacements(
            shell, "only touched partitions publish from a complete signed label delta",
            "previous.apply(cut, delta.corpus, floor)",
            ("previous.start(cut, delta.corpus)", "previous.apply(cut, CorpusDelta::default(), floor)"),
        )
        self.check_rejected_replacements(
            shell, "a signed change shares unaffected label and deadline state",
            "partitions: OrdMap<TextLabel, Arc<CorpusEpochs>>,",
            ("partitions: BTreeMap<TextLabel, Arc<CorpusEpochs>>,",),
        )
        self.check_rejected_replacements(
            shell, "a signed change shares unaffected label and deadline state",
            "live: Option<OrdMap<i64, i128>>,",
            ("live: Option<BTreeMap<i64, i128>>,",),
        )
        self.check_rejected_replacements(
            shell, "deadline pruning keeps the last baseline at or below the floor",
            ".filter(|at| *at < baseline)",
            (".filter(|at| *at <= baseline)",),
        )

    def test_text_statistics_epoch_uses_current_slices_and_maintained_generations(self):
        shell = "text-statistics-epoch"
        self.check_rejected_replacements(
            shell, "non-temporal corpus changes fold only the slices current at the cut",
            "if time < slice.from || time >= slice.to { continue; }",
            ("", "if time <= slice.from || time > slice.to { continue; }"),
        )
        self.check_rejected_replacements(
            shell, "a non-temporal text read selects physical slices at the pinned cut",
            "else { ValidSelect::At(cut.system_time.0) };",
            ("else { ValidSelect::All };",),
        )
        self.check_rejected_replacements(
            shell, "staged text projections publish from the maintained generation at apply and replay",
            "let mut indexes: Vec<_> = index_targets(defined, generation).collect();",
            ("let mut indexes: Vec<_> = active_targets(defined, generation).collect();",),
        )
        self.check_rejected_replacements(
            shell, "the text witness observes signed slices current at the applying commit",
            "if current_text { slice.from <= entry.time && entry.time < slice.to }",
            ("if current_text { true }",),
        )

    def test_erased_totals_cannot_keep_covered_keys_measures_or_identity(self):
        self.check_rejected_replacements(
            "kept-total-erasure", "definition admission checks the kept projection before staging or declaring it",
            "crate::derive::admit_kept_totals(def).map_err(|_| Refusal::ErasedAggregateField)?;",
            ("", "crate::derive::admit_kept_totals(def).ok();"),
        )
        self.check_rejected_replacements(
            "kept-total-erasure", "typed kept-total admission checks whole-row erasable coverage",
            "KeptTotal::admit(&projection, ErasedColumns::WholeRow)?;",
            ("", "KeptTotal::admit(&projection, ErasedColumns::Columns(&Default::default()))?;"),
        )
        self.check_rejected_replacements(
            "kept-total-erasure", "replaying a typed erase carries only the logical place into the kept total",
            "let (place, _) = rtdb_value::place::split_key(key).ok_or_else(super::invalid_record)?;",
            ("let place = key.as_slice();",),
        )
        self.check_rejected_replacements(
            "kept-total-erasure", "replaying a typed erase carries only the logical place into the kept total",
            "meta = meta.keep_total_count(table, place, projection, 1, floor)?;",
            ("", "meta = meta.keep_total_count(table, key, projection, 1, floor)?;",
             "meta = meta.keep_total_count(table, place, projection, 2, floor)?;"),
        )
        kept_reads = (
            "let reads = projection.partitions.iter().chain(group_by).chain(&projection.filters).map(String::as_str)\n"
            "            .chain(projection.sums.iter().map(SumColumn::name));"
        )
        self.check_rejected_replacements(
            "kept-total-erasure", "kept totals exclude every field covered by erasable units, including keys",
            kept_reads,
            (
                kept_reads.replace(".chain(group_by)", ""),
                kept_reads.replace("\n            .chain(projection.sums.iter().map(SumColumn::name))", ""),
            ),
        )
        self.check_rejected_replacements(
            "kept-total-erasure", "whole-row unit coverage includes every application field",
            "Self::WholeRow => true,", ("Self::WholeRow => false,",),
        )
        self.check_forbidden_replacements(
            "kept-total-erasure", "a carry never reads the erased row identity",
            "let mut group = ordered_place(row.place());",
            ("let mut group = ordered_place(row.id());", "let mut group = row.version().iid.to_vec();"),
        )
        self.check_rejected_replacements(
            "kept-total-erasure", "the purge seal binds every kept total identity",
            "put_bytes(&mut hash, &total.projection);", ("let _ = &total.projection;",),
        )

    def test_terminal_row_deadline_retirement_preserves_only_the_frozen_fired_index(self):
        retire = "annex.row_deadlines = RowDeadlineRoots { slots: None, fired: roots.fired };"
        self.check_rejected_replacements(
            "row-deadline-head", "the seal clears active slots, freezes pending slots and removes the append reservation",
            retire, (retire.replace("slots: None", "slots: roots.slots"), retire.replace("fired: roots.fired", "fired: None")),
        )

    def test_publishing_a_row_due_cannot_clear_the_pending_slot(self):
        self.check_rejected_replacements(
            "row-deadline-head", "firing replaces the armed slot with the same event still pending",
            "*slot = Slot::FiredPending(fired);", ('self.0.remove(role);',),
        )

    def test_pool_adoption_cannot_drop_the_active_slot_or_fired_index(self):
        self.check_rejected_replacements(
            "row-deadline-move", "the moved head preserves both committed deadline roots",
            "Head::End { cause: EndCause::Moved { .. }, .. } => Self::Moving(roots),",
            ("Head::End { cause: EndCause::Moved { .. }, .. } => Self::Gone,",),
        )
        self.check_rejected_replacements(
            "row-deadline-move", "the copy walks the pages of the slot and fired roots",
            "[roots.slots, roots.fired].into_iter().flatten()",
            ("[roots.fired].into_iter().flatten()", "[roots.slots].into_iter().flatten()"),
        )

    def test_pool_move_cannot_fire_in_the_source_pool_after_the_move_fence(self):
        self.check_rejected_replacements(
            "row-deadline-move", "the source moved head can only settle against its named destination",
            "return settle_moved_invitation(&log, &destination, observed.version).await;",
            ("let _ = settle_moved_invitation(&log, &destination, observed.version).await;",),
        )
        self.check_rejected_replacements(
            "row-deadline-move", "retiring a source invitation waits for an adopted destination version",
            "Ok(_) | Err(Refusal::NotFound) => Err(rtdb_log::log_error(Refusal::Busy)),",
            ("Ok(_) | Err(Refusal::NotFound) => Ok(true),",),
        )
        self.check_rejected_replacements(
            "row-deadline-move", "destination work before the head exists remains eligible for retry",
            "rtdb_log::log_error(if error == Refusal::NotFound { Refusal::Busy } else { error })",
            ("rtdb_log::log_error(error)",),
        )

    def test_the_route_journal_never_skips_or_reapplies_a_route_change(self):
        for law, original, mutants in (
            ("a route change settles the journals tip before confirming its step",
             "let observed = self.settled_route_tip(cell, pool).await?;\n        self.commit_route_batch",
             ("let observed = None;\n        self.commit_route_batch",)),
            ("a route change settles the journals tip before confirming its step",
             "if intent.nonce != nonce || intent.pool != *pool || !confirmed.insert(nonce) {",
             ("if intent.pool != *pool || !confirmed.insert(nonce) {",
              "if intent.nonce != nonce || !confirmed.insert(nonce) {",
              "if intent.nonce != nonce || intent.pool != *pool {")),
            ("a route change is journalled at the position after the settled tip",
             "let first = next_position(observed)?.0;",
             ("let first = next_position(None)?.0;", "let first = next_position(observed)?.next().0;")),
            ("the position successor advances exactly once", "let next = tip.next();", ("let next = tip;", "let next = tip.next().next();")),
            ("an append compares against the permanent tip tag",
             "let tag = observed.map(|bounds| &bounds.tag);", ("let tag = None;",)),
            ("a snapshot advances to the accepted tip only after publication",
             "read(&self.route_page_key(cell, pool, page.tip())?).await?.is_some() {",
             ("read(&self.route_page_key(cell, pool, page.tip())?).await?.is_none() {",)),
            ("a snapshot advances to the accepted tip only after publication",
             "Ok(RoutePosition(page.first.position.0 - 1))", ("Ok(RoutePosition(page.tip().0 - 1))",)),
            ("publication follows settlement",
             "self.settle_route_entry(cell, entry).await?;", ("let _ = self.settle_route_entry(cell, entry).await;",)),
            ("the floor is committed before trimming from it",
             "self.trim_route_journal(cell, pool, floor).await?;", ("self.trim_route_journal(cell, pool, next.page.tip()).await?;",)),
            ("the page is contiguous and bounded before committing",
             "page.following.len() >= ROUTE_PAGE_ENTRIES", ("false",)),
            ("the page is contiguous and bounded before committing",
             "first.checked_add(index as u64) != Some(entry.position.0)", ("false",)),
            ("a pending tip is emitted only at the next feed position",
             "if entry.position != expected {", ("if entry.position < expected {",)),
            ("a pending tip is emitted only at the next feed position",
             ".chain(stream::iter(bounds.map(|bounds| Ok(Some(bounds.page)))))",
             (".chain(stream::empty())",)),
            ("a settle applies an entry only over the exact state it names",
             ".is_some_and(|intent| intent.nonce == projection.intent)", (".is_some()",)),
            ("a claim applies over a vacancy no other vacancy matches",
             "let intent = RouteIntent { nonce: Uuid::new_v4(), pool, write };",
             ("let intent = RouteIntent { nonce: Uuid::nil(), pool, write };",)),
            ("the journal deletes only entries below a floor it raised first",
             "if Self::route_page_tip(&key)? >= floor {", ("if Self::route_page_tip(&key)? > floor {", "if false {")),
            ("a cursor below the floor is refused with the floor",
             "if after.next() < floor {\n            return Ok(RouteChanges::Expired { floor });\n        }\n        let tip",
             ("if after < floor {\n            return Ok(RouteChanges::Expired { floor });\n        }\n        let tip",)),
            ("the feed delivers consecutive positions and no other",
             "if entry.position != expected {", ("if false {",)),
            ("a snapshot's first page reports a settled journal position",
             "None => (self.snapshot_route_tip(cell, pool).await?, None),",
             ("None => (self.route_tip(cell, pool).await?, None),",)),
        ):
            self.check_rejected_replacements("route-journal", law, original, mutants)

    def test_publication_keeps_fork_evidence_and_discard_bound_to_their_authority(self):
        self.check_rejected_replacements(
            "fork-discard-fence", "a discard runs only for the matching reservation feed key and source",
            "record.fork_source != Some(expected_source)", ("false",),
        )
        self.check_rejected_replacements(
            "fork-filter-opening", "fork filter lookup requires feed or current child read authority",
            "watch.confirm_fork_opening(&self.heads, &self.principal, id).await",
            ("Ok(())",),
        )
        self.check_rejected_replacements(
            "fork-filter-opening", "the feed grant must cover the childs birth key and database",
            "let key = node.access.published_birth_feed_key(db).await?;",
            ("let key = node.access.birth_feed_key(db).await?;",),
        )

    def test_retirement_and_destination_admission_share_a_pool_cas(self):
        for law, original, mutants in (
            ("an empty scan authorizes retirement only against that pools observed tip",
             "if self.route_pool_has_entries(cell, pool).await? {", ("if false {",)),
            ("an empty scan authorizes retirement only against that pools observed tip",
             "if self.append_route_page(cell, pool, observed, page, tenure).await? {\n            return Ok(Some(position));",
             ("if self.append_route_page(cell, pool, None, page, tenure).await? {\n            return Ok(Some(position));",)),
            ("destination admission selects the destination partition",
             "Ok(()) => (to.clone(), RouteWrite::Admit),", ("Ok(()) => (source.route.pool.clone(), RouteWrite::Admit),",)),
            ("destination admission refuses a closure seen after settlement",
             "match self.require_open_route_pool(cell, pool).await {", ("match Ok(()) {",)),
            ("destination admission refuses a closure seen after settlement",
             "Self::Claim { .. } | Self::Replace { .. } | Self::Admit", ("Self::Claim { .. } | Self::Replace { .. }",)),
            ("starting a drain fences incoming admission in the same bounds",
             "if self.append_route_page(cell, pool, observed, page, tenure).await? {\n            return Ok(Some(appender::JournalReply::Draining(position)));",
             ("if self.append_route_page(cell, pool, None, page, tenure).await? {\n            return Ok(Some(appender::JournalReply::Draining(position)));",)),
            ("a source marker matches the moved database's id",
             "&& observed.value.serving() == Some(db)\n        {\n            self.put_name(pool, name, Some(&observed), &NameRecord::Moved",
             ("&& observed.value.serving().is_some()\n        {\n            self.put_name(pool, name, Some(&observed), &NameRecord::Moved",)),
        ):
            self.check_rejected_replacements("route-journal", law, original, mutants)

    def test_one_route_appender_per_pool_orders_under_its_tenure(self):
        for law, original, mutants in (
            ("the pool rendezvous winner fences the previous appender before ordering",
             "if !self.is_own(&self.leader(pool).await?) {", ("if false {",)),
            ("the pool rendezvous winner fences the previous appender before ordering",
             "bounds.tag = journal.cas(&key, Some(&bounds.tag), &bounds.value)",
             ("bounds.tag = journal.cas(&key, None, &bounds.value)",)),
            ("one appender runs a batch per pool",
             "if queue.is_empty() && !busy.contains(&pool) {", ("if queue.is_empty() {",)),
            ("queued route changes compare under the acquired tenure",
             "commit_route_batch(&self.cell, pool, observed.as_ref(), Some(self.instance), intents)",
             ("commit_route_batch(&self.cell, pool, observed.as_ref(), None, intents)",)),
            ("queued retirement scans after settling the acquired tip",
             "retire_route_pool_at(&self.cell, pool, observed.as_ref(), Some(self.instance))",
             ("retire_route_pool_at(&self.cell, pool, None, Some(self.instance))",)),
            ("the private append request only crosses between control members",
             "Request::AppendRoutes { .. } => own.is_control() && peer.scope.is_control(),",
             ("Request::AppendRoutes { .. } => own.is_control(),",)),
        ):
            self.check_rejected_replacements("route-journal", law, original, mutants)

    def test_route_journal_intents_cannot_be_forged_by_a_node(self):
        self.check_rejected_replacements(
            "route-journal", "database route intents, name bindings and immutable journal pages are control-written",
            'Self::Route => RegisterFamily::new(ScopeKind::Cell, GrantClass::CellAdmin, WriteDiscipline::CasThenDelete, OWNER, "route", 5),',
            ('Self::Route => Self::create_only(CreateOnlyScope::Cell, WriteDiscipline::CasThenDelete, "route", 5),',),
        )
        self.check_rejected_replacements(
            "route-journal", "database route intents, name bindings and immutable journal pages are control-written",
            'Self::RouteName => RegisterFamily::new(ScopeKind::Cell, GrantClass::CellAdmin, WriteDiscipline::CasThenDelete, OWNER, "route-name", 1),',
            ('Self::RouteName => Self::create_only(CreateOnlyScope::Cell, WriteDiscipline::CasThenDelete, "route-name", 1),',),
        )

    def test_database_placement_is_independent_of_name_reuse(self):
        self.check_rejected_replacements(
            "route-journal", "the placement register is keyed by database id",
            "ControlFamily::Route.key(cell.as_str(), &[&database.to_string()])",
            ("ControlFamily::Route.key(cell.as_str(), &[])",),
        )
        self.check_rejected_replacements(
            "route-journal", "name reuse retains the predecessor route",
            "NameAuthority::Local { .. } | NameAuthority::Directory => Predecessor::Retained,",
            ("NameAuthority::Local { .. } | NameAuthority::Directory => Predecessor::Lost,",),
        )

    def test_a_crashed_move_resumes_its_retry_without_reappending(self):
        for law, original, mutants in (
            ("move retries own the reserved source destination and retry key",
             "reserved == to && *owner == relocation =>", ("reserved == to =>",)),
            ("a move publishes only on behalf of its own admitted retry",
             "if source.route.pool == *from && *owner == relocation =>",
             ("if *owner == relocation =>", "if source.route.pool == *from =>")),
            ("a source-scoped receipt prevents a second reservation after an answered move",
             "receipt.value.outcome.is_some()", ("false",)),
            ("source sealing requires completed destination admission",
             "let route_generation = reservation?;", ("let route_generation = RouteGeneration::FIRST;",)),
            ("move publication and source marking happen after the replayable receipt",
             "&& self.records.publish_route_move(&self.cell, &pool, db, receipt_key).await?",
             ("&& true",)),
        ):
            self.check_rejected_replacements("route-journal", law, original, mutants)

    def test_the_route_feed_reads_only_under_read_on_the_whole_cell(self):
        self.check_rejected_replacements(
            "route-journal", "the route feed reads only under Read on the whole cell",
            "rights_on(AccessTarget::Cell, watch.wall.now())", ("rights_on(AccessTarget::Pool, watch.wall.now())",),
        )
        self.check_rejected_replacements(
            "route-journal", "every route feed poll is authorised",
            "use proto::route_changes_reply::Outcome;\n        self.reads_the_cell()?;", ("use proto::route_changes_reply::Outcome;",),
        )
        self.check_rejected_replacements(
            "route-journal", "a held route read rechecks Read before returning the page",
            "self.reads_the_cell()?;\n        match changes", ("match changes",),
        )
        self.check_rejected_replacements(
            "route-journal", "every route listing page is authorised",
            "-> Reply<proto::RouteSnapshotPage> {\n        self.reads_the_cell()?;", ("-> Reply<proto::RouteSnapshotPage> {",),
        )

    def test_create_places_one_birth_in_an_open_pool_of_the_requested_class(self):
        for law, original, mutants in (
            ("placement uses fresh headroom and the requested class of open pools",
             "if records.pool_class(&pool).await?.as_ref() != Some(desired) {", ("if false {",)),
            ("placement uses fresh headroom and the requested class of open pools",
             "match records.require_open_route_pool(self.desk.cell(), &pool).await {", ("match Ok(()) {",)),
            ("placed creation dispatches only through the reserved pool and name",
             "let pool = reserved.pool;", ("let pool = self.choose_pool(&request.pool_class, db, None).await?;",)),
            ("placed creation dispatches only through the reserved pool and name",
             "records.reserve_create_name(cell, &pool, request.name.as_str(), db).await?;", ("let _ = db;",)),
        ):
            self.check_rejected_replacements("route-journal", law, original, mutants)

    def test_an_unnamed_fork_publishes_only_for_its_reservation_owner(self):
        for law, original, mutants in (
            ("fork attachment is owned by the original reservation",
             "if reservation_receipt.principal != caller.principal() {", ("if false {",)),
            ("fork attachment is owned by the original reservation",
             "if prior == binding =>", ("if prior.name == binding.name =>",)),
            ("attach publishes one route with or without a name",
             "self.records.publish_unnamed_route(&self.cell, &self.pool, db).await?;", ("let _ = db;",)),
            ("unpublished forks do not yield an admission birth key",
             "binding.filter(|binding| !matches!(binding.access, Some(TenantAccess::Hidden)))",
             ("binding",)),
        ):
            self.check_rejected_replacements("route-journal", law, original, mutants)

    def test_the_fired_index_never_misses_a_pending_fire(self):
        record = "registers.fired_dues().record(pool, &FiredDue { db, timer: due.clone() }).await?;"
        self.check_rejected_replacements(
            "fired-row-dues", "a fire records its fired index entry before the head CAS that publishes it",
            record, ("", "let _ = registers.fired_dues().record(pool, &FiredDue { db, timer: due.clone() }).await;"),
        )
        self.check_rejected_replacements(
            "fired-row-dues", "a pool move indexes the destination's pending fires before it adopts the head",
            "registers.fired_dues().reconcile(to, db, &pending).await", ("Ok(())",),
        )
        self.check_rejected_replacements(
            "fired-row-dues", "a parked restore re-indexes the restored pending fires",
            "registers.fired_dues().reconcile(pool, db, &pending).await", ("Ok(())",),
        )
        self.check_rejected_replacements(
            "fired-row-dues", "an awake restore re-indexes the restored pending fires",
            "self.registers.fired_dues().reconcile(&self.pool, Db(database), &pending).await", ("Ok(())",),
        )
        self.check_rejected_replacements(
            "fired-row-dues", "a write forgets the fired slots it ended only after its append settled",
            "settle(&self.log).await?;", ("let _ = settle(&self.log).await;", ""),
        )
        self.check_rejected_replacements(
            "fired-row-dues", "the settle that forgets ended fires follows the append",
            "reserved.settle().await.map_err(|error| DeadlineAppendFailure::Unknown(AttemptError::Local(error)))?;", ("",),
        )

    def test_the_fired_index_forgets_only_what_is_no_longer_pending(self):
        self.check_rejected_replacements(
            "fired-row-dues", "a write ends every fired slot pending before it and not pending under that firing after it",
            "ended.push(FiredRow { row: row.clone(), role: (*role).to_owned(), slot: *fired });", ("",),
        )
        self.check_rejected_replacements(
            "fired-row-dues", "the pool forgets every fired slot a settled write ended",
            "fired.forget(&self.pool, &crate::fired_dues::FiredDue { db: Db(database), timer }).await?;", ("",),
        )
        self.check_rejected_replacements(
            "fired-row-dues", "a reader lists an entry only while its slot holds that event fired and pending",
            "Some(Slot::FiredPending(slot)) if slot.armed.event_id == due.timer.event_id =>",
            ("Some(Slot::FiredPending(slot)) =>",),
        )
        self.check_rejected_replacements(
            "fired-row-dues", "a reader keeps an entry whose fire or adoption may still land",
            "Some(Slot::Armed(armed)) if armed.event_id == due.timer.event_id => FiredStanding::Undecided,",
            ("Some(Slot::Armed(armed)) if armed.event_id == due.timer.event_id => FiredStanding::Spurious,",),
        )
        self.check_rejected_replacements(
            "fired-row-dues", "a reader keeps an entry whose fire or adoption may still land",
            "Err(Refusal::NotFound) => return Ok(FiredStanding::Undecided),",
            ("Err(Refusal::NotFound) => return Ok(FiredStanding::Spurious),",),
        )
        self.check_rejected_replacements(
            "fired-row-dues", "a reader records back an entry a head CAS made pending after it read the head",
            "                    fired.record(pool, &due).await?;\n", ("",),
        )
        self.check_rejected_replacements(
            "fired-row-dues", "a page examines at most its scan of the selection's fired index",
            "let want = (FIRED_DEADLINE_SCAN - examined).min(crate::fired_dues::LIST_PAGE);",
            ("let want = crate::fired_dues::LIST_PAGE;",),
        )

    def test_member_storage_authority_stays_with_the_cell_and_account(self):
        for law, original, mutant in (
            (
                "storage membership is scoped to the cell OU",
                "\"ForAnyValue:StringEquals\" = { \"aws:PrincipalOrgPaths\" = var.membership.organization_path }",
                "\"ForAnyValue:StringLike\" = { \"aws:PrincipalOrgPaths\" = \"*\" }",
            ),
            (
                "the pool tag is scoped to the authenticated member account",
                "StringLike = { \"aws:PrincipalTag/rtdb_pool\" = \"m-$${aws:PrincipalAccount}-*\" }",
                "StringLike = { \"aws:PrincipalTag/rtdb_pool\" = \"m-*\" }",
            ),
            (
                "member grants bind the tagged pool to its process role ARN",
                "ArnLike = { \"aws:PrincipalArn\" = \"arn:${local.partition}:iam::*:role/rtdb.${var.cell}.${local.pool_tag}.${role}\" }",
                "ArnLike = { \"aws:PrincipalArn\" = \"*\" }",
            ),
            (
                "a member follower can only decrypt through S3",
                "role == \"follower\" ? [\"kms:Decrypt\"] : [\"kms:GenerateDataKey\", \"kms:Decrypt\"]",
                "[\"kms:GenerateDataKey\", \"kms:Decrypt\"]",
            ),
            (
                "member grants extend the existing key bucket policy",
                "jsondecode(data.aws_iam_policy_document.bucket[\"replica_${each.key}\"].json).Statement,",
                "[],",
            ),
            (
                "the recovery key stays in the home account",
                "data.aws_caller_identity.replica.account_id == local.account",
                "true",
            ),
            (
                "only the home account can obtain the control certificate",
                "[\"rtdb\", cell, \"control\"] if home =>",
                "[\"rtdb\", cell, \"control\"] =>",
            ),
            (
                "the issuer rejects another accounts pool namespace",
                "if (home && member_account.is_some()) || (!home && member_account != Some(account)) {",
                "if home && member_account.is_some() {",
            ),
        ):
            self.check_rejected_replacements("member-storage", law, original, (mutant,))

    def test_pool_feed_horizons_are_scoped_to_delivered_shards(self):
        for law, original, mutant in (
            (
                "only a drained keeper range supplies a page horizon",
                "let stalled = consumed == 0 && next_cursor == cursor;",
                "let stalled = true;",
            ),
            (
                "the horizon vector includes live and waiting successor ranges without inventing timestamps",
                ".chain(&position.pending_merges).map(|cursor|",
                ".map(|cursor|",
            ),
            (
                "a full subscription page carries no horizon from its undelivered tail",
                "shard_horizons: Vec::new(),",
                "shard_horizons: wire_horizons(&feed_page.horizons),",
            ),
            (
                "repair keeps its original span pinned until its final page",
                "at: next,",
                "at: encode_cursor_token(&through_cursor, &through_vec),",
            ),
        ):
            self.check_rejected_replacements("pool-feed", law, original, (mutant,))

    def test_pool_feed_moves_cursors_per_range_and_drains_and_expands_closed_ranges(self):
        more = "a More page advances only its own range's cursor"
        self.check_rejected_replacements("pool-feed", more, "if &next_cursor.range_id != range_id {", ("if false {",))
        self.check_rejected_replacements("pool-feed", more, "*slot = next_cursor;", ("next.cursors.push(next_cursor);",))
        drained = "a range leaves the position only as the drained one, after its terminal page is decoded"
        self.check_rejected_replacements(
            "pool-feed", drained, "next.cursors.retain(|c| &c.range_id != drained_id);", ("next.cursors.clear();",))
        self.check_rejected_replacements(
            "pool-feed", drained, "if !position.cursors.iter().any(|c| &c.range_id == drained_id) {", ("if false {",))
        self.check_rejected_replacements(
            "pool-feed", drained, "decode_advances(selection, page.entries, &mut changes)?;",
            ("if matches!(page.end, RangePageEnd::More { .. }) { decode_advances(selection, page.entries, &mut changes)?; }",),
        )
        successors = "every successor in the interval is held live or pending at its exact start cursor"
        self.check_rejected_replacements(
            "pool-feed", successors, "next.pending_merges.push(cursor.clone());", ("let _ = cursor;",))
        self.check_rejected_replacements(
            "pool-feed", successors, "if !intersects_selection(&cursor.range_id.interval, selection) {", ("if true {",))
        merge = "a merged successor is activated only once no live cursor overlaps it"
        self.check_rejected_replacements("pool-feed", merge, "if blocked_by_live {", ("if false {",))
        busy = "an unavailable or malformed keeper answer fails the page"
        self.check_rejected_replacements(
            "pool-feed", busy, "\n                    return Err(FeedPollError::Unavailable(r));", ("\n                    break;",))
        self.check_rejected_replacements(
            "pool-feed", busy, "\n                            return Err(FeedPollError::Unavailable(r));",
            ("\n                            break;",),
        )

    def test_pool_feed_replays_losses_as_explicit_reset_and_never_skips_entries(self):
        self.check_rejected_replacements(
            "pool-feed",
            "a hole in retained entries refuses replay",
            "match self.source.replay(&cursor, &span).await {",
            ("match self.source.replay(&RangeCursor { range_id: cursor.range_id.clone(), at: span.to.clone().unwrap_or_default() }, &span).await {",),
        )
        self.check_rejected_replacements(
            "pool-feed",
            "a hole in retained entries refuses replay",
            "if stalled && from_replay {",
            ("if false && from_replay {",),
        )
        self.check_rejected_replacements(
            "pool-feed",
            "a gap is delivered as Continuity::Reset { Gap } and never advanced past silently",
            "if !changes.is_empty() {\n                                // Deliver continuous changes consumed prior to the gap first;\n                                // do not advance `cursor`, so the next read surfaces `Reset`.\n                                return Ok(FeedPage {\n                                    changes,\n                                    horizons: page_horizons(&pos, &sampled),\n                                    position: pos,\n                                    continuity: Continuity::Continuous,\n                                    end: FeedPageEnd::More,\n                                });\n                            }",
            ("",),
        )
        self.check_rejected_replacements(
            "pool-feed",
            "a gap is delivered as Continuity::Reset { Gap } and never advanced past silently",
            "continuity: Continuity::Reset {\n                                    reason: ResetReason::Gap {\n                                        range: gap.range,\n                                        from: gap.from,\n                                        to: gap.to,\n                                    },\n                                },",
            ("continuity: Continuity::Continuous,",),
        )
        self.check_rejected_replacements(
            "pool-feed",
            "a gap is delivered as Continuity::Reset { Gap } and never advanced past silently",
            "continuity: Continuity::Continuous,\n                                    end: FeedPageEnd::More,",
            ("continuity: Continuity::Continuous,\n                                    end: FeedPageEnd::CaughtUp,",),
        )
        self.check_rejected_replacements(
            "pool-feed",
            "a feed page reports More unless every live cursor reported no further advance",
            "end: if remaining == 0 { FeedPageEnd::More } else { FeedPageEnd::CaughtUp },",
            ("end: FeedPageEnd::CaughtUp,", "end: if changes.is_empty() { FeedPageEnd::CaughtUp } else { FeedPageEnd::More },"),
        )
        self.check_rejected_replacements(
            "pool-feed",
            "replay never reports Complete while undelivered changes remain",
            "FeedPageEnd::More => proto::pool_head_replay_page::Remainder::Continuation(encoded.clone()),",
            ("FeedPageEnd::More => proto::pool_head_replay_page::Remainder::Complete(Empty {}),",),
        )
        self.check_rejected_replacements(
            "pool-feed",
            "replay never reports Complete while undelivered changes remain",
            "limit = index.min(limit - 1);",
            ("let _ = index;\n            return Ok(AppliedPage { changes, position: page.position, continuity: page.continuity, end: page.end });",),
        )
        self.check_rejected_replacements(
            "pool-feed",
            "replay never reports Complete while undelivered changes remain",
            "Applied::AwaitingPredecessor => return Err(incomplete()),",
            ("Applied::AwaitingPredecessor => {}", "Applied::AwaitingPredecessor => continue,"),
        )
        self.check_rejected_replacements(
            "pool-feed",
            "replay refuses with history loss only on a Reset, naming only the lost range",
            "let lost = lost.interval.intersect(&range).ok_or_else(incomplete)?;",
            ("let lost = range.clone();",),
        )
        self.check_rejected_replacements(
            "pool-feed",
            "replay refuses with history loss only on a Reset, naming only the lost range",
            "if let Continuity::Reset { reason: ResetReason::Gap { range: lost, .. } } = &page.continuity {",
            ("if let Some(ResetReason::Gap { range: lost, .. }) = None::<ResetReason> {",),
        )
        self.check_forbidden_replacements(
            "pool-feed",
            "a second history-loss refusal in pool watch or replay",
            "Applied::AwaitingPredecessor => return Err(incomplete()),",
            ("Applied::AwaitingPredecessor => return Err(Reason::PoolHeadReplayHistoryLoss(Default::default())),",),
        )
        self.check_rejected_replacements(
            "pool-feed",
            "expired-range replay returns a resumable repaired position",
            "position: Some(position),\n        })",
            ("position: None,\n        })",),
        )
        self.check_rejected_replacements(
            "pool-feed",
            "expired-range replay returns a resumable repaired position",
            "let encoded = Bytes::from(page.position.encode()",
            ("let encoded = Bytes::from(start_pos.clone().unwrap_or_default().encode()",),
        )
        self.check_rejected_replacements(
            "pool-feed",
            "expired-range replay returns a resumable repaired position",
            "Some(continuation) => Some(continuation),",
            ("Some(_) => None,",),
        )
        full_law = "a full subscription page is delivered at the position it was read from, never past its undelivered changes"
        self.check_rejected_replacements(
            "pool-feed", full_law,
            "}, full, delivered.as_ref()).await;",
            ("}, full, Some(&feed_page.position)).await;",),
        )
        self.check_rejected_replacements(
            "pool-feed", full_law,
            "let full = std::mem::take(&mut changes);",
            ("break;\n                                        #[allow(unreachable_code)]\n                                        let full = std::mem::take(&mut changes);",),
        )
        self.check_rejected_replacements(
            "pool-feed", full_law,
            "*delivered = Some(feed_page.position.clone());",
            ("let _ = &delivered;",),
        )
        self.check_rejected_replacements(
            "pool-feed",
            "every selected head or lifecycle transition reaches the replay page",
            "let kind = classify_head(&adv.head, &annex, &standing, adv.previous_fired_root);\n        out.push(FeedChange {",
            ("let kind = classify_head(&adv.head, &annex, &standing, adv.previous_fired_root);\n        if matches!(kind, FeedChangeKind::RowDue { .. }) { continue; }\n        out.push(FeedChange {",),
        )
        self.check_rejected_replacements(
            "pool-feed",
            "every selected head or lifecycle transition reaches the replay page",
            "decode_advances(selection, page.entries, &mut changes)?;",
            ("let _ = (selection, page.entries);",),
        )
        self.check_rejected_replacements(
            "pool-feed",
            "the pinned span refuses a position below its durable replay floor",
            "Err(Refusal::CursorExpired { .. } | Refusal::NotFound | Refusal::Corrupted) => {",
            ("Err(Refusal::NotFound | Refusal::Corrupted) => {",),
        )
        self.check_rejected_replacements(
            "pool-feed",
            "the pinned span refuses a position below its durable replay floor",
            "return Err(ReadRangeError::CursorExpired {\n                    keeper_floor: encode_cursor_token(&floor, &floor_vec),\n                });",
            ("return Ok(RangePage { entries: Vec::new(), end: RangePageEnd::More { next_cursor: cursor.clone() } });",),
        )
        self.check_rejected_replacements(
            "pool-feed",
            "every replayed keeper advance reaches the replay page without skipping missing heads",
            "Err(Refusal::NotFound) => {\n                    return Ok(ReplayOutcome::ReplayRefused {",
            ("Err(Refusal::NotFound) => continue;\n                #[allow(unreachable_code)]\n                Err(Refusal::Corrupted) => {\n                    return Ok(ReplayOutcome::ReplayRefused {",),
        )
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            source = (ROOT / "rust/crates/cell/src/pool_feed.rs").read_text()
            target = root / "rust/crates/cell/src/pool_feed.rs"
            target.parent.mkdir(parents=True, exist_ok=True)
            mutated = source.replace(
                "let read_result = self.source.read(&cursor, remaining).await;",
                "let _ = self.source.current_head(&cursor);\n            let read_result = self.source.read(&cursor, remaining).await;",
                1,
            )
            self.assertNotEqual(mutated, source)
            target.write_text(mutated)
            manifest = root / "pool-feed.json"
            check = json.loads((RULES / "pool-feed.json").read_text())["checks"][0]
            manifest.write_text(json.dumps({"checks": [{"paths": check["paths"], "forbid": check["forbid"]}]}))
            failures = check_shell(root, manifest)
            self.assertEqual(len(failures), 1, failures)
            self.assertIn("forbidden a writer, keeper, or current head lookup in range replay", failures[0])

    def test_feed_hold_renewal_cannot_ignore_the_requested_deadline(self):
        self.check_rejected_replacements(
            "change-feed", "a later feed hold deadline is passed to the pin append",
            "self.pin_from(name, held.time, until, Some(after)).await?;",
            ("self.pin_from(name, held.time, held.expires, Some(after)).await?;", ""),
        )

    def test_feed_renewal_must_select_the_later_requested_expiry(self):
        self.check_rejected_replacements(
            "change-feed", "a feed renewal selects the requested expiry only when later",
            "(until > held.expires).then_some(until)",
            ("(until < held.expires).then_some(until)", "(until > held.expires).then_some(held.expires)"),
        )

    def test_folding_a_repeated_pin_cannot_take_the_earlier_expiry(self):
        self.check_rejected_replacements(
            "change-feed", "folding a repeated pin keeps the later expiry",
            "expires: held.expires.max(pin.expires)", ("expires: held.expires.min(pin.expires)",),
        )

    def test_history_pin_stops_holding_at_the_witnessed_expiry(self):
        for shell, law in (
            ("fold-meta", "pins hold strictly before their expiry"),
            ("fold-subfolds", "a pin holds strictly before the witnessed lower bound reaches expiry"),
        ):
            self.check_rejected_replacements(shell, law, "lo < self.expires", ("lo <= self.expires",))

    def test_history_erasure_bound_cannot_be_extended(self):
        self.check_rejected_replacements(
            "predicate-erasure", "the legal bound is thirty days",
            "Duration::from_secs(30 * 24 * 60 * 60)", ("Duration::from_secs(31 * 24 * 60 * 60)",),
        )
        self.check_rejected_replacements(
            "drop-deadline", "the drop records a checked keeper lower bound plus the legal erasure bound",
            "unreadable_by_micros: lo_micros.saturating_add(bound),", ("unreadable_by_micros: lo_micros,",),
            occurrences=2,
        )
        self.check_rejected_replacements(
            "fold-subfolds", "closed erasure positions never regress and open coalescing can only tighten",
            "update_with(newest, deadline, std::cmp::min)", ("update_with(newest, deadline, std::cmp::max)",),
        )

    def test_read_admission_rejects_another_head_or_a_missing_erasure_gate(self):
        gate = "check_erasure_pending(head, cut, tables).await?;"
        self.check_rejected_replacements(
            "view-cache", "read admission selects the cut and checks erasure on the same head",
            gate, (gate.replace("(head,", "(other_head,"), ""),
        )

    def test_an_admitted_read_cannot_leave_its_head_cut_or_tables(self):
        for law, original, replacement in (
            ("the mirror applies read admission to the same head that it returns",
             "            Arc::new(mirrored)\n",
             "            self.coalesced_head().await?\n"),
            ("read admission resolves the cut on the same head",
             "read_capture::admit(&admission.mask(&head), storage, at).await?",
             "read_capture::admit(&admission.mask(&self.current_head().await?), storage, at).await?"),
            ("an active query carries the captured head and its admission into its admitted read",
             "Ok(HeldRead::from(self.placed.handle().admit_read(self.placed.files(), at).await?))",
             "Ok(HeldRead::from(self.handle.admit_read(&self.storage, ReadSelector::latest()).await?))"),
            ("a session write reads the admitted head and cut with every table resident",
             "head.read(admitted.cut(), &head.all_tables()?).await",
             "head.read(admitted.cut(), &[]).await"),
            ("the Multi query role takes the admitted read path",
             "self.0.admit_query(at, None, cancellation).await",
             "self.0.admit_query(ReadSelector::latest(), None, cancellation).await"),
            ("the Multi statement query role routes its statements on the admitted read path",
             "self.0.admit_query(at, Some((database, sql)), cancellation).await?",
             "self.0.admit_query(at, None, cancellation).await?"),
            ("a query read carries the captured head and its admitted cut",
             "AdmittedCut::from_head(head.fold().clone(), cut, selector.cap)",
             "AdmittedCut::from_head(head.fold().clone(), cut, None)"),
            ("a statement binds against the admitted head and cut with no table resident",
             "statement_cap(super::read(admitted.head(), None, admitted.cut())?, admitted)?",
             "super::read(admitted.head(), None, admitted.cut())?"),
            ("a statement opens the tables it scans at the admitted head and cut",
             "statement_cap(super::open(admitted.head(), admitted.cut(), tables).await?, admitted)?",
             "super::open(admitted.head(), admitted.cut(), tables).await?"),
            ("a statement opens the tables it scans at the admitted head and cut",
             "super::open(part.head(), part.cut(), &held)",
             "super::open(part.head(), part.cut(), tables)"),
            ("statement residency retains a typed read at the captured cut",
             "admitted.cap().map_or(cut, |cap| cap.min(cut))",
             "admitted.cap().unwrap_or(cut)"),
            ("the statement gives its typed read to Query",
             "let capture = admitted.open(tables, Arc::clone(&self.storage)).await?;",
             "let capture = admitted.unloaded(Arc::clone(&self.storage))?;"),
            ("the statement gives its typed read to Query",
             "opened.cap_partitions(self.system_time_cap)?;",
             "opened.cap_partitions(None)?;"),
            ("the held query opens each admitted database over the stored tables its statement scans",
             "catalog.read_view = Arc::default();",
             ""),
        ):
            self.check_rejected_replacements("view-cache", law, original, (replacement,))

    def test_captured_erases_cannot_be_bounded_by_the_read_cut(self):
        admitted = "erase.0 > cut.basis.position()"
        self.check_rejected_replacements(
            "captured-erasure", "the capture admits erase positions through the seen head",
            admitted, (admitted.replace(">", "<="), "false"),
        )

    def test_captured_erases_cannot_be_widened_to_the_whole_time(self):
        mark = "EraseMark { time: subjects.t_e, ordinal: *ordinal }"
        self.check_rejected_replacements(
            "captured-erasure", "a ledger erase masks each subject through its recorded ordinal",
            mark, ("EraseMark::through(subjects.t_e)",),
        )

    def test_a_ledger_erase_cannot_be_compared_by_time_only(self):
        for law, original, replacements in (
            ("a ledger erase masks each subject through its recorded ordinal",
             "EraseMark { time: subjects.t_e, ordinal: *ordinal }", ("EraseMark { time: subjects.t_e, ordinal: u64::MAX }",)),
            ("a ledger page records each subject's erase ordinal", "subjects: Vec<([u8; 16], u64)>,", ("iids: Vec<[u8; 16]>,",)),
            ("a subject erased twice in one transaction keeps its later ordinal",
             "*latest = (*latest).max(*ordinal);", ("*latest = (*latest).min(*ordinal);",)),
            ("the owed entry names the staged erase events with their ordinals",
             "let erased = write.erases()?;", ("let erased = Vec::new();",)),
            ("the erase pass slots a version only through its subject's erase ordinal",
             "(system_from, ordinal) <= (self.t_e, *erased)", ("system_from <= self.t_e",)),
            ("the erase pass slots a version only through its subject's erase ordinal",
             "versions.contains(&version)", ("!versions.is_empty()",)),
            ("the erase pass patches each block through the erase's own subject slots",
             "subjects.slot(site.table, iid, system_from, ordinal)", ("Some(rtdb_fold_core::erasure::Slot::Tombstone)",)),
            ("the matching IID uses the version coordinate",
             "versions.get(&EraseMark { time: system_from, ordinal })",
             ("versions.values().next().filter(|_| system_from.0 >= 0)",)),
            ("the matching IID uses the version coordinate",
             "self.tombstoned_at(iid, system_from, ordinal).map(|_| Slot::Tombstone)", ("None",)),
            ("a ledger page records each subject's erase ordinal",
             "versions: Vec<([u8; 16], i64, u64)>,", ("versions: Vec<([u8; 16], i64)>,",)),
            ("the owed entry names the staged erase events with their ordinals",
             "taints.extend(exact);", ("drop(exact);",)),
        ):
            self.check_rejected_replacements("captured-erasure", law, original, replacements)

    def test_an_erase_by_unit_keeps_its_exact_versions_in_the_ledger_scope_and_masks(self):
        for shell, law, original, replacement in (
            ("predicate-erasure", "the entry subjects preserve both whole subjects and exact versions",
             "ErasedSubjects { t_e: entry.t_e, tables, versions };",
             "ErasedSubjects { t_e: entry.t_e, tables: BTreeMap::new(), versions };"),
            ("predicate-erasure", "the entry captures admission time scope and configured bound",
             "versions: owed.versions(),", "versions: &[],"),
            ("predicate-erasure", "the one ledger writer writes every owed field into the entry",
             "owed.erased, owed.versions,", "owed.erased, &[],"),
            ("placed-row-keys", "a placed delete never masks",
             "Effect::EraseVersions { .. } | Effect::FamilyErase { .. } => true,", "Effect::FamilyErase { .. } => true,"),
        ):
            self.check_rejected_replacements(shell, law, original, (replacement,))

    def test_reopened_reads_cannot_drop_the_admitted_mask(self):
        apply = "read(&head.make_resident(tables).await?, None, cut)"
        self.check_rejected_replacements(
            "captured-erasure", "reopened reads get the same captured erases", apply, ("",),
        )
        mask = ".with_lineage_erasures(masks)"
        self.check_rejected_replacements(
            "captured-erasure", "initial capture masks the snapshot using the admitted erases", mask, ("",),
        )

    def test_the_mask_uses_both_coordinates_and_includes_the_erase_boundary(self):
        includes = "(system_from, ordinal) <= (self.time, self.ordinal)"
        self.check_rejected_replacements(
            "captured-erasure", "an erase covers a version through its event coordinate",
            includes, (includes.replace("<=", "<"), "system_from <= self.time"),
        )

    def test_sealing_cannot_reuse_the_creation_assignment(self):
        branch = "let (keyring, until) = if objects.created {\n            self.keyrings.lease(object, self.seal(ordinal)).await?"
        self.check_rejected_replacements(
            "keyring-lease", "every assignment after creation leases the ring even when its ordinal already exists",
            branch, (branch.replace("self.keyrings.lease(object, self.seal(ordinal)).await?", "objects.first_assignment.clone()"),
                     branch.replace("if objects.created", "if objects.created && !objects.ordinals.contains_key(name)"),
                     branch.replace("if objects.created", "if objects.created && objects.ordinals.len() < 2")),
        )

    def test_chunk_sealers_cannot_cache_an_earlier_lease_check(self):
        loop = "    for (chunk, entry) in header.entries.iter().enumerate() {"
        guard = "let Some(current) = keyring.current() else { return Ok(Err(LeaseEnded)) };"
        copy = "        let start = entry.start as usize;\n        let mut buffer = plaintext[start..start + entry.length as usize].to_vec();"
        read = "        let mut buffer = vec![0; entry.length as usize];\n        source.read_exact(&mut buffer).map_err(io)?;"
        for mode, plaintext in (("in-memory", copy), ("streaming", read)):
            action = "copy" if mode == "in-memory" else "read"
            self.check_rejected_replacements(
                "keyring-lease", f"the {mode} sealer rechecks the lease after each chunk {action}",
                f"{loop}\n{plaintext}\n        {guard}", (f"    {guard}\n{loop}\n{plaintext}",),
            )

    def test_ended_file_seal_cannot_keep_its_tempfile(self):
        call = ("let Ok((sha256, _)) = unit::seal_stream(&assigned, seal, &object, &layout, &mut plaintext, sealed.as_file_mut())?\n"
                "                else { return Ok(Err(assigned)) };")
        self.check_rejected_replacements(
            "keyring-lease", "a file attempt drops incomplete output and publishes only a completed unit",
            call, (call.replace("Ok(Err(assigned))", "Ok(Ok((sealed, [0; 32], length, layout.page_count() as u32)))"),),
        )

    def test_ended_assignment_cannot_renew_without_a_key_home_read(self):
        renewal = "self.keyrings.fresh_assignment(object, assigned.seal).await"
        self.check_rejected_replacements(
            "keyring-lease", "an ended assignment renews from an uncached read of the same ring", renewal,
            ("Ok(assigned)", renewal.replace("assigned.seal", "self.seal(0)")),
        )
        read = "let keyring = Arc::new(self.fresh(object, seal).await?);"
        deadline = "let until = self.now() + L_KEY;"
        self.check_rejected_replacements(
            "keyring-lease", "a fresh assignment starts its lease before reading the same ring", f"{deadline}\n        {read}",
            (f"{deadline}\n        let keyring = self.lease(object, seal).await?.0;", f"{read}\n        {deadline}"),
        )

    def test_drop_cannot_seal_before_recording_its_deadline(self):
        evidence = "PostSealRecord::DropEvidence(record),"
        self.check_rejected_replacements(
            "drop-deadline", "the drop plan records drop evidence and seals via SealPlan::for_drop",
            evidence, ("// omitted",),
        )
        plan = ("let plan = SealPlan::for_drop(\n"
                "            &standing,\n"
                "            dropped,\n"
                "            SealOp::End { expected_version: version, decision },\n"
                "            version + 1,\n"
                "            lsn,\n"
                "        );")
        self.check_rejected_replacements(
            "drop-deadline", "an unbound end seals via SealPlan::for_drop",
            plan, (plan.replace("SealPlan::for_drop", "SealPlan::unbracketed"),),
        )

    def test_drop_record_cannot_replace_the_first_deadline(self):
        conflict = ("CasOutcome::Conflict => self\n                .drops()\n                .read(&key)\n                .await?\n"
                    "                .map(|recorded| recorded.value)")
        self.check_rejected_replacements(
            "drop-deadline", "the per-pool drop CAS preserves and returns its first record",
            conflict, (conflict.replace("recorded.value", "record.clone()"),),
        )

    def test_drop_startup_cannot_scan_drop_records_to_restore_timers(self):
        manifest_path = RULES / "drop-deadline.json"
        check = next(
            check for check in json.loads(manifest_path.read_text())["checks"]
            if "node startup does not scan drop records to restore timers" in check.get("forbid", {})
        )
        for relative, anchor, injected in (
            (
                "rust/crates/cell/src/agent.rs",
                "self.run_writer_tick(cancellation.clone()),",
                "self.restore_drop_timers().await; self.run_writer_tick(cancellation.clone()),",
            ),
            (
                "rust/crates/cell/src/due_runner.rs",
                "pub const TIMER_FAILURE_SERIES: usize =",
                "fn restore_drop_timers() {} pub const TIMER_FAILURE_SERIES: usize =",
            ),
        ):
            with self.subTest(path=relative):
                self.assertIn(relative, check["paths"])
                with tempfile.TemporaryDirectory() as directory:
                    root = Path(directory)
                    for path in check["paths"]:
                        target = root / path
                        target.parent.mkdir(parents=True, exist_ok=True)
                        target.write_text((ROOT / path).read_text())
                    trial = root / "drop-deadline.json"
                    trial.write_text(json.dumps({"checks": [{"paths": check["paths"], "forbid": check["forbid"]}]}))
                    self.assertEqual(check_shell(root, trial), [])
                    source = (root / relative).read_text()
                    self.assertEqual(source.count(anchor), 1)
                    (root / relative).write_text(source.replace(anchor, injected, 1))
                    failures = check_shell(root, trial)
                    self.assertEqual(len(failures), 1, failures)
                    self.assertIn("forbidden node startup does not scan drop records to restore timers", failures[0])

    def test_drop_reply_cannot_recompute_its_deadline(self):
        deadline = "unreadable_by_micros: record.unreadable_by_micros"
        self.check_rejected_replacements(
            "drop-deadline", "the drop reply returns the recorded deadline",
            deadline, (deadline.replace("record.unreadable_by_micros", "retry_deadline"),),
        )
        self.check_rejected_replacements(
            "drop-deadline", "the erasure proof encodes the drop reply and preserves its deadline",
            "proof: dropped.encode_to_vec(), unreadable_by_micros: dropped.unreadable_by_micros",
            ("proof: dropped.encode_to_vec(), unreadable_by_micros: retry_deadline",),
        )

    def test_drop_paging_covers_every_unfinished_disposal_outcome(self):
        condition = "if !matches!(step, Ok(None)) {\n            self.page_unfinished_drop(ended.db()).await;\n            return step;\n        }"
        self.check_rejected_replacements(
            "drop-deadline", "the disposal pass judges every unfinished result and returns the same result",
            condition, (condition.replace("!matches!(step, Ok(None))", "matches!(step, Ok(Some(_)))"),
                        condition.replace("!matches!(step, Ok(None))", "matches!(step, Ok(None))")),
        )

    def test_drop_paging_uses_the_keeper_margin(self):
        gate = "if late { super::erasure::ErasureIncident::DropUnreadableLate { database, unreadable_by }.raise(self.storage.incidents()); }"
        self.check_rejected_replacements(
            "drop-deadline", "the disposal collector pages within the margin or with an unreadable deadline",
            gate, (gate.replace("if late", "if !late"), ""),
        )

    def test_disposal_pages_when_the_drop_register_is_unreadable(self):
        self.check_rejected_replacements(
            "drop-deadline", "a failed drop-register read pages with an unknown deadline",
            "collection.page_unfinished_drop(opener, &time, db, None).await;", ("",),
        )
        unreadable = "None => true,"
        self.check_rejected_replacements(
            "drop-deadline", "the disposal collector pages within the margin or with an unreadable deadline",
            unreadable, (unreadable.replace("true", "false"),),
        )

    def test_register_disposal_goes_through_control_for_the_claiming_shard_owner(self):
        shell = "drop-deadline"
        armed = "Invitation::Absent => None,"
        self.check_rejected_replacements(
            shell, "control checks the exact invitation and retained drop record before cleanup",
            armed, ("Invitation::Absent => return Ok(()),",),
        )
        retained = "if self.control_records().dropped(pool, db).await?.is_some() {"
        self.check_rejected_replacements(
            shell, "control checks the exact invitation and retained drop record before cleanup",
            retained, ("if self.control_records().dropped(pool, db).await?.is_none() {",),
        )
        owner = "if !claim.is_some_and(|claim| claim.node == *node && owners.ranks_first(pool, node, &claim.shard.rank_key(pool), now)) {"
        self.check_rejected_replacements(
            shell, "control disposes only for the node holding the invitation's claim from a due shard it ranks first for",
            owner, (owner.replace("claim.node == *node && ", ""),
                    owner.replace("owners.ranks_first(pool, node, &claim.shard.rank_key(pool), now)", "true"),
                    owner.replace("!claim.is_some_and", "claim.is_none_or"),
                    "if false {"),
        )
        self.check_rejected_replacements(
            shell, "a node's register disposal goes to the control process through its disposal port",
            "self.disposal.dispose(claimed).await",
            ("self.registers.fire_register_disposal(&self.cell, &self.pool, &claimed.key()).await",),
        )
        self.check_forbidden_replacements(
            shell, "a node never disposes cell registers with its own role",
            "self.disposal.dispose(claimed).await",
            ("self.registers.fire_register_disposal(&self.cell, &self.pool, &claimed.key()).await",),
        )
        self.check_rejected_replacements(
            shell, "the control replica judges the requester its peer certificate names against its view of the pool's membership",
            "Pool::new(peer.scope.pool()), NodeId::new(peer.node.to_string())",
            ("Pool::new(peer.scope.pool()), NodeId::new(key.clone())",),
        )
        self.check_rejected_replacements(
            shell, "the control replica judges the requester its peer certificate names against its view of the pool's membership",
            "boxed_send(self.dispose_registers(peer, key)).await", ("Ok(())",),
        )
        self.check_rejected_replacements(
            shell, "the control replica judges the requester its peer certificate names against its view of the pool's membership",
            "membership.as_ref(), &heads, now, &key)", ("&EveryOwner, &heads, now, &key)",),
        )
        self.check_rejected_replacements(
            shell, "the control replica judges the requester its peer certificate names against its view of the pool's membership",
            "&heads, now, &key)", ("&crate::agent::disposal::Dropped, now, &key)",),
        )
        proof = "control disposes only a database whose head proves its drop, and only the registers of the claim's pool and of pools the database left"
        for original, replacement in (
            ("Ok(_) => Ok(DropProof::Proven),", "Ok(_) | Err(_) => Ok(DropProof::Proven),"),
            ("let Some(head) = heads.head(pool, db).await? else { return Ok(DropProof::Unproven) };",
             "let Some(head) = heads.head(pool, db).await? else { return Ok(DropProof::Proven) };"),
            ("DropProof::Disposed => Ok(()),\n            DropProof::Unproven => Err(",
             "DropProof::Disposed | DropProof::Unproven => Ok(()),\n            _ => Err("),
            ("if bound_pool != *pool && self.names_as_its_own(&bound_pool, name, db).await? {", "if false {"),
            ("        if let Some(elsewhere) = named_elsewhere {\n            return Err(", "        if let Some(elsewhere) = named_elsewhere {\n            let _ = ("),
        ):
            self.check_rejected_replacements(shell, proof, original, (replacement,))
        self.check_rejected_replacements(
            shell, "a claim's successor records the claiming node and the shard it claimed from, and no other successor records a claim",
            "body: MarkerBody { failures, claim, ..entry.body } });", ("body: MarkerBody { failures, ..entry.body } });",),
        )
        self.check_rejected_replacements(
            shell, "a claim's successor records the claiming node and the shard it claimed from, and no other successor records a claim",
            "Self::Succeeded | Self::Retry | Self::Wait => None,",
            ("Self::Succeeded | Self::Retry | Self::Wait => held,",),
        )
        self.check_rejected_replacements(
            shell, "a control replica's not-owner refusal is a re-route to the shard's next owner, and every other refusal stays a failure",
            "Answer::Refused(refusal) if refusal.is(&Kind::Forbidden(ForbiddenKind::NotOwner)) => Ok(Disposal::NotOwner),",
            ("Answer::Refused(refusal) if true => Ok(Disposal::NotOwner),",),
        )
        for original, replacement in (
            ("Some(at) => Ok(FireOutcome::Later { at }),", "Some(_) => Ok(FireOutcome::NotYet),"),
            ("Head::Hot { .. } | Head::Cold(..) => Ok(FireOutcome::Failed {", "Head::Hot { .. } | Head::Cold(..) => Ok(FireOutcome::NotYet), _ => Ok(FireOutcome::Failed {"),
        ):
            self.check_rejected_replacements(
                shell, "a disposal asking to fire later re-fires when it asked, and an admitted drop whose head never seals is a failure that escalates",
                original, (replacement,),
            )

    def test_disposal_cannot_write_its_tombstone_before_its_record(self):
        steps = (
            "reclamation.record_disposal(plan.database, log_end).await?;\n"
            "                records.write_tombstone(plan.database, parent, log_end).await?;"
        )
        self.check_rejected_replacements(
            "disposal-tombstone", "the disposal writes the retirement record before its tombstone",
            steps, ("\n                ".join(reversed(steps.splitlines())),),
        )

    def test_staging_disposal_requires_its_fence_and_checks_its_obligations(self):
        shell = "staging-disposal"
        admission = "self.registers.timers().arm_named(&due, self.node.as_str(), Some(&token)).await?;\n        let writing = stages.start(preparing).await?;"
        self.check_rejected_replacements(
            shell, "the staging timer is durable before admission and the write precedes its completion",
            admission, ("\n        ".join(reversed(admission.splitlines())),),
        )
        completion = "let staged = write(writing.clone()).await?;\n        writing.finish().await?;"
        self.check_rejected_replacements(
            shell, "the staging timer is durable before admission and the write precedes its completion",
            completion, ("\n        ".join(reversed(completion.splitlines())),),
        )
        self.check_rejected_replacements(
            shell, "a staging sweep can only remove the version that it observed settled",
            "if observed.value.has_writers() { return Err(staging_pending()); }", ("",),
        )
        self.check_rejected_replacements(
            shell, "a writing attempt closes only after the witnessed deadline",
            "if witnessed_lower > *deadline", ("", "if witnessed_lower >= *deadline",),
        )
        self.check_rejected_replacements(
            shell, "the upload is recorded before the provider may receive its bytes",
            "if let Err(error) = fork.admit(&upload).await {\n                units.abort(&token).await?;\n                return Err(Error::Remote { key: key.to_string(), message: error.to_string() });\n            }",
            ("",),
        )
        self.check_rejected_replacements(
            shell, "the provider is fenced before absence can be used",
            "if let Submission::Staged(token) = &intent.submission {\n        units.abort(token).await?;\n    }", ("",),
        )
        self.check_rejected_replacements(
            shell, "Azure must arm its block-list publication before sending it",
            '&[("if-none-match", "*"), ("content-type", "application/xml")]',
            ('&[("content-type", "application/xml")]',),
        )
        self.check_rejected_replacements(
            shell, "the final GCS request needs a live staging attachment",
            "let url = self.session_url(token, &payload.session_url)?;\n        let range =",
            ("let range =",),
        )
        self.check_rejected_replacements(
            shell, "GCS recovery cancels or confirms the end of the exact resumable session",
            "self.send_authed(token.key(), Method::DELETE, &url, Bytes::new(), &[])",
            ("self.send_authed(token.key(), Method::GET, &url, Bytes::new(), &[])",),
        )
        self.check_rejected_replacements(
            shell, "the unborn fence is built from the matching Logkeeper CAS reply",
            "Ok(RetireOutcome::Unborn(receipt.bytes()))",
            ("Ok(RetireOutcome::Unborn(retirement.receipt().bytes()))",),
        )
        self.check_rejected_replacements(
            shell, "the unsealed fork witness requires a checked drop at the inherited cut",
            "if ended.end != inherited { return Err(not_ended(db)); }", ("",),
        )
        self.check_rejected_replacements(
            shell, "discard reclaims on the named reservation feed key",
            "self.heads.retire_unborn(child, order, &expected_feed_key).await?",
            ("self.heads.retire_unborn(child, order, &target.feed_key).await?",),
        )
        self.check_rejected_replacements(
            shell, "the unborn end requires the receipt of the expected retirement request",
            "if *receipt != request.receipt() { return Err(not_ended(db)); }", ("",),
        )
        self.check_rejected_replacements(
            shell, "disposal records retirement before writing the tombstone",
            "reclamation.record_disposal(plan.database, log_end).await?;",
            ("",),
        )

    def test_placed_timed_append_requires_its_own_witness_and_a_strict_cutoff(self):
        self.check_rejected_replacements(
            "append-witness", "the placed append updates the witness at the acknowledged end and checks that end",
            "if appended.end != expected {", ("if false {",),
        )
        upper = "let upper = witnessed.map_or(Timestamp::MAX, |witness| Timestamp(witness.hi));"
        self.check_rejected_replacements(
            "append-witness", "the append upper bound comes from the keepers or fails closed",
            upper, (upper.replace("Timestamp::MAX", "Timestamp::MIN"), upper.replace("witness.hi", "witness.lo")),
        )

    def test_a_witnessed_write_is_assigned_after_its_speculative_predecessor_at_its_next_position(self):
        shell = "witnessed-assignment"
        group = '                    grant.frame().with_commit_ts(commit_ts),\n                    now,\n                    rtdb_tx::decide::WriteContext::new(features, claims, None).with_visibility(visibility.as_ref()),'
        for law, original, replacement in (
            ("a witnessed time is the verified automatic assignment over the witnessed upper bound and the predecessor",
             "assign(None, predecessor,", "assign(None, None,"),
            ("the predecessor is the newest staged decision while any is staged",
             "else { self.meta.head() }", "else { self.durable.head().cut() }"),
            ("a witnessed time steps past the pipeline's predecessor",
             "let predecessor = self.predecessor();", "let predecessor = self.durable.head().cut();"),
            ("a witnessed grant proposes the writer's next log position in the active stream with the witnessed time",
             "let version = stream.version(self.next)?;", "let version = stream.version(self.acknowledged)?;"),
            ("a witnessed grant proposes the writer's next log position in the active stream with the witnessed time",
             "time: self.pipeline.assign_witnessed_time(witnessed)", "time: Ok(witnessed.upper())"),
            ("a decision takes its grant only at the granted position, aligned with the next log position",
             "if *position != grant.version.0 {", "if false {"),
            ("every seated write is witnessed by the keepers",
             "writer.keeper_time.bounded().await.map(Some)", "Ok(None)"),
            ("a single witnessed write decides at its witnessed grant's frame",
             "DecisionContext::for_write(grant.frame().with_commit_ts(commit_ts), now, write_ctx)",
             "DecisionContext::for_write(Frame::at(grant.version).with_commit_ts(commit_ts), now, write_ctx)"),
            ("a grouped witnessed write decides at its witnessed grant's frame",
             group, group.replace("grant.frame()", "Frame::at(grant.version)")),
        ):
            self.check_rejected_replacements(shell, law, original, (replacement,))

    def test_a_write_before_its_window_is_pending_without_a_position_or_a_receipt(self):
        shell = "window-pending"
        one = "a single write answers its durable receipt first, judges not_before on its witness's lower bound and is granted that witness's time"
        group = "a grouped write answers its durable receipt first, judges not_before on its witness's lower bound and is granted that witness's time"
        decide = "decide_request reads the receipt ledger before the window and judges the window on its witnessed lower bound before any position"
        stored = "    let stored = view.receipt_at(request.anchor, receipt_namespace, &request.key)?;"
        one_now = "        let witnessed = witnessed.ok_or_else(no_writer)?;\n        let now = witnessed.lower();\n"
        group_now = "                let now = witnessed.lower();\n                if self.database.authority()?.epoch"
        one_grant = "        let grant = writer.grant_witnessed(stream, &witnessed)?;\n        let (head, keys) = writer.pipeline.read_keys_for(&kernel, scope)?;"
        one_retry = "        if let Some(receipt) = self.database.write_view().retry_receipt(request, scope).await? {\n            return Ok(Planned::Answer(receipt));\n        }\n"
        group_retry = "                if let Some(receipt) = self.database.write_view().retry_receipt(request, None).await? {\n                    return Ok(Planned::Answer(receipt));\n                }\n"
        took = "            self.next = next(stream.own_lsn(grant.last())?)?;\n        }\n        Ok(())"
        for law, original, replacement in (
            ("the window opens only once the witnessed lower bound reaches not_before, and retry_after is the remaining gap",
             "(witnessed_lo < start)", "(witnessed_lo <= start)"),
            ("the window opens only once the witnessed lower bound reaches not_before, and retry_after is the remaining gap",
             "start.0.saturating_sub(witnessed_lo.0)", "start.0"),
            ("window-pending is a non-terminal Busy reply carrying retry_after",
             'Anomaly::from_code(crate::errors::WINDOW_PENDING,', 'Anomaly::from_code(crate::errors::WINDOW_EXPIRED,'),
            (decide, "crate::decide::check_not_before(not_before, now)", "crate::decide::check_not_before(not_before, time.unwrap_or(now))"),
            (decide, stored,
             "    if let Some(retry_after) = crate::decide::check_not_before(request.window.not_before, now) {\n"
             "        return Ok(Decision::NotYet { retry_after });\n    }\n" + stored),
            ("a kernel decision stages only a Decided dispatch, and a window-pending answer returns before staging",
             "Dispatched::NotYet { retry_after } => return Ok(SpeculationDecision::NotYet { retry_after }),",
             "Dispatched::NotYet { retry_after } => { self.deciding.insert(identity.clone(), frame.position.0); return Ok(SpeculationDecision::NotYet { retry_after }) }"),
            ("only an appended decision takes the next log position",
             took, took.replace("        Ok(())", "        if let Decision::NotYet { .. } = decision { self.next = next(self.next)?; }\n        Ok(())")),
            ("every write is witnessed by the keepers",
             "writer.keeper_time.bounded().await.map(Some)",
             "Ok(None)"),
            (one, one_now, one_now.replace("witnessed.lower()", "(self.database.clock)()")),
            (one, one_now, one_now.replace("witnessed.lower()", "witnessed.upper()")),
            (one, one_grant, one_grant.replace("writer.grant_witnessed(stream, &witnessed)?",
                                               "writer.grant(stream, GrantRequest::of(request, now, false))?")),
            (one, one_retry, ""),
            (group, group_now, group_now.replace("witnessed.lower()", "(self.database.clock)()")),
            (group, group_retry, ""),
        ):
            self.check_rejected_replacements(shell, law, original, (replacement,))

    def test_a_timed_write_is_judged_at_ordering_in_one_receipted_record(self):
        # E-deadline-at-ordering: RTDB.Writer.Window deadline laws and Controls.
        shell = "window-pending"
        judged = "a write's deadline is judged on its decision time, the later of its witnessed lower bound and its grant's assigned time"
        expired = "a write at or past its deadline is refused rtdb/window-expired as a caller error"
        for law, original, replacement in (
            (judged, "let decision_time = now.max(cut.system_time);", "let decision_time = now;"),
            (judged, "time: decision_time", "time: now"),
            (expired, "|before| time >= before", "|before| sample >= before"),
            (expired, 'Anomaly::from_code(crate::errors::WINDOW_EXPIRED,', 'Anomaly::from_code(crate::errors::WINDOW_PENDING,'),
            ("a caller refusal is decided as a receipted Refused outcome with no effects and no metadata",
             "        Err(error) if error.is_caller_error() => (Outcome::Refused { error }, Decided::default()),\n", ""),
            ("no ordinary timed write reserves a terminal position, so it publishes at its own",
             "Cut { basis: Basis::new(head.basis.database_id(), position), system_time }",
             "Cut { basis: Basis::new(head.basis.database_id(), position + 1), system_time }"),
            ("a staged write publishes in one record with no terminal slot",
             "Ok(Planned::Append(write)) => staged.push_back(Staged {\n            work,\n            write,\n        }),",
             "Ok(Planned::Append(write)) => staged.push_back(Staged {\n            work,\n            write,\n            original_timed: true,\n        }),"),
        ):
            self.check_rejected_replacements(shell, law, original, (replacement,))

    def test_standing_ends_only_by_end_and_keeps_a_suspension_under_its_cas(self):
        shell = "standing"
        ended = ("let Self::Live { service, quarantine } = self else {\n"
                 "            let Self::Ended(decision) = self else { unreachable!() };\n"
                 "            return Err(StandingRefusal::Ended(decision.clone()));\n        };")
        erase_cas = "\n                    if expected_head.position != cut.head_position || expected_head.version != cut.head_version {"
        moved = "cut: SuspensionCut { head_version: next_head_version, ..*cut },\n                            verified_through"
        release = ("        if releases_tenancy {\n            tenancy.swap_state(TenancyState::Released);\n"
                   "            self.residency.prune_if_released(db);\n        }")
        for law, original, replacement in (
            ("an ended standing refuses every event with its decision before any event is read", ended,
             "let (service, quarantine) = match self {\n            Self::Live { service, quarantine } => (service, quarantine),\n"
             "            Self::Ended(_) => (&Service::Serving { retired_through: 0 }, &None),\n        };"),
            ("a quarantine blocks a terminal seal",
             "if quarantine.is_some() && matches!(decision, TerminalDecision::Sealed { .. } | TerminalDecision::Split { .. })",
             "if false && matches!(decision, TerminalDecision::Sealed { .. } | TerminalDecision::Split { .. })"),
            ("an erase while suspended is admitted only at the expected head and version, else returns the current head, version and identity",
             erase_cas, "\n                    if expected_head.position != cut.head_position {"),
            ("a floor raise or pool move keeps the suspension identity and the parked position and advances the version",
             moved, moved.replace("head_version: next_head_version", "head_position: next_head_version")),
            ("a resume is refused while quarantined, after a non-erase record, or at a stale head, and retires the suspended epochs",
             "if quarantine.is_some() {", "if false {"),
            ("a resume is refused while quarantined, after a non-erase record, or at a stale head, and retires the suspended epochs",
             ".max(retire_through).max(identity.writer_epoch)", ".max(retire_through)"),
            ("a resume completes only with a writer epoch above the retired ones",
             "if successor_epoch <= *retired_through {", "if successor_epoch < *retired_through {"),
            ("a quarantine is kept by every event but its clearance",
             "quarantine: Some(quarantine.unwrap_or(mark)),", "quarantine: None,"),
            ("only a suspended service holds no idle seat",
             "matches!(self, Self::Suspended { .. })", "false"),
            ("a suspension steps through Suspending to Suspended, parks under that standing and releases the tenancy",
             release, release.replace("            tenancy.swap_state(TenancyState::Released);\n", "")),
            ("a suspension steps through Suspending to Suspended, parks under that standing and releases the tenancy",
             "let releases_tenancy = matches!(plan.seal, SealOp::Park { .. } | SealOp::End { .. } | SealOp::DeclareLost { .. });",
             "let releases_tenancy = matches!(plan.seal, SealOp::End { .. } | SealOp::DeclareLost { .. });"),
            ("a suspension steps through Suspending to Suspended, parks under that standing and releases the tenancy",
             "let releases_tenancy = matches!(plan.seal, SealOp::Park { .. } | SealOp::End { .. } | SealOp::DeclareLost { .. });",
             "let releases_tenancy = matches!(plan.seal, SealOp::Park { .. } | SealOp::End { .. });"),
            ("a suspension steps through Suspending to Suspended, parks under that standing and releases the tenancy",
             f"{release}\n\n        // 3. Create-only post-seal record writes.",
             "// 3. Create-only post-seal record writes."),
            ("a resume steps with the caller's expected head, retires the suspension writer epoch, and seats the successor before completing",
             ".step(StandingEvent::BeginResume { expected_head, retire_through })",
             ".step(StandingEvent::BeginResume { expected_head: ExpectedHead { position: _lsn, version }, retire_through })"),
            ("a resume steps with the caller's expected head, retires the suspension writer epoch, and seats the successor before completing",
             "let retire_through = identity.writer_epoch;",
             "let retire_through = version;"),
            ("a resume steps with the caller's expected head, retires the suspension writer epoch, and seats the successor before completing",
             "let successor_epoch = retired_through + 1;",
             "let successor_epoch = version + 1;"),
            ("a resume steps with the caller's expected head, retires the suspension writer epoch, and seats the successor before completing",
             "SealOp::Seat {\n                        expected_version: version,\n                        writer_epoch: successor_epoch,\n                        next_standing: resuming.clone(),\n                    },",
             "SealOp::CommitStanding {\n                        expected_version: version,\n                        next_standing: resuming.clone(),\n                    },"),
        ):
            self.check_rejected_replacements(shell, law, original, (replacement,))
        forbid_check = next(
            check for check in json.loads((RULES / "standing.json").read_text())["checks"]
            if "the writer performs no control-register I/O" in check.get("forbid", {})
        )
        for target_rel, injection in (
            ("rust/crates/writer/src/multi/quarantine.rs", "\n// test: registers.quarantines()\n"),
            ("rust/crates/writer/src/multi/suspension.rs", "\n// test: registers.suspensions()\n"),
            ("rust/crates/writer/src/multi/adapter_submit.rs", "\n// test: domain_storage.directory_registers()\n"),
            ("rust/crates/writer/src/opener.rs", "\n// test: registers.terminals()\n"),
        ):
            with self.subTest(path=target_rel):
                with tempfile.TemporaryDirectory() as directory:
                    root = Path(directory)
                    for path in forbid_check["paths"]:
                        target = root / path
                        target.parent.mkdir(parents=True, exist_ok=True)
                        target.write_text((ROOT / path).read_text())
                    trial = root / "standing.json"
                    trial.write_text(json.dumps({"checks": [{"paths": forbid_check["paths"], "forbid": forbid_check["forbid"]}]}))
                    self.assertEqual(check_shell(root, trial), [])
                    mutated = root / target_rel
                    mutated.write_text(mutated.read_text() + injection)
                    failures = check_shell(root, trial)
                    self.assertEqual(len(failures), 1, failures)
                    self.assertIn("forbidden the writer performs no control-register I/O", failures[0])

    def test_a_due_report_never_falls_below_what_the_head_owes(self):
        shell = "due-report"
        stage = "    Cover,\n    /// Confirmed post-seal report at log position `lsn`.\n    Sealed(u64),\n"
        fire = "a lease release never wakes, AtEnd fires only at End{Dropped}, and a row deadline is deferred while suspended and fires only at a live head"
        join = "equal covers join toward firing: the lower source cursor, the earlier row deadline and application instant, the release join"
        derive = "a moved database owes nothing in the pool it left, a dropped one only releases and disposal, and only a parked one a source wake"
        for law, original, replacement in (
            ("a report position orders by head version first and within a version a cover below every sealed report",
             stage, "    /// Confirmed post-seal report at log position `lsn`.\n    Sealed(u64),\n    Cover,\n"),
            ("a superseded release wins the join",
             "(Self::Superseded(p), _) | (_, Self::Superseded(p)) => Self::Superseded(p),\n            (Self::AtEnd(p), Self::AtEnd(_)) => Self::AtEnd(p),",
             "(Self::AtEnd(p), _) | (_, Self::AtEnd(p)) => Self::AtEnd(p),\n            (Self::Superseded(p), Self::Superseded(_)) => Self::Superseded(p),"),
            (join, "if a.cursor <= b.cursor { Self::Source(a) } else { Self::Source(b) }",
             "if a.cursor >= b.cursor { Self::Source(a) } else { Self::Source(b) }"),
            (join, "if a.at_micros <= b.at_micros { Self::App(a) } else { Self::App(b) }",
             "if a.at_micros >= b.at_micros { Self::App(a) } else { Self::App(b) }"),
            ("a report replaces a lower one, equal covers join, and an equal seal or a lower report is ignored",
             "let merged = current_set.join(&normalized);", "let merged = normalized.clone();"),
            ("a report replaces a lower one, equal covers join, and an equal seal or a lower report is ignored",
             "std::cmp::Ordering::Less => ReportApplied::Ignored,",
             "std::cmp::Ordering::Less => ReportApplied::Updated { position: incoming_pos, set: normalized, superseded: Vec::new() },"),
            (derive, "if disposition == Disposition::Parked\n", "if disposition != Disposition::Ended(EndDisposition::Moved)\n"),
            (derive, "Disposition::Ended(EndDisposition::Moved) => return DueSet::empty(),", "Disposition::Ended(EndDisposition::Moved) => {}"),
            ("a seal plan's cover joins the standing set with the exact one, and its reports sit at the successor version, cover then sealed",
             "let joined = standing.join(&exact);", "let joined = exact.clone();"),
            ("a seal plan's cover joins the standing set with the exact one, and its reports sit at the successor version, cover then sealed",
             "ReportPosition::cover(self.successor_version)", "ReportPosition::sealed(self.successor_version, self.sealed_lsn)"),
            ("a seal plan reports its cover before the seal and its exact set after it",
             "            self.due_reporter.report(db.0, plan.cover_position(), cover).await?;\n", "            let _ = cover;\n"),
            (fire, "HeadFireState::Suspended => Ok(FireOutcome::Deferred),", "HeadFireState::Suspended => Ok(FireOutcome::Superseded),"),
            (fire, "HeadFireState::EndDropped => self.dispatch_lease_release(pending).await,\n                        HeadFireState::Hot | HeadFireState::Cold | HeadFireState::Suspended",
             "HeadFireState::EndDropped | HeadFireState::Hot | HeadFireState::Cold => self.dispatch_lease_release(pending).await,\n                        HeadFireState::Suspended"),
            (fire, "Release::Superseded(pending) => self.dispatch_lease_release(pending).await,",
             "Release::Superseded(pending) => { let _permit = self.wake_permits.acquire().await.expect(\"semaphore open\"); self.executor.wake_if_cold(db).await?; self.dispatch_lease_release(pending).await }"),
            ("a report arms its invitations, and a source report its one sampling chain, before the record CAS",
             "for due in crate::due::due_commit(&set) {", "for due in Vec::<crate::due::Due>::new() {"),
            ("a report arms its invitations, and a source report its one sampling chain, before the record CAS",
             "timers.arm_sole(&DueMarker::of_db(pool.clone(), 0, DueKind::Source, db), armed_by)",
             "timers.arm(&DueMarker::of_db(pool.clone(), 0, DueKind::Source, db), armed_by)"),
            ("a report arms its invitations, and a source report its one sampling chain, before the record CAS",
             "timers.arm(&DueMarker::family_resolution(pool.clone(), db, *position), armed_by).await?;", ""),
            ("an invitation fires only under a claim that retires its generation, and its act runs to its end under a claim it renews",
             "        if !timers.current(work).await? {\n            return Ok(());\n        }\n        let ceiling", "        let ceiling"),
            ("an invitation fires only under a claim that retires its generation, and its act runs to its end under a claim it renews",
             "() = self.monotonic.sleep(ceiling / 4) =>", "() = self.monotonic.sleep(ceiling * 2) =>"),
            ("an invitation fires only under a claim that retires its generation, and its act runs to its end under a claim it renews",
             "timers.retime(&held, now.saturating_add(millis(ceiling)), Attempt::Renew).await", "timers.retime(&held, now.saturating_add(millis(ceiling)), Attempt::Wait).await"),
            ("an invitation fires only under a claim that retires its generation, and its act runs to its end under a claim it renews",
             "Ok(Some(renewed)) => held = renewed.work,", "Ok(Some(_)) => {}"),
            ("a renewal keeps the item's failure count and its claim",
             "Self::Renew => held,", "Self::Renew => None,"),
            ("a renewal keeps the item's failure count and its claim",
             "Self::Claim { .. } | Self::Wait | Self::Renew => prior,", "Self::Claim { .. } | Self::Wait => prior,\n            Self::Renew => 0,"),
            ("an invitation fires only under a claim that retires its generation, and its act runs to its end under a claim it renews",
             "self.fire_marker(&work.marker, &claim.work.marker)", "self.fire_marker(&work.marker, &work.marker)"),
            ("an invitation fires only under a claim that retires its generation, and its act runs to its end under a claim it renews",
             "Attempt::Claim { by: &self.node }).await? else {", "Attempt::Claim { by: &self.node }).await.ok().flatten().or(Some(Default::default())) else {"),
            ("an invitation fires only under a claim that retires its generation, and its act runs to its end under a claim it renews",
             "Attempt::Claim { by: &self.node })", "Attempt::Claim { by: &NodeId::new(\"elsewhere\") })"),
            ("a node holds only the shards it ranks first for, reconciles a shard from that shard alone when it acquires it, and fires from it only while it still ranks first",
             ".filter(|(shard, _)| self.ownership.owns(&shard.rank_key(&self.pool), now))", ".filter(|(shard, _)| !shard.as_str().is_empty())"),
            ("a node holds only the shards it ranks first for, reconciles a shard from that shard alone when it acquires it, and fires from it only while it still ranks first",
             "                    if !self.ownership.owns(&rank_key, now) {\n                        break;\n                    }\n", "                    let _ = &rank_key;\n"),
            ("a node holds only the shards it ranks first for, reconciles a shard from that shard alone when it acquires it, and fires from it only while it still ranks first",
             "match timers.rebuild(&self.pool, &shard).await {", "match Ok::<Vec<DueWork>, Anomaly>(Vec::new()) {"),
            ("a retime retires only the generation it was given, announces the successor before that CAS, and removes the retired invitation only after it",
             "index.value.remove(&item).filter(|entry| entry.generation == work.generation) else {", "index.value.remove(&item) else {"),
            ("a retime retires only the generation it was given, announces the successor before that CAS, and removes the retired invitation only after it",
             "if !self.announce(&successor).await? { continue; }", "let _ = &successor;"),
            ("a retime retires only the generation it was given, announces the successor before that CAS, and removes the retired invitation only after it",
             "                self.notices.emit(successor.clone(), true);\n                self.remove_invitation(work).await?;\n", "                self.notices.emit(successor.clone(), true);\n"),
            ("an arm finds its item under any generation's key, a sole kind under any key of its kind, and never indexes it twice",
             "(untokened && entry.body.deadline == body.deadline)))", "false))"),
            ("an arm finds its item under any generation's key, a sole kind under any key of its kind, and never indexes it twice",
             "armed.kind == marker.kind && (sole\n            || (marker.kind == DueKind::ResolveFamily && armed.id == marker.id)\n            || (untokened && entry.body.deadline == body.deadline))", "armed == marker"),
            ("an arm finds its item under any generation's key, a sole kind under any key of its kind, and never indexes it twice",
             "(untokened && entry.body.deadline == body.deadline)))", "untokened))"),
            ("an arm finds its item under any generation's key, a sole kind under any key of its kind, and never indexes it twice",
             "marker.kind == DueKind::ResolveFamily && armed.id == marker.id", "marker.kind == DueKind::ResolveFamily"),
            ("an arm finds its item under any generation's key, a sole kind under any key of its kind, and never indexes it twice",
             "if index.contains_key(item) {", "if false {"),
            ("an arm that meets a claim marks it re-armed in the subject index's CAS, and a settle re-times a re-armed claim instead of retiring it",
             "claim.rearmed = true;", "claim.rearmed = false;"),
            ("an arm that meets a claim marks it re-armed in the subject index's CAS, and a settle re-times a re-armed claim instead of retiring it",
             "            self.retime(work, now, Attempt::Succeeded).await?;\n", "            let _ = now;\n"),
            ("an arm that meets a claim marks it re-armed in the subject index's CAS, and a settle re-times a re-armed claim instead of retiring it",
             "if clearing == Clearing::Settle && entry.body.claim", "if false && entry.body.claim"),
            ("a reconciliation keeps a claimed or backed-off row deadline and clears one only by its id and the deadline it was armed for",
             "if !desired.contains(&(existing.id.clone(), deadline)) {", "if !desired.contains(&(existing.id.clone(), existing.at)) {"),
            ("a source sample superseded in flight is discarded before it acts",
             "            return Ok(FireOutcome::Superseded);\n        }\n\n        match probed {", "        }\n\n        match probed {"),
            ("a failing item escalates at the required non-zero ceiling",
             "if escalation_ceiling.is_zero() || initial_backoff.is_zero()", "if initial_backoff.is_zero()"),
            ("a tenure asks whether it still ranks first before every fire of a batch, and ends when it does not",
             "                        if !self.ownership.owns(&rank_key, crate::wall_millis(self.wall.as_ref())) {\n                            ranks_first = false;\n                            break;\n                        }\n", ""),
            ("a tenure asks whether it still ranks first before every fire of a batch, and ends when it does not",
             "                    if !ranks_first {\n                        break;\n                    }\n", ""),
            ("only a failed act counts toward escalation: a timed act re-fires when it asked, a deferred or not-yet one at the ceiling, and a re-routed one after a shard review",
             "timers.retime(&claim.work, at.max(now), Attempt::Succeeded).await?;", "timers.retime(&claim.work, now, Attempt::Retry).await?;"),
            ("only a failed act counts toward escalation: a timed act re-fires when it asked, a deferred or not-yet one at the ceiling, and a re-routed one after a shard review",
             "timers.retime(&claim.work, now.saturating_add(millis(ceiling)), Attempt::Wait).await?;", "timers.retime(&claim.work, now.saturating_add(millis(ceiling)), Attempt::Retry).await?;"),
            ("only a failed act counts toward escalation: a timed act re-fires when it asked, a deferred or not-yet one at the ceiling, and a re-routed one after a shard review",
             "timers.retime(&claim.work, now.saturating_add(millis(SHARD_REVIEW_EVERY)), Attempt::Wait).await?;", "timers.retime(&claim.work, now.saturating_add(millis(SHARD_REVIEW_EVERY)), Attempt::Retry).await?;"),
            ("only a failed act counts toward escalation: a timed act re-fires when it asked, a deferred or not-yet one at the ceiling, and a re-routed one after a shard review",
             "Disposal::NotOwner => FireOutcome::Rerouted,", "Disposal::NotOwner => FireOutcome::Failed { error: String::new() },"),
            ("a waiting attempt keeps the item's failure count and records no claim",
             "Self::Claim { .. } | Self::Wait | Self::Renew => prior,", "Self::Claim { .. } | Self::Renew => prior,"),
            ("reclaim due derivation invokes rtdb_reclaim::due_items directly for Erase, Collect and Dispose",
             "for item in rtdb_reclaim::due_items(evidence) {", "for item in Vec::<rtdb_reclaim::DueItem>::new() {"),
            ("the due active object invokes rtdb_reclaim::due_items directly for Erase, Collect and Dispose",
             "for item in rtdb_reclaim::due_items(evidence) {", "for item in Vec::<rtdb_reclaim::DueItem>::new() {"),
        ):
            self.check_rejected_replacements(shell, law, original, (replacement,))
        self.check_forbidden_replacements(
            shell, "the due runner never relists the pool's due reports or keeps a pool-wide source-watch projection",
            "        let rank_key = shard.rank_key(&self.pool);\n",
            ("        let rank_key = shard.rank_key(&self.pool);\n        let _ = self.records().store().list_all(\"due-report\");\n",
             "        let rank_key = shard.rank_key(&self.pool);\n        let _ = ControlFamily::DueReport.prefix(self.pool.as_str(), &[]);\n",
             "        let rank_key = shard.rank_key(&self.pool);\n        let _ = self.records().source_watches();\n"))
        forbid_check = next(
            check for check in json.loads((RULES / "due-report.json").read_text())["checks"]
            if "obligations and row deadlines go through Pass C DueReporter instead of the deleted obligation_sink bridge" in check.get("forbid", {})
        )
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            trial = root / "due-report.json"
            trial.write_text(json.dumps({"checks": [forbid_check]}))
            for relative in forbid_check["paths"]:
                target = root / relative
                target.parent.mkdir(parents=True, exist_ok=True)
                target.write_text((ROOT / relative).read_text())
            self.assertEqual(check_shell(root, trial), [])
            for relative in forbid_check["paths"]:
                source = (ROOT / relative).read_text()
                target = root / relative
                for injected in ("with_obligation_sink", "TimerSink"):
                    with self.subTest(relative=relative, injected=injected):
                        target.write_text(source + f"\n// {injected}\n")
                        failures = check_shell(root, trial)
                        self.assertEqual(len(failures), 1, failures)
                        self.assertIn("forbidden obligations and row deadlines go through Pass C DueReporter", failures[0])
                target.write_text(source)

    def test_an_idle_shard_records_home_s_restore(self):
        shell = "shard-restore"
        replica = "a replica restore records home's mark with the same eviction and kept name, and keeps the fork caps and pins"
        home = "home's restore records its mark, evicts past MAX_RESTORES with the kept name, and names the kept fork"
        push = "self.restores.push(Restore { position, cap, at, through, root, kept: kept.as_ref().map(|kept| kept.child), scope_change, previous_marker });"
        recorded = "        index.lineage.record_restore(restore);\n        restored\n    }"
        for law, original, replacement in (
            (replica, recorded, "        restored\n    }"),
            (replica, recorded,
             "        index.lineage.record_restore(restore);\n        index.lineage.caps.push(ForkCap { at: 0, position: 0, system_time: Timestamp::MIN });\n        restored\n    }"),
            (replica, "        let mut restored = self.clone();\n        let changed",
             "        let mut restored = self.clone();\n        restored.index_mut().lineage.fork_pins = Default::default();\n        let changed"),
            (replica, push, push.replace("Restore { position,", "Restore { position: position.min(at),")),
            (replica, "        if self.restores.len() > MAX_RESTORES {", "        if false {"),
            (home, "        if self.restores.len() > MAX_RESTORES {", "        if false {"),
            (home, push, "let _ = kept;"),
            (home, "|| self.last_restore_marker().is_some_and(|last| restore.previous_marker != Some(last))", "|| false"),
            (home, "        self.kept_names.insert(child, name);", ""),
            ("a version strictly inside a kept or evicted restore's undone interval is undone, newest first, and the last marker chains",
             ".find(|mark| mark.position < position && position < mark.at)\n    }\n\n    /// The marker position",
             ".find(|mark| mark.position <= position && position < mark.at)\n    }\n\n    /// The marker position"),
            ("a shard at or below the cap restores its replica, one past it restores in place at home's position",
             "let position = restore.position.min(cut.basis.position());", "let position = cut.basis.position();"),
        ):
            self.check_rejected_replacements(shell, law, original, (replacement,))

    def test_a_global_record_is_stamped_at_home_s_version_on_every_shard(self):
        shell = "global-stamp"
        for law, original, replacement in (
            ("a global fold is stamped at home's version and time and the shard's cut is put back",
             "stamped.index_mut().cut = Cut { basis: Basis::new(self.index.cut.basis.database_id(), version), system_time: time };",
             "stamped.index_mut().cut = self.index.cut;"),
            ("a global fold is stamped at home's version and time and the shard's cut is put back",
             "        next.index_mut().cut = self.index.cut;\n        Ok(next)", "        Ok(next)"),
            ("a transaction's global metadata folds through apply_global at home's version and time, a hold only as a release",
             "head.apply_global(version, time, |stamped| {", "head.apply_global(head.head().basis.position(), time, |stamped| {"),
            ("a transaction's global metadata folds through apply_global at home's version and time, a hold only as a release",
             "Some(HoldStep { command: command @ ScopedHoldCommand::Release { .. }, observed_at, floor })",
             "Some(HoldStep { command, observed_at, floor })"),
            ("the durable state folds a global transaction's metadata at home's version and time",
             "metadata.fold_global(&self.head.meta, version, time)?", "metadata.fold_global(&self.head.meta, self.head.meta.head().basis.position(), time)?"),
            ("a lookup at the head reads unbounded and any other basis reads at itself",
             "if basis == self.index.cut.basis { Basis::new", "if basis >= self.index.cut.basis { Basis::new"),
            ("the head's table lookup goes through lookup_basis",
             "self.index.definitions.definition(table, self.lookup_basis(self.index.cut.basis))",
             "self.index.definitions.definition(table, self.index.cut.basis)"),
            ("positional definition and table lookups go through lookup_basis",
             "self.index.definitions.tables(self.lookup_basis(basis))", "self.index.definitions.tables(basis)"),
            ("a replica restore takes definitions back to home's cap and changes the catalog at the restore's version",
             "definitions_set_by(&self.tables, cap);\n        if definitions",
             "self.tables.clone();\n        if definitions"),
            ("a replica restore takes definitions back to home's cap and changes the catalog at the restore's version",
             "database_id(), restore.at);\n        let index = restored.index_mut();\n        index.definitions.restore_replica",
             "database_id(), restore.position);\n        let index = restored.index_mut();\n        index.definitions.restore_replica"),
            ("the speculative head folds a global transaction's metadata at home's version and time, durable and staged",
             "metadata.fold_global(meta, version, time).map(Arc::new)", "metadata.fold_global(meta, meta.head().basis.position(), time).map(Arc::new)"),
            ("the speculative head folds a global transaction's metadata at home's version and time, durable and staged",
             "        self.durable.fold_global(metadata, version, time)?;\n", ""),
            ("an exact image folds a global transaction's metadata at its version and the time it took",
             "state.fold_global(tx.metadata(), version.0, tx.receipt().system_time)?;",
             "state.fold_global(tx.metadata(), state.head().cut().basis.position(), tx.receipt().system_time)?;"),
            ("a live shard writer folds a global transaction's metadata at its version and the time it took",
             "self.pipeline.fold_global(tx.metadata(), global.version.0, tx.receipt().system_time)?;",
             "self.pipeline.fold_global(tx.metadata(), self.pipeline.durable().head().cut().basis.position(), tx.receipt().system_time)?;"),
        ):
            self.check_rejected_replacements(shell, law, original, (replacement,))

    def test_membership_displaces_only_on_conflict_and_answers_unknown_when_stale(self):
        shell = "membership"
        writer = "pub fn lookup_by_writer_key<N, M: Clone>(\n    snapshot: Option<SnapshotView<'_, N, M>>,\n    max_staleness_millis: i64,\n    writer_key: [u8; 32],\n    now_millis: i64,\n) -> LookupStatus<M> {\n    let snap = match snapshot {\n        Some(s) => {\n            if !is_snapshot_fresh(s.updated_at_millis, now_millis, max_staleness_millis) {\n                return LookupStatus::Unknown;"
        node = "pub fn lookup_by_node<N: PartialEq, M: Clone>(\n    snapshot: Option<SnapshotView<'_, N, M>>,\n    max_staleness_millis: i64,\n    node: &N,\n    now_millis: i64,\n) -> LookupStatus<M> {\n    let snap = match snapshot {\n        Some(s) => {\n            if !is_snapshot_fresh(s.updated_at_millis, now_millis, max_staleness_millis) {\n                return LookupStatus::Unknown;"
        for law, original, replacement in (
            ("a displaced agent plans no renewal write and active writes expect their own tag",
             "RenewState::Displaced => None,", "RenewState::Displaced => Some((None, None)),"),
            ("a displaced agent returns before it writes, and a write expects its own last observed tag",
             "reg.cas(&key, last_tag.as_ref(), &record)", "reg.cas(&key, None, &record)"),
            ("a conflict against this process's own record adopts its tag instead of displacing (shell)",
             "if existing.value.node == self.node && existing.value.instance == self.instance => {\n                    match reg.cas(&key, Some(&existing.tag), &record).await {",
             "if existing.value.node == self.node => {\n                    match reg.cas(&key, Some(&existing.tag), &record).await {"),
            ("a conflict against this process's own record adopts its tag instead of displacing (shell)",
             "match reg.cas(&key, Some(&existing.tag), &record).await {",
             "match reg.cas(&key, None, &record).await {"),
            ("a conflict against this process's own record adopts its tag instead of displacing",
             "} else {\n                RenewState::Active { tag, expires_at_millis }\n            }",
             "} else {\n                RenewState::Displaced\n            }"),
            ("a conflicting write displaces the agent only for a present foreign record and rejoins on absent",
             "RenewWriteOutcome::ConflictForeignPresent => RenewState::Displaced,",
             "RenewWriteOutcome::ConflictForeignPresent => current.clone(),"),
            ("a conflicting write displaces the agent only for a present foreign record and rejoins on absent",
             "RenewState::Lapsed { since_millis, last_tag: None }",
             "RenewState::Displaced"),
            ("a conflicting write displaces the agent only for a present foreign record and rejoins on absent (shell)",
             "match reg.cas(&key, None, &record).await {",
             "match reg.cas(&key, last_tag.as_ref(), &record).await {"),
            ("a failed write lapses only an expired advertisement and never displaces",
             "_ if matches!(prior_expiry, Some(e) if now_millis >= e) => {", "_ if prior_expiry.is_some() => {"),
            ("both the TTL and the displaced park deadline are non-zero",
             "if ttl.is_zero() || displaced_park_deadline.is_zero() {", "if ttl.is_zero() {"),
            ("a displaced agent drains under its park deadline and exits",
             "let _ = tokio::time::timeout(\n                    self.config.displaced_park_deadline,\n                    self.drain.stop_admitting_and_park_all(self.config.displaced_park_deadline),\n                )\n                .await;",
             "self.drain.stop_admitting_and_park_all(self.config.displaced_park_deadline).await;"),
            ("a snapshot replaces the held one only at an equal or higher version",
             "Some(cur) => incoming_version >= cur,", "Some(_) => true,"),
            ("pool snapshot install delegates monotonicity to should_install_snapshot",
             "if should_install_snapshot(held, next.version) {",
             "if true {"),
            ("a snapshot is fresh only within the staleness bound",
             "age <= max_staleness_millis", "true"),
            ("a snapshot is fresh only within the staleness bound",
             "if now_millis >= 0 {\n                i64::MAX\n            } else {\n                i64::MIN\n            }",
             "i64::MIN"),
            ("a writer-key lookup is unknown without a fresh snapshot and live only for an unexpired match",
             writer, writer.replace("LookupStatus::Unknown", "LookupStatus::Absent")),
            ("a node lookup is unknown without a fresh snapshot and live only for an unexpired match",
             node, node.replace("LookupStatus::Unknown", "LookupStatus::Absent")),
            ("a node lookup is unknown without a fresh snapshot and live only for an unexpired match",
             "member.node == *node && member.expires_at_millis > now_millis", "member.node == *node"),
            ("pool lookups delegate writer-key and node queries to snapshot_step",
             "match lookup_by_node(Some(view), self.staleness(), &node, now_millis)",
             "match LookupStatus::<&MemberRecord>::Absent"),
            ("pool lookups delegate writer-key and node queries to snapshot_step",
             "match lookup_by_writer_key(Some(view), self.staleness(), writer_key, now_millis)",
             "match LookupStatus::<&MemberRecord>::Absent"),
            ("pool lookups delegate writer-key and node queries to snapshot_step",
             "fn staleness(&self) -> Millis { self.refresh_by().saturating_sub(self.updated_at()) }",
             "fn staleness(&self) -> Millis { Millis::MAX }"),
            ("a refresher that loses the race for a log version publishes nothing",
             "if records.append_membership_delta(pool, &delta).await?.applied().is_none() { return Ok(()); }",
             "records.append_membership_delta(pool, &delta).await?;"),
            ("a refresher folds every log entry past its view before it diffs the member records",
             "while let Some(delta) = records.read_membership_delta(pool, log.through() + 1).await? {",
             "if let Some(delta) = records.read_membership_delta(pool, log.through() + 1).await? {"),
            ("the summary is replaced only by CAS on the observed tag, and a lost CAS publishes nothing",
             "records.put_membership_summary(pool, current.map(|view| &view.tag), &summary)",
             "records.put_membership_summary(pool, None, &summary)"),
            ("compaction retires the log only after the summary naming its floor is published",
             "        if compacts {\n            records.retire_membership(pool, log_floor, log_floor).await?;\n        }",
             "        if compacts {\n            records.retire_membership(pool, through, through).await?;\n        }"),
            ("compaction raises the log floor to the previous checkpoint",
             "log_floor = checkpoint;\n            checkpoint = through;", "checkpoint = through;\n            log_floor = checkpoint;"),
            ("a reader catches up from the log only at or above the summary's log floor",
             "(summary.log_floor..=summary.through).contains(&view.through())", "view.through() <= summary.through"),
            ("a view's log takes only the entry after its log version",
             "if delta.version != self.through() + 1 {", "if delta.version <= self.through() {"),
            ("a view serves log entries only above its retained floor",
             "if after < self.floor || after > self.through() { return None; }", "if after > self.through() { return None; }"),
            ("a view replaces another only at a higher summary version",
             "if current.as_ref().is_some_and(|view| summary.value.version <= view.version) { return Ok(()); }", ""),
            ("a membership log entry is created once, never overwritten",
             "self.membership_log().create(&key, delta).await", "self.membership_log().cas(&key, None, delta).await"),
            ("retirement deletes log entries at or below the floor and checkpoints below it",
             "version_of(key, 1).is_some_and(|version| version < checkpoint_floor)",
             "version_of(key, 1).is_some_and(|version| version <= checkpoint_floor)"),
            ("gossip ships log entries after the follower's version, never a whole membership",
             "held.and_then(|held| view.log.since(held.through))", "held.and_then(|_| view.log.since(view.log.floor))"),
            ("a follower refuses a peer summary no newer than its own",
             "current.is_some_and(|view| summary.version <= view.version)", "current.is_some_and(|view| summary.version < view.version)"),
        ):
            self.check_rejected_replacements(shell, law, original, (replacement,))

    def test_lifecycle_receipts_replay_their_recorded_outcome_under_the_pool_watermark(self):
        shell = "lifecycle-receipts"
        for law, original, replacement in (
            ("admission checks the key against the pool's watermark before it writes a receipt or dispatches",
             "receipt_key.check_admission(now_millis, self.max_future_skew_millis, watermark)?;", ""),
            ("admission checks the key against the pool's watermark before it writes a receipt or dispatches",
             "let confirmed_watermark = self\n            .records\n            .receipt_watermarks()\n            .read(&self.records.receipt_watermark_key(pool)?)\n            .await?\n            .map_or(i64::MIN, |t| t.value);",
             "let confirmed_watermark = watermark;"),
            ("admission checks the key against the pool's watermark before it writes a receipt or dispatches",
             "let existing_view = existing.as_ref().map(|record| ExistingReceipt {\n            fingerprint_matches: record.request_fingerprint == fingerprint,",
             "let existing_view = existing.as_ref().map(|record| ExistingReceipt {\n            fingerprint_matches: true,"),
            ("a key reused for another request conflicts and a recorded outcome replays without dispatching (pure step)",
             "if issued_at_millis <= watermark_millis {", "if false {"),
            ("a key reused for another request conflicts and a recorded outcome replays without dispatching (pure step)",
             "if issued_at_millis as i128 > now_millis as i128 + max_future_skew_millis as i128 {", "if false {"),
            ("a key reused for another request conflicts and a recorded outcome replays without dispatching (pure step)",
             "if !record.fingerprint_matches {", "if false {"),
            ("a key reused for another request conflicts and a recorded outcome replays without dispatching (pure step)",
             "if let Some(outcome) = &record.outcome {", "if let Some(_outcome) = None::<&O> {"),
            ("a dispatched outcome is recorded on the key's receipt",
             ".finish_receipt(pool, receipt_key, fingerprint, outcome.clone())", ".finish_receipt(pool, receipt_key, [0; 32], outcome.clone())"),
            ("a dispatched outcome is recorded on the key's receipt",
             "let recorded_view = recorded.as_ref().map(|record| ExistingReceipt {\n            fingerprint_matches: record.request_fingerprint == fingerprint,",
             "let recorded_view = recorded.as_ref().map(|record| ExistingReceipt {\n            fingerprint_matches: true,"),
            ("a dispatched outcome is recorded on the key's receipt",
             "FinishReceiptStep::Recorded(recorded) | FinishReceiptStep::ReplayWinner(recorded) => {\n                Ok(recorded)\n            }",
             "FinishReceiptStep::Recorded(_) | FinishReceiptStep::ReplayWinner(_) => Ok(outcome)"),
            ("a key at or below the watermark or beyond the skew is refused",
             "if self.issued_at_millis <= expired_through {", "if self.issued_at_millis < expired_through {"),
            ("the watermark only advances",
             "if current.is_some_and(|&v| v >= through_millis) {", "if false {"),
            ("a receipt begins only on an absent key",
             "match reg.create(&reg_key, record).await? {", "match reg.put(&reg_key, record).await? {"),
            ("an outcome is recorded only on an unfinished receipt of the same request",
             "if existing.request_fingerprint != fingerprint || existing.outcome.is_some() {",
             "if existing.request_fingerprint != fingerprint {"),
            ("a receipt the refused admission created is cleaned up after the confirming read",
             "ReceiptAdmissionStep::Expired => {\n                if created_fresh {\n                    let _ = self.records.delete_unfinished_receipt(pool, receipt_key, fingerprint).await;\n                }",
             "ReceiptAdmissionStep::Expired => {\n                if created_fresh {\n                }"),
            ("a lost finish answers from the recorded winner and conflicts on a mismatched fingerprint (pure step)",
             "Some(existing) if !existing.fingerprint_matches => FinishReceiptStep::Conflict,",
             "Some(existing) if false => FinishReceiptStep::Conflict,"),
            ("a lost finish answers from the receipt it reads back, and an unreadable one re-checks the watermark",
             "UpdateOutcome::Unchanged(existing) => (false, existing.map(|t| t.value)),",
             "UpdateOutcome::Unchanged(_existing) => (false, None),"),
            ("a lost finish answers from the receipt it reads back, and an unreadable one re-checks the watermark",
             "                (false, latest)\n",
             "                (false, None::<ReceiptRecord>)\n"),
            ("a lost finish answers from the receipt it reads back, and an unreadable one re-checks the watermark",
             "receipt_key.check_admission(now_millis, self.max_future_skew_millis, latest_watermark)?;",
             "let _ = latest_watermark;"),
            ("the lifecycle request and pool retirement dispatch only through the receipt wrapper",
             "self.with_receipt(pool_ref, receipt_key, now_millis, fingerprint, None, move |_, _| async move {",
             "work_without_receipt(move |_, _| async move {"),
            ("the lifecycle request and pool retirement dispatch only through the receipt wrapper",
             "let outcome = self.with_receipt(pool_ref, receipt_key, now_millis, fingerprint, planned, move |created_fresh, watermark| async move {",
             "let outcome = work_without_receipt(move |created_fresh, watermark| async move {"),
            ("the cleanup deletes only an unfinished receipt of the same request",
             "&& existing.value.outcome.is_none()", ""),
            ("the cleanup deletes only an unfinished receipt of the same request",
             "let _ = reg.delete_tagged(&reg_key, &existing.tag).await?;",
             "reg.delete(&reg_key).await?;"),
        ):
            self.check_rejected_replacements(shell, law, original, (replacement,))
        forbid_check = next(
            check for check in json.loads((RULES / "lifecycle-receipts.json").read_text())["checks"]
            if "lifecycle admission never synthesizes a hardcoded control pool or armed_by" in check.get("forbid", {})
        )
        for relative in forbid_check["paths"]:
            source = (ROOT / relative).read_text()
            with tempfile.TemporaryDirectory() as directory:
                root = Path(directory)
                target = root / relative
                target.parent.mkdir(parents=True)
                trial = root / "lifecycle-receipts.json"
                trial.write_text(json.dumps({"checks": [{"paths": [relative], "forbid": forbid_check["forbid"]}]}))
                target.write_text(source)
                self.assertEqual(check_shell(root, trial), [])
                for injected in ('Pool::new("control")', 'armed_by: "control"'):
                    with self.subTest(path=relative, injected=injected):
                        target.write_text(source + f"\n// {injected}\n")
                        failures = check_shell(root, trial)
                        self.assertEqual(len(failures), 1, failures)
                        self.assertIn("forbidden lifecycle admission never synthesizes a hardcoded control pool or armed_by", failures[0])

    def test_a_restore_chain_page_is_linked_from_its_start_to_an_authenticated_end(self):
        shell = "restore-chain"
        for law, original, replacement in (
            ("each entry is authenticated and must be the expected link, and nothing follows birth",
             "ExpectedLink::Head(_) | ExpectedLink::Marker(_) | ExpectedLink::Birth => {",
             "ExpectedLink::Birth => {}\n            ExpectedLink::Head(_) | ExpectedLink::Marker(_) => {"),
            ("each entry is authenticated and must be the expected link, and nothing follows birth",
             "ExpectedLink::Marker(marker) if fields.marker_position == marker => {}", "ExpectedLink::Marker(_) => {}"),
            ("each entry is authenticated and must be the expected link, and nothing follows birth",
             "ExpectedLink::Head(head) if fields == *head => {}", "ExpectedLink::Head(_) => {}"),
            ("an entry expects its previous marker next, or birth",
             "None => ExpectedLink::Birth,\n        };", "None => ExpectedLink::UnanchoredFirst,\n        };"),
            ("a client page starts at the verified last restore, at birth, or at its marker",
             "RestoreChainStart::FromHead(None) => ExpectedLink::Birth,", "RestoreChainStart::FromHead(None) => ExpectedLink::UnanchoredFirst,"),
            ("a zero marker start and an invalid head are refused",
             "ExpectedLink::Marker(0) => return Err(SealRefused::Discontinuous),", ""),
            ("a next-marker end continues a nonempty page where its oldest entry points",
             "if *next == 0 || verified.is_empty() || expected != ExpectedLink::Marker(*next) {", "if *next == 0 {"),
            ("a birth end requires the chain to have reached birth",
             "if !matches!(expected, ExpectedLink::Birth | ExpectedLink::UnanchoredFirst) {", "if false {"),
            ("a floor end is authenticated and lies strictly above the retired marker",
             "ExpectedLink::Marker(stopped_at) if stopped_at < floor_pos => {}", "ExpectedLink::Marker(stopped_at) if stopped_at <= floor_pos => {}"),
            ("a floor end is authenticated and lies strictly above the retired marker",
             "let floor_pos = verify_restorable_floor(database_id, floor)?;",
             "let floor_pos = floor.cut.as_ref().map_or(0, |cut| cut.position);"),
            ("a restore chain read enforces the head evidence scope",
             "_ => head_evidence::require_scope(&self.registers, &self.cell, &pool_log, db, &observed, epoch).await?,\n            }\n        }\n        history.restore_chain(",
             "_ => {}\n            }\n        }\n        history.restore_chain("),
        ):
            self.check_rejected_replacements(shell, law, original, (replacement,))

    def test_a_named_child_keeps_its_tombstone(self):
        law = "a child tombstone stays while the parent names the child"
        children = " || lineage::has_child(self.store, parent, child).await?"
        self.check_rejected_replacements("disposal-tombstone", law, children, ("",))

    def test_disposal_preserves_the_child_manifest_and_retries_the_tombstone(self):
        for law, original, replacement in (
            ("the child retains the tombstone's parent through unlink and collection",
             "let parent = tombstone.parent();", "let parent = lineage.parent();"),
            ("the child retains the tombstone's parent through unlink and collection",
             "deleted += Box::pin(self.collect_after_head(parent, true, None, parent_log.as_ref())).await?.deleted;", ""),
            ("the child retains the tombstone's parent through unlink and collection",
             "{\n                return Ok((deleted, DisposalProgress::Remaining { until: self.next_disposal_pass() }));\n            }\n        }\n        if tombstone.ending()", "{}\n        }\n        if tombstone.ending()"),
            ("a child tombstone stays while the parent names the child",
             " || lineage::exists(self.store, child).await?", ""),
            ("the reverse reference excludes a child whose birth has been forgotten",
             "if super::lineage_secrets::has_birth(store, child).await? {", "if true {"),
            ("only the observed immutable tombstone version is deleted",
             "delete_missing_ok(self.store, &tombstone.key).await", "Ok(())"),
            ("only the observed immutable tombstone version is deleted",
             "CreateOutcome::Occupied => Err(StorageError::ConflictingObject(key.to_string()).into()),",
             "CreateOutcome::Occupied => Ok(()),"),
            ("only the observed immutable tombstone version is deleted",
             "match self.store.create(&key, bytes).await? {",
             "match self.store.replace(&key, &rtdb_blob::Tag::new(\"\"), bytes).await? {"),
            ("a still marked disposal leaves its timer armed",
             "if opener.disposed(ended.db()).await? {", "if false {"),
        ):
            self.check_rejected_replacements("disposal-tombstone", law, original, (replacement,))

    def test_reverse_birth_catalogs_gate_collection_and_outside_reads(self):
        for law, original, replacement in (
            ("collection follows both directions only through a sharing birth catalog",
             "if !self.seen.contains(&child) && edges.shares(root, wanted).await? {\n                self.pending.push(child);\n            }",
             "if !self.seen.contains(&child) { self.pending.push(child); }"),
            ("outside reach follows the same birth catalog tests for the original and its successors",
             "walk.follow(&mut probes, database, &candidates).await?;", ""),
            ("a sharing probe uses the birth catalog and historical erasure successors",
             "&mut objects, true).await?;", "&mut objects, false).await?;"),
            ("a sharing birth registers under its actual catalog owner before publishing the root",
             "store, fork.catalog_owner(), child, fork.at, fork.catalog_root().digest,",
             "store, fork.parent, child, fork.at, fork.catalog_root().digest,"),
            ("disposal forgets the birth reference only after child and open edges leave",
             " || !lineage.edges.is_empty()", ""),
        ):
            self.check_rejected_replacements("reverse-birth", law, original, (replacement,))

    def test_two_phase_leaf_birth_release_guards_pending_disposal(self):
        ready = (
            "self.is_disposed\n"
            "            && !self.has_lineage_holds\n"
            "            && !self.has_pending_registry\n"
            "            && self.has_incoming_birth"
        )
        self.check_rejected_replacements(
            "reverse-birth",
            "two-phase leaf birth release requires certified disposal without holds or registry",
            ready,
            (
                ready.replace("self.is_disposed\n            && ", ""),
                ready.replace("            && !self.has_lineage_holds\n", ""),
                ready.replace("            && !self.has_pending_registry\n", ""),
                ready.replace("\n            && self.has_incoming_birth", ""),
            ),
        )
        self.check_rejected_replacements(
            "reverse-birth",
            "two-phase leaf birth release checks birth coverage",
            "if evidence.birth_protects_page(birth, key)? || evidence.birth_shares(birth, key)? {",
            ("if true {", "if evidence.birth_protects_page(birth, key)? {"),
        )
        for original, replacement in (
            ("&& !self.certified_leaf_birth_release(&mut family, db_id, &mut collected).await?", "&& false"),
            ("is_disposed: collection.is_disposed(db_id).await?,", "is_disposed: true,"),
            ("has_lineage_holds: self.has_lineage_holds(db_id).await?,", "has_lineage_holds: false,"),
            ("has_pending_registry: self.disposal_pending(db_id).await?.is_some(),", "has_pending_registry: false,"),
            ("family.covered_by_birth((owner, at, digest), &kept).await", "Ok(true)"),
        ):
            self.check_rejected_replacements(
                "reverse-birth",
                "disposal enters phase two only for a certified leaf whose kept objects are covered by its incoming birth",
                original,
                (replacement,),
            )

    def test_collection_requires_fresh_reach_before_deletion_or_puncture(self):
        retired = "match family.decide(db, &key, at, &no_claims, false, ReachReaders::OtherThan(db)).await? {"
        disposed = "match family.decide(db_id, &key, None, &no_claims, true, ReachReaders::Any).await? {"
        alias = "if family.reader(db, &named, ReachReaders::Any).await?.is_some() {"
        current = "if included && evidence.member_reaches(member, key)? {"
        for law, original, replacement in (
            ("retirement refreshes roots and checks other readers before deleting", retired, "match RemovalDecision::Delete {"),
            ("the disposal sweep rechecks all readers and its tombstone before deleting", disposed, "match RemovalDecision::Delete {"),
            ("puncture checks reach for an alias to the same keyring entry", alias, "if false {"),
            ("reclaim propagates errors from both current reach and the birth graph", current,
             current.replace("member_reaches(member, key)?", "member_reaches(member, key).unwrap_or(false)")),
        ):
            self.check_rejected_replacements("reverse-birth", law, original, (replacement,))

        decide = "match family.decide(db, key, None, evidence, ended, ReachReaders::Any).await? {"
        root = "if self.is_current_root_object(family, db, key).await? {"
        orphan = (
            "for (key, claims_of_key) in candidates {\n"
            "            family.refresh(db).await?;\n"
            "            let evidence = if expired.contains(key) { &expired_claims } else { &claims };\n"
            f"            {decide}\n"
            "                RemovalDecision::Keep(KeepReason::ReachableBy(_)) => {\n"
            "                    collection.release_claims(claims_of_key).await?;\n"
            "                    continue;\n"
            "                }\n"
            "                RemovalDecision::Keep(_) => continue,\n"
            "                RemovalDecision::Delete => {}\n"
            "            }\n"
            f"            {root}"
        )
        for shell, law in (
            ("lost-roots", "orphan collection leaves objects that current roots reach"),
            ("reverse-birth", "orphan deletion requires fresh reach and root checks"),
        ):
            self.check_rejected_replacements(shell, law, orphan, (
                orphan.replace("            family.refresh(db).await?;\n", ""),
                orphan.replace(decide, "match RemovalDecision::Delete {"),
                orphan.replace(root, "if false {"),
                orphan.replace("                    continue;\n", ""),
                orphan.replace("RemovalDecision::Keep(_) => continue,", "RemovalDecision::Keep(_) => {}"),
            ))

    def test_placed_erase_receipts_require_the_ordered_position_and_ledger_notice(self):
        for law, original, replacement in (
            ("retirement uses the minimum timestamp for an elapsed deadline only",
             "EraseBy::Due(deadline) => Some(deadline),\n        EraseBy::Unknown => None,",
             "EraseBy::Due(deadline) => Some(deadline),\n        EraseBy::Unknown => Some(Timestamp::MIN),"),
            ("recovery finishes any owed erase entry and refreshes ledgers before opening",
             "self.database.erasure().ensure_owed_ledger_entry(position).await?;\n                self.refresh_ledgers_now().await?;",
             "self.database.erasure().ensure_owed_ledger_entry(position).await?;"),
            ("new ledger entries are written before publishing and marking",
             "self.write_ledger_entry(&ledger, position).await?;\n            self.arm_family_resolution(position).await?;\n            ledger.publish_and_mark(position).await?;",
             "ledger.publish_and_mark(position).await?;\n            self.write_ledger_entry(&ledger, position).await?;\n            self.arm_family_resolution(position).await?;"),
            ("new ledger entries are written before publishing and marking",
             "            self.arm_family_resolution(position).await?;\n            ledger.publish_and_mark(position).await?;",
             "            ledger.publish_and_mark(position).await?;"),
            ("a new or recovered ledger entry publishes keys before raising and reading its mark",
             "publish_entry_keys(&self.units, &self.domain, self.database, position).await?;", ""),
            ("a new ledger entry over the unrooted mark requires a pass",
             "rtdb_reclaim::needs_masking(newest, mark.newest(*issuer.as_bytes()))", "false"),
        ):
            self.check_rejected_replacements("placed-erase-receipt", law, original, (replacement,))

    def test_a_purge_receipt_states_the_bound_its_ledger_entry_recorded(self):
        law = "the receipt returns the bound from its ledger entry"
        bound = "(rtdb_history::erasure_time::purge_target(entry.t_e), entry.erase_by)"
        self.check_rejected_replacements("placed-erase-receipt", law, bound, (
            "(rtdb_history::erasure_time::purge_target(entry.t_e), rtdb_history::erasure_time::legal_erase_by(entry.t_e))",
            "(rtdb_history::erasure_time::purge_target(observed), entry.erase_by)",
        ))
        self.check_rejected_replacements("placed-erase-receipt", law, "system_time: entry.t_e };", ("system_time: observed };",))
        self.check_rejected_replacements(
            "placed-erase-receipt", law,
            "written_entry(site.store.as_ref(), &site.domain, site.database, position).await?",
            ("written_entry(site.store.as_ref(), &site.domain, site.database, position + 1).await?",),
        )
        self.check_rejected_replacements(
            "placed-erase-receipt", law,
            "return Err(Anomaly::from_code(crate::errors::UNKNOWN_ERASURE,",
            ("return Err(Anomaly::from_code(crate::errors::NO_SUCH_DB,",),
        )
        self.check_forbidden_replacements(
            "placed-erase-receipt", "the erase status never recomputes the legal deadline",
            "let observed = head.cut().system_time;",
            ("let observed = head.cut().system_time; let _ = rtdb_history::erasure_time::legal_erase_by(observed);",),
        )

    def test_a_racing_erase_record_write_adopts_the_winner(self):
        law = "an erase's sealed ledger entry is create only and preserves a racing winner"
        adopt = ("        Ok(()) | Err(rtdb_blob::error::Error::ConflictingObject(_)) => Ok(()),\n"
                 "        Err(error) => Err(error.into()),\n    }\n}\n\n/// The entry an erase owes, as the committed record")
        self.check_rejected_replacements("placed-erase-receipt", law, adopt, (
            adopt.replace("Err(rtdb_blob::error::Error::ConflictingObject(_)) => Ok(())", "Err(rtdb_blob::error::Error::MissingObject(_)) => Ok(())"),
            adopt.replace("Ok(()) | Err(rtdb_blob::error::Error::ConflictingObject(_)) => Ok(()),\n", ""),
        ))
        self.check_rejected_replacements(
            "placed-erase-receipt", law,
            "match put_unit(sealing, entry_key(domain, issuer, position)?, Bytes::from(bytes)).await {",
            ("match put_unit(sealing, entry_key(domain, issuer, position + 1)?, Bytes::from(bytes)).await {",),
        )
        self.check_rejected_replacements(
            "placed-erase-receipt",
            "an erase-job progress fact is create only under its value digest and preserves a racing winner",
            "Ok(()) | Err(rtdb_blob::error::Error::ConflictingObject(_)) => Ok(()),",
            ("Ok(()) => Ok(()),",),
        )

    def test_an_unborn_discard_needs_its_own_retirement_receipt_and_resolution(self):
        shell = "fork-discard-fence"
        for law, original, replacement in (
            ("an unborn end requires the expected retirement receipt",
             "        if *receipt != request.receipt() { return Err(not_ended(db)); }\n", ""),
            ("the unborn fence is the matching receipt of the retirement derived from the child, reserved feed key and discard order",
             "RetireUnbornOutcome::RetiredUnborn(receipt) if receipt == retirement.receipt() =>",
             "RetireUnbornOutcome::RetiredUnborn(receipt) =>"),
            ("the retirement names the child, its reserved feed key and the order's reservation and decision",
             "reservation: order.reservation, decision: order.decision };",
             "reservation: order.decision, decision: order.decision };"),
            ("an unborn end records, retires and tombstones like other ends",
             "EndKind::Unborn => Ok(CheckedEnding::unborn(database)),",
             "EndKind::Unborn => Ok(CheckedEnding::dropped(database, ended.end().0, None)),"),
        ):
            self.check_rejected_replacements(shell, law, original, (replacement,))

    def test_logkeeper_birth_and_unborn_retirement_exclude_each_other(self):
        if self.logkeeper_root is None:
            self.skipTest("use --logkeeper-root to check the pinned Logkeeper source")
        for law, original, replacement in (
            ("birth publishes the initial head by a create-only write",
             "if self.put_head(&record, Condition::Absent).await? {", "if self.put_head(&record, condition).await? {"),
            ("unborn retirement occupies the same head key by a create-only write",
             "match self.registers.put(&head_key(db), receipt.bytes().into(), Condition::Absent).await {",
             "match self.registers.put(&format!(\"{}/retired\", head_key(db)), receipt.bytes().into(), Condition::Absent).await {"),
            ("unborn retirement occupies the same head key by a create-only write",
             "Ok(Some((HeadSlot::RetiredUnborn(prior), _))) if prior == receipt => {",
             "Ok(Some((HeadSlot::RetiredUnborn(prior), _))) => {"),
            ("the retirement receipt is derived from the child, feed key, reservation and decision at head version one",
             "reservation: self.reservation, decision: self.decision, head_version: HeadVersion(1),",
             "reservation: self.decision, decision: self.decision, head_version: HeadVersion(1),"),
        ):
            self.check_rejected_replacements(
                "logkeeper-unborn-retirement", law, original, (replacement,),
                source_root=self.logkeeper_root, manifest=LOGKEEPER_UNBORN_RETIREMENT,
            )

    def test_image_completeness_compares_versions_against_the_root_frontier(self):
        shell = "image-frontier"
        for law, original, replacement in (
            ("image_complete compares versions against the root's frontier",
             "slot.scalars.flushed <= frontier)", "slot.scalars.flushed < frontier)"),
            ("parking judges the image against the newest root's frontier",
             "if !head.catalog().image_complete(newest.root_publish.frontier) || !state.names_newest_root()? {",
             "if !head.catalog().image_complete(Version(newest.root_publish.through.0)) || !state.names_newest_root()? {"),
            ("a catalog publish judges the image against the newest root's frontier",
             "if !head.catalog().image_complete(newest.root_publish.frontier) || state.names_newest_root()? {",
             "if !head.catalog().image_complete(Version(newest.root_publish.through.0)) || state.names_newest_root()? {"),
            ("compaction judges the image against the catalog's frontier",
             "catalog.image_complete(catalog.frontier())", "catalog.image_complete(Version(catalog.at().0))"),
        ):
            self.check_rejected_replacements(shell, law, original, (replacement,))

    def test_shard_records_are_refused_before_reserving_and_fold_only_the_global_set(self):
        shell = "shard-records"
        reserve = "reserve_control refuses every shard record but Place and Adopted before reserving a position"
        group = "append_group refuses a group holding such a record before reserving any position"
        fold = "replay folds the stage-2 records Prepare, Stream and Mark into the placement map and no other shard kind"
        for law, original, replacement in (
            (reserve, "            && !matches!(record, ShardRecord::Place { .. } | ShardRecord::Adopted { .. })\n        {\n            return Err(record.unsupported());\n        }\n        let at = self.database.write_state.writer.as_mut().ok_or_else(no_writer)?.reserve()?;",
             "            && !matches!(record, ShardRecord::Place { .. } | ShardRecord::Adopted { .. } | ShardRecord::Prepare { .. })\n        {\n            return Err(record.unsupported());\n        }\n        let at = self.database.write_state.writer.as_mut().ok_or_else(no_writer)?.reserve()?;"),
            (group, "            return Err(record.unsupported());\n        }\n        let mut writes = Vec::with_capacity(records.len());\n        for record in records {\n            writes.push(self.reserve_control(writer_epoch, record)?);\n        }",
             "        }\n        let mut writes = Vec::with_capacity(records.len());\n        for record in records {\n            writes.push(self.reserve_control(writer_epoch, record)?);\n        }"),
            (fold, "            Record::Shard(record @ (ShardRecord::Prepare { .. } | ShardRecord::Stream { .. } | ShardRecord::Mark { .. })) => {\n                if !self.rooted(frame_version) {\n                    self.transactions.fold_control(|meta| meta.fold_shard_record(record, frame_version.0))?;",
             "            Record::Shard(record @ (ShardRecord::Prepare { .. } | ShardRecord::Stream { .. } | ShardRecord::Mark { .. } | ShardRecord::Xact { .. })) => {\n                if !self.rooted(frame_version) {\n                    self.transactions.fold_control(|meta| meta.fold_shard_record(record, frame_version.0))?;"),
        ):
            self.check_rejected_replacements(shell, law, original, (replacement,))

    def test_a_head_s_lineage_erasures_and_snapshot_replacement_keep_its_metadata(self):
        self.check_rejected_replacements(
            "funded-clock-range", "the lineage erasures keep a head's metadata",
            "Self { rows: Arc::new(IndexRows::new(snapshot, Arc::clone(self.catalog()))), meta: self.meta }",
            ("Self { rows: Arc::new(IndexRows::new(snapshot, Arc::clone(self.catalog()))), meta: Arc::new(DbHead::genesis([0; 16])) }",),
        )

    def test_the_home_grant_is_todays_reservation(self):
        shell = "funded-clock-range"
        for law, original, replacement in (
            ("an aligned grant starts at the larger of the version above the last taken and the next log position's version",
             "Version(self.last.0.checked_add(1).ok_or_else(exhausted)?).max(stream.version(after.next_lsn)?);",
             "Version(self.last.0.checked_add(1).ok_or_else(exhausted)?);"),
            ("a framed request takes the next version for its terminal and a single one takes none",
             "Slots::One => None,", "Slots::One => Some(Version(version.0.checked_add(1).ok_or_else(exhausted)?)),"),
            ("a grant's floor is the maximum floor of its batch",
             ".map(|request| request.floor).max()", ".map(|request| request.floor).next()"),
            ("the sequencer grants time after the database-wide predecessor at its batch's maximum floor",
             "observed_at(request.time, floor.0)", "request.time"),
            ("a grant's frame carries its versions and its time",
             "Frame::at(self.version).granted(self.time)",
             "Frame::at(self.version)"),
            ("resuming sets the last version",
             "self.last = last;",
             "let _ = last;"),
            ("taking a grant raises the last version to the grant's last",
             "self.last = self.last.max(last);", "self.last = last;"),
            ("a witnessed grant starts strictly above the last taken version at the next log position and assigns time after the pipeline predecessor",
             "if version <= self.sequencer.last() {",
             "if version < self.sequencer.last() {"),
            ("a witnessed grant starts strictly above the last taken version at the next log position and assigns time after the pipeline predecessor",
             "time: self.pipeline.assign_witnessed_time(witnessed),",
             "time: Ok(witnessed.upper()),"),
            ("the grant's predecessor is the durable head's cut while nothing is staged, else the staged metadata's head",
             "if self.staged.is_empty() { self.durable.head().cut() } else { self.meta.head() }",
             "self.durable.head().cut()"),
            ("an appended decision takes its grant at the next log position and moves past its last",
             "self.sequencer.took(grant.last());",
             "self.sequencer.took(grant.version);"),
            ("an appended decision takes its grant at the next log position and moves past its last",
             "self.next = next(stream.own_lsn(grant.last())?)?;",
             "self.next = next(self.next)?;"),
        ):
            self.check_rejected_replacements(shell, law, original, (replacement,))

    def test_an_aligned_replay_turns_multiplexed_at_the_first_multiplexed_frame(self):
        shell = "aligned-switch"
        for law, original, replacement in (
            ("an aligned home replay switches at the first multiplexing frame, before anything of it is read",
             "            self.begin_sharded()?;\n", "            return Err(invalid(\"unsupported\"));\n"),
            ("the switch records every retained applied frame on home's stream at its aligned version, then reads multiplexed",
             "        for at in first..=self.head.0 {\n            self.home.push_frame(Lsn(at), &stream)?;\n        }\n", "        let _ = (first, stream);\n"),
            ("another stream's frame, a split's Place or Adopted, a cross-shard record and each stage-2 record multiplex",
             "|| cross_shard(record) || stage_2(record))\n}", "|| cross_shard(record))\n}"),
            ("another stream's frame, a split's Place or Adopted, a cross-shard record and each stage-2 record multiplex",
             "if matches!(record, ShardRecord::Place { .. } | ShardRecord::Adopted { .. }) || cross_shard",
             "if cross_shard"),
            ("a root of roots or an own stream opens a home replay multiplexed",
             "|| head.meta.shard_placement().own_streams().next().is_some() {", "{"),
            ("a replay folds a frame's witness into its fold metadata",
             "            self.transactions.fold_control(|meta| Ok(meta.witnessed(Timestamp(witness.lo))))?;\n        }\n        if self.witnesses.len() > 1 {",
             "            let _ = witness;\n        }\n        if self.witnesses.len() > 1 {"),
            ("an opened replay retaining a multiplexing frame turns multiplexed",
             "if !state.sharded && decoded.iter().any(|decoded| only_shards_hold(&decoded.entry.0)) {",
             "if false && decoded.iter().any(|decoded| only_shards_hold(&decoded.entry.0)) {"),
            ("home ships every stage-2 record to the shards",
             "ShardRecord::Prepare { .. } | ShardRecord::Stream { .. } | ShardRecord::Mark { .. })) {\n        return true;",
             "ShardRecord::Stream { .. })) {\n        return true;"),
            ("every shard writer folds Prepare, Stream and Mark at their versions",
             "Record::Shard(stage_2 @ (ShardRecord::Prepare { .. } | ShardRecord::Stream { .. } | ShardRecord::Mark { .. })) => {\n                self.pipeline",
             "Record::Shard(stage_2 @ ShardRecord::Stream { .. }) => {\n                self.pipeline"),
            ("home's writer of shards folds every frame's witness after a split, as its replay of home's log does",
             "        self.pipeline.fold_control(|meta| Ok(meta.witnessed(lo)))\n",
             "        let _ = lo;\n        Ok(())\n"),
            ("home's writer of shards folds every frame's witness after a split, as its replay of home's log does",
             "        if self.shard != ShardId::HOME {\n            return Ok(());\n        }\n        let Some(lo) = self.port.carried_witness()",
             "        let Some(lo) = self.port.carried_witness()"),
            ("a root of roots folds the witnesses home's log carries and those its group's first frame carries",
             "home.carried_witness().max(home.pending_witness())", "home.carried_witness()"),
        ):
            self.check_rejected_replacements(shell, law, original, (replacement,))

    def test_a_write_carrying_an_erased_unit_is_refused_on_every_path(self):
        shell = "erased-units"
        for law, original, replacement in (
            ("a fresh read is served only once the database resolved every family erase its chain holds (R5c)",
             "erasure.refresh_ledgers_now().await?;", "erasure.refresh_ledgers().await?;"),
            ("the erased-unit check refuses Erased naming the first closed unit and passes a port failure through",
             "if ledger.is_erased(unit)? {", "if false && ledger.is_erased(unit)? {"),
            ("the erased-unit check refuses Erased naming the first closed unit and passes a port failure through",
             "if ledger.is_erased(unit)? {", "if ledger.is_erased(unit).unwrap_or(false) {"),
            ("a unit marker lives in the reserved xt schema",
             'TableRef::new("xt", "erased_units")', 'TableRef::new("public", "erased_units")'),
            ("the unit digest hashes the unit under its dedicated domain",
             '    digest.update(b"rtdb.erased-unit.v1\\0");\n', ""),
            ("no transaction writes the xt schema, so only an erase by unit closes a unit",
             'matches!(schema, "xt" | ', 'matches!(schema, '),
            ("every row a decision puts is checked against the units closed at its head before it is written",
             "                    rtdb_typed::erase::check_units(&*self, units.iter().map(Vec::as_slice))?;\n", ""),
            ("every row a decision puts is checked against the units closed at its head before it is written",
             "rtdb_typed::erase::check_units(&*self, units.iter().map(Vec::as_slice))?;",
             "let _ = rtdb_typed::erase::check_units(&*self, units.iter().map(Vec::as_slice));"),
            ("a unit is closed once its marker holds a version at the decision's head or in its own writes",
             ".iter().any(|version| version.cells.is_some()))\n    }\n}\n\nimpl<'a> Candidate<'a> {",
             ".iter().all(|version| version.cells.is_some()))\n    }\n}\n\nimpl<'a> Candidate<'a> {"),
            ("a unit is closed once its marker holds a version at the decision's head or in its own writes",
             "            return Ok(true);\n        }\n        Ok(self.history(", "            return Ok(false);\n        }\n        Ok(self.history("),
            ("a shard other than home holds no marker row: it closes a unit from the ledger its erase global stamped on it (SHARD-v2 A13)",
             "self.meta.shard_placement().is_unit_erased(&digest)",
             "self.meta.shard_placement().is_unit_erased(&[0; 32])"),
            ("a typed submit's judge reads a unit closed by the shard's ledger as closed (SHARD-v2 A13)",
             " || view.meta().shard_placement().is_unit_erased(&digest)", ""),
            ("a typed submit's judge reads a unit its fork family's erase ledgers name as closed (R5b)",
             "if view.head.snapshot().lineage_erasures().closes(&digest) || ", "if "),
            ("a fork-family member closes a unit its chain's erase ledgers name, whenever it was forked or restored (R5b)",
             "if self.view.head.snapshot().lineage_erasures().closes(&digest) {", "if self.view.head.snapshot().lineage_erasures().closes(&[0; 32]) {"),
            ("a unit is closed once its marker holds a version at the decision's head or in its own writes",
             "if self.view.head.snapshot().lineage_erasures().closes(&digest) {", "if false {"),
            ("an erase ledger entry names each unit its erase closed by digest alone (R5b)",
             "inflight_micros, units, resolves, shards, kept_totals }", "inflight_micros, units: Vec::new(), resolves, shards, kept_totals }"),
            ("a family member's read of its chain's ledgers closes every unit their entries name (R5b)",
             "entry.read_into(&mut erased, *db, position, &subjects);", "let _ = (&entry, &subjects);"),
            ("a remask past a moved ancestor's mark closes the units its new entries name (R5b)",
             "entry.read_into(&mut delta, db, position, &subjects);", "let _ = (&entry, &subjects);"),
            ("a descendant's lineage erasures hold every closure of each ledger it merges (R5b)",
             "        self.closed.extend(other.closed.iter().copied());\n", ""),
            ("a unit is closed exactly when an erase of the chain named its digest (R5b)",
             "{ self.closed.contains(unit) }", "{ self.closed.is_empty() && unit.is_empty() }"),
            ("an erase by unit owes the ledger entry naming the units its markers close, even with no version reached (R5b)",
             "    let owed = OwedNotice::with_units(owed, at, t_e, units);\n", ""),
            ("a record putting a unit's marker records an erase, so its entry has a legal deadline (R5b)",
             "                if *table == crate::erased_units::marker_table() {\n                    meta = meta.record_erase()?;\n                }\n", ""),
            ("the owed ledger entry carries the units the erase closed (R5b)",
             "units: owed.units(),", "units: &[],"),
            ("a family member reads every other chain ledger's masking mark afresh before it decides a write (R5b)",
             "        self.refresh_ledgers_now().await?;\n        self.resolve_family_erasures().await\n    }",
             "        self.refresh_ledgers().await?;\n        self.resolve_family_erasures().await\n    }"),
            ("a serial write decision holds the family closure before it reads (R5b)",
             "        self.database.erasure_work().hold_family_closure().await?;\n        let mut admission = self.database.write_view().admit(request)?;",
             "        let mut admission = self.database.write_view().admit(request)?;"),
            ("a grouped decision holds the family closure before any of its writes (R5b)",
             "            return requests.iter().map(|_| Err(error.clone())).collect();", "            let _ = error;"),
            ("a source step holds the family closure before it decides (R5b)",
             "        self.database.erasure_work().hold_family_closure().await?;\n        let mut admission = self.database.write_view().admit_source(step)?;",
             "        let mut admission = self.database.write_view().admit_source(step)?;"),
            ("an erase by unit is a global record of the visible class, so no shard is granted above it before it committed (SHARD-v2 A13, §5 V6')",
             "            || !crate::erased_units::closed_by(tx.effects()).is_empty())", "            || false)"),
            ("an erase's units travel and rest as digests of the unit, one shape for the marker row, the global record and the ledger",
             "EntityId::Binary(UnitDigest::of(unit).0.to_vec())", "EntityId::Binary(unit.to_vec())"),
            ("a record closes the units whose marker rows it puts into the marker table",
             "if *put == table =>", "if *put != table =>"),
            ("a shard folds the units an erase global closes into its head's ledger at the record's version",
             "close_units(&digests, version)", "close_units(&digests, 0)"),
            ("a shard folds the units an erase global closes into its head's ledger at the record's version",
             "        if digests.is_empty() { return Ok(false); }\n        let digests: Vec<[u8; 32]>",
             "        if digests.is_empty() { return Ok(false); }\n        let digests: Vec<[u8; 32]> = Vec::new();\n        let _unused: Vec<[u8; 32]>"),
            ("a replay of home's log folds each erase global into the shard's ledger at its version, as the live shard does",
             "    state.fold_erased_units(&tx, version.0)?;\n", ""),
            ("a shard applies an erase global to its ledger before any later version, in the durable head and every staged decision's metadata",
             "            self.close_units(&closed, global.version)?;\n", ""),
            ("a shard's ledger folds through the pipeline's control fold, which updates the durable head and the staged metadata",
             "self.pipeline.fold_control(|meta| Ok(meta.close_units(digests, at.0)))", "self.pipeline.durable_mut().fold_control_none(digests, at.0)"),
            ("a unit closed keeps its first version, so a record folded twice changes nothing",
             "next.erased_units.entry(*digest).or_insert(at);", "next.erased_units.insert(*digest, at);"),
            ("the erased-unit ledger rests in the placement snapshot a root persists",
             "erased_units: self.erased_units.iter().map(|(digest, &version)| proto::ErasedUnitEntry {",
             "erased_units: Vec::<proto::ErasedUnitEntry>::new().into_iter().map(|_| proto::ErasedUnitEntry {"),
            ("a placement map holding an erased unit is not absent, so its root image carries it",
             "            && self.erased_units.is_empty()\n", ""),
            ("an erase by unit closes each of its units in its own decision",
             "                        self.close_unit(unit)?;\n", "                        let _ = unit;\n"),
            ("a submit's erases close their units before any of its rows are lowered",
             "        ops.push(LoweredOp::CloseUnits(closed.clone()));\n", ""),
            ("a typed submit reads the marker of every unit it puts in its first round",
             "    for unit in submit.put_units() {\n        keys.insert(",
             "    for unit in Vec::<Vec<u8>>::new() {\n        keys.insert("),
            ("the typed judge refuses a put carrying a unit its batch or an earlier erase closed, initial writes included",
             "    for (mutation, write) in initial.into_iter().enumerate() {\n        unerased(view, &closing, &write, mutation)?;\n",
             "    for (mutation, write) in initial.into_iter().enumerate() {\n"),
            ("the typed judge refuses a put carrying a unit its batch or an earlier erase closed, every emitted write included",
             "            unerased(view, &closing, &write, mutation)?;\n            cancellations.removes(view, ordinal, &write)?;\n            append(&mut overlay, &mut writes, write)?;",
             "            cancellations.removes(view, ordinal, &write)?;\n            append(&mut overlay, &mut writes, write)?;"),
            ("a put whose units meet the batch's own erases is refused whatever the order",
             "if let Some(unit) = row.units.intersection(closing).next() {",
             "if let Some(unit) = row.units.intersection(closing).next().filter(|_| false) {"),
            ("a plain or SQL put reads the marker of every unit its row carries in its first round, so a staged erase touches it",
             "                            keys.extend(unit_markers(lineage_keys, Some(units)));\n", ""),
            ("a source step reads the marker of every unit its rows carry in its first round",
             "        keys.extend(unit_markers(head.snapshot().lineage_keys(), cells.and_then(|cells| cells.get(rtdb_typed::model::UNITS))));\n",
             ""),
            ("a shard writer's pipeline decides under the family closure it is built over, at home and at every other shard (R5b)",
             "        pipeline.set_lineage_erasures(Arc::clone(&erasures));\n        Ok(Self {", "        let _ = &erasures;\n        Ok(Self {"),
            ("a shard writer re-reads the family closure before a decision and sets its pipeline's lineage erasures to what it read (R5b)",
             "            self.pipeline.set_lineage_erasures(Arc::clone(&erasures));\n            self.erasures = erasures;", "            self.erasures = erasures;"),
            ("a shard writer re-reads the family closure before a decision and sets its pipeline's lineage erasures to what it read (R5b)",
             "        let erasures = self.family.hold(ancestors).await?;", "        let erasures = self.family.current();"),
            ("a shard writer's batch holds the family closure afresh before any attempt, and a failed hold answers every request (R5b)",
             "        if let Err(error) = self.hold_family().await {\n            return requests.iter().map(|_| Err(error.clone())).collect();\n        }\n", ""),
            ("a cross-shard coordinator holds the family closure before it decides, so a family-closed unit is a Refuse everywhere (R5b)",
             "        self.hold_family().await?;\n        let mut participants = participants;", "        let mut participants = participants;"),
            ("the family closure re-reads every other chain ledger's masking mark afresh from the object store, never through home (R5b)",
             "read.reader.refresh(&chain, read.limit, AncestorMarks::Fresh).await", "read.reader.refresh(&chain, read.limit, AncestorMarks::Leased).await"),
            ("home's writer and every other shard's writer read the family closure over the database's erasure reader (R5b)",
             "let family = FamilyClosure::over(\n            Arc::clone(&self.erasure_reader)", "let family = FamilyClosure::alone();\n        let _ = FamilyClosure::over(\n            Arc::clone(&self.erasure_reader)"),
            ("the shard factory hands every writer it builds the database's family closure (R5b)",
             "            family: Arc::clone(&self.family),\n", "            family: FamilyClosure::alone(),\n"),
            ("home's own writer is built over the database's family closure (R5b)",
             "            family: Arc::clone(&family),\n        })?;", "            family: FamilyClosure::alone(),\n        })?;"),
        ):
            self.check_rejected_replacements(shell, law, original, (replacement,))

    def test_a_family_erase_is_resolved_on_home_over_every_shard_and_waited_for_by_the_others(self):
        shell = "family-resolve"
        for law, original, replacement in (
            ("home's resolution of a family erase asks a global grant, so it gates every shard but home through its version (SHARD-v2 §5 V6', R5c)",
             "global: true }],", "global: false }],"),
            ("the resolution's unit seek reads every shard at the version below its own (SHARD-v2 R5c)",
             "cross::resolve_kernel_across(&mut self.pipeline, &buffers, peers, self.shard, &kernel, admission,",
             "cross::resolve_kernel_across(&mut self.pipeline, &buffers, None, self.shard, &kernel, admission,"),
            ("only home appends a family erase's resolution (SHARD-v2 R5c)",
             "if self.shard != ShardId::HOME {\n            return Err(Anomaly::from_code(crate::errors::SHARD_UNSUPPORTED, \"Only home",
             "if false {\n            return Err(Anomaly::from_code(crate::errors::SHARD_UNSUPPORTED, \"Only home"),
            ("home resolves each family erase it has not resolved before its batch (SHARD-v2 R5c)",
             "self.family_resolved.insert(key);", "let _ = key;"),
            ("a shard other than home refuses its batch, retryably, until home's resolution is folded on it (SHARD-v2 R5c)",
             "if self.awaits_home_resolution(&owed) {\n            return Err(", "if false {\n            return Err("),
            ("a shard that refuses first takes what home forwarded, since the resolution is a global only a grant or a catch-up ships (SHARD-v2 R5c)",
             "self.catch_up().await?;", "let _ = ();"),
            ("a shard folds a resolution into the rows it owns, at the record's version (SHARD-v2 R5c)",
             "placement.owner(place).shard == own)?;", "placement.owner(place).shard != own)?;"),
            ("a record at or below the shard's head folds nothing again (SHARD-v2 R5c)",
             "|| version.0 <= self.pipeline.durable().cut().basis.position()", "|| false"),
            ("a resolution whose grant wrote nothing releases its versions, so home's gate does not wait on them (SHARD-v2 R5c)",
             "Ok(Decision::Answer(receipt)) => {\n                self.release_granted(versions).await;\n",
             "Ok(Decision::Answer(receipt)) => {\n"),
            ("a shard writer's hold of the family closure ends in its resolution hold (SHARD-v2 R5c)",
             "        self.hold_family_resolved().await\n    }", "        Ok(())\n    }"),
            ("a shard applies a resolution global to its own rows before any later version (SHARD-v2 R5c)",
             "            self.fold_resolution(&tx, global.version).await?;\n", ""),
            ("a replay of home's log folds each resolution global into the rows the shard owns, as the live shard does (SHARD-v2 R5c)",
             "            fold_resolution(state, buffers, global.version, &global.sections, own).await\n", "            Ok(())\n"),
            ("home's part folds its own frames whole, and a replay folds a resolution's effects only at a version above its head (SHARD-v2 R5c)",
             "\n        || version.0 <= state.cut().basis.position()", ""),
            ("a kernel decision's unit seek reads the other shards' rows through the peer read rounds, not this shard's head alone (SHARD-v2 R5c)",
             "Some(peers) => resolve_keys_across(pipeline, buffers, peers, head, keys, admission, decide).await,",
             "Some(_) => resolve_prefetched(pipeline, head, buffers, keys, admission, decide).await,"),
            ("a database of shards resolves a family erase on home's writer with every writer at rest, then every shard folds it (SHARD-v2 R5c)",
             "        self.resume();\n        self.rest().await?;\n        let home = self.writers.get_mut(",
             "        self.rest().await?;\n        let home = self.writers.get_mut("),
            ("a database of shards resolves a family erase on home's writer with every writer at rest, then every shard folds it (SHARD-v2 R5c)",
             "        for writer in self.writers.values_mut() {\n            writer.catch_up().await?;\n        }\n        Ok(receipt)",
             "        Ok(receipt)"),
            ("a member of a database of shards resolves through home's writer, and waits for its shard runtime (SHARD-v2 R5c)",
             "if !sharded && self.database.options.shards.get() > 1 {\n            return Ok(());\n        }",
             "if false {\n            return Ok(());\n        }"),
            ("an erase entry names the shard streams' databases its database owned when it wrote the entry (SHARD-v2 R5c)",
             "resolves: owed.resolves(), scope, shards,", "resolves: owed.resolves(), scope, shards: Vec::new(),"),
            ("the shard follower's read-admission gate refuses retryably while a family erase's resolution is not folded (SHARD-v2 R5c)",
             "if awaits_resolution(&masks.unresolved(), placement) {", "if false {"),
            ("the family closure's gate is the one test a read's admission shares (SHARD-v2 R5c)",
             "require_resolved_in(&self.current(), placement)", "Ok(())"),
            ("a read's admission refuses a family erase unresolved in the shard's folded map through the one shared test (SHARD-v2 R5c)",
             "rtdb_writer::shard::require_resolved_in(&self.masks, placement)", "Ok(())"),
            ("a follower's read across shards is admitted per shard through the replica-read admission's family closure, not only through its own folded state (SHARD-v2 R5c)",
             "admission.require_resolved_at(head.shard_placement())?;", ""),
            ("an erase by unit on a database of shards is acknowledged only once its ledger entry is written and its family-resolution due armed (SHARD-v2 R5c)",
             "Ok(receipt) if receipt.erasure.is_some() => database.ledger_sharded_erase(receipt).await,", "Ok(receipt) if receipt.erasure.is_some() => Ok(receipt),"),
            ("a sharded erase writes its owed ledger entry, which arms the family-resolution due, then reports its dues (SHARD-v2 R5c)",
             "self.erasure_work().finish_owed_erasure().await?;\n        self.erasure().report_due().await;\n        Ok(receipt)", "self.erasure().report_due().await;\n        Ok(receipt)"),
            ("a sharded erase writes its owed ledger entry, which arms the family-resolution due, then reports its dues (SHARD-v2 R5c)",
             "self.applied_through(receipt.basis.position()).await?;\n        self.erasure_work()", "self.erasure_work()"),
            ("a resolution is awaited while any unit it names is open in the shard's erased-units ledger (SHARD-v2 R5c)",
             "erase.units.iter().any(|unit| !placement.is_unit_erased(unit))", "erase.units.iter().any(|unit| placement.is_unit_erased(unit))"),
            ("a fork family member's resolution closes each unit it names at its own version (SHARD-v2 R5c)",
             "Effect::FamilyErase { units, .. } => units.iter().map(|unit| UnitDigest(*unit)).collect(),", "Effect::FamilyErase { .. } => Vec::new(),"),
            ("an erase entry's shard streams are written once each and absent at N = 1 (SHARD-v2 R5c)",
             "    #[serde(default, skip_serializing_if = \"Vec::is_empty\")]\n    pub shards:", "    #[serde(default)]\n    pub shards:"),
            ("an erase is pending until every shard's database of the issuer is covered (SHARD-v2 R5c)",
             "\n            || shards.iter().any(|shard| !evidence.covered.contains_key(shard))\n        {\n            return Ok(ErasureState::Pending",
             "\n        {\n            return Ok(ErasureState::Pending"),
            ("a member's resolution is purged only once every shard's database of the member is covered (SHARD-v2 R5c)",
             "let shards = entry.shards();\n        if !evidence.covered.contains_key(member)",
             "let shards = Vec::<uuid::Uuid>::new();\n        if !evidence.covered.contains_key(member)"),
        ):
            self.check_rejected_replacements(shell, law, original, (replacement,))

        self.check_rejected_replacements(
            "erased-units", "a root's erase by unit is purged only once every live family member purged its resolution (R5c)",
            "family_purged(&site, &family, &mut routers, &mut kept_totals).await?",
            ("Some(Vec::new())",),
        )

    def test_the_erase_job_plans_every_shard_database_of_a_sharded_member(self):
        shell = "erase-shards"
        for law, original, replacement in (
            ("the erase job's plan lists, after each database it reaches, the shard stream databases that database seats and whose roots it lists (SHARD-v2 R5c)",
             "members.push(member);\n            members.extend(shards);", "members.push(member);\n            let _ = shards;"),
            ("a shard stream's database is a member of its own, named by its stream's database and read through its listed root (SHARD-v2 R5c)",
             "let Some(listed) = home.catalog.shard_roots().iter().find(|listed| listed.shard == shard) else { continue };",
             "let Some(listed) = home.catalog.shard_roots().iter().find(|listed| listed.shard == ShardId::HOME) else { continue };"),
            ("a shard's catalog is installed from its listed root, under home's keys (SHARD-v2 R5c)",
             "BoundedCatalog::install(listed.root.clone(), store.clone(), self.storage.object_names(home.database).await?",
             "BoundedCatalog::install(home.root.clone(), store.clone(), self.storage.object_names(home.database).await?"),
            ("a shard member's coverage is the log position its listed root reaches (SHARD-v2 R5c)",
             "root: listed.root.clone(), catalog: Arc::new(catalog), through: listed.through.0", "root: listed.root.clone(), catalog: Arc::new(catalog), through: home.through"),
            ("a shard stream's database is a member once, whatever databases of the family seat it (SHARD-v2 R5c)",
             "if seen.contains(&database) || members.iter().any(|member| member.database == database) { continue; }", ""),
            ("a shard stream's database that the issuer's root no longer places is covered with the issuer: its files were re-admitted into the issuer's catalog or its database is disposed (SHARD-v2 R5c)",
             "&outcome.reached, &gone).await?;", "&outcome.reached, &[]).await?;"),
            ("coverage is recorded for each gone shard database (SHARD-v2 R5c)",
             "for database in gone {", "for database in gone.iter().take(0) {"),
            ("a shard member's keys and successor scopes are those of the database whose keyring published it (SHARD-v2 R5c)",
             "follows(member.keys, &member.chain)", "follows(member.database, &member.chain)"),
        ):
            self.check_rejected_replacements(shell, law, original, (replacement,))

    def test_a_burst_keeps_several_batches_in_flight_and_settles_a_failure_behind_it_once(self):
        shell = "group-commit"
        for law, original, replacement in (
            ("several batches are in flight: each is sent as soon as it is prepared, and the oldest lands and is published first",
             'let InFlight { waiters, writer_epoch, .. } = flight.pop_front().expect("the batch that landed");',
             'let InFlight { waiters, writer_epoch, .. } = flight.pop_back().expect("the batch that landed");'),
            ("several batches are in flight: each is sent as soon as it is prepared, and the oldest lands and is published first",
             "Sending::Sent(sent) => flight.push_back(InFlight {", "Sending::Sent(sent) => flight.push_front(InFlight {"),
            ("a send the seat refuses Busy claims nothing and is sent again first, in position order",
             "Sending::Busy(batch) => {\n                    unclaimed.push_front((waiters, batch));",
             "Sending::Busy(batch) => {\n                    unclaimed.push_back((waiters, batch));"),
            ("nothing is sent behind a group that holds, and a group reserves deadlines only after older sends returned",
             "!flight.back().is_some_and(|batch| batch.sent.holds)", "!flight.back().is_some_and(|_| false)"),
            ("nothing is sent behind a group that holds, and a group reserves deadlines only after older sends returned",
             "if batch.row_deadlines.is_some() && !flight.is_empty() {", "if false {"),
            ("rolling groups hold the pipeline and deadline groups hold it through reservation and settlement",
             "return Sending::Sent(Sent { holds: true, landed: Box::pin(landed) });",
             "return Sending::Sent(Sent { holds: false, landed: Box::pin(landed) });"),
            ("rolling groups hold the pipeline and deadline groups hold it through reservation and settlement",
             "let holds = pending.holds();", "let holds = false;"),
            ("every later batch in flight is drained behind a failure, and only batches no member holds are sent again, once",
             "matches!(failed, AppendFailed::Definite { .. })", "matches!(failed, _)"),
            ("every later batch in flight is drained behind a failure, and only batches no member holds are sent again, once",
             "if !resent && stopped.is_none() && failures", "if stopped.is_none() && failures"),
            ("a write behind an unknown failure is answered unknown, never withdrawn",
             "AppendFailed::Unknown(AttemptError::SegmentLog(error)) => interrupted(super::segment_log_error(error)),",
             "AppendFailed::Unknown(AttemptError::SegmentLog(_)) => withdrawn(),"),
            ("unknown on any group, or a failure after a group committed, is unknown for the whole batch",
             "            Err(error) => return Err(AppendFailure::Unknown(write_error(error))),",
             "            Err(error) => return Err(AppendFailure::of(error)),"),
            ("unknown on any group, or a failure after a group committed, is unknown for the whole batch",
             "return Err(AppendFailure::Unknown(write_error(error)));\n            }\n            for (at, group) in deferred {",
             "return Err(AppendFailure::of(error));\n            }\n            for (at, group) in deferred {"),
            ("only a definite refusal other than equivocation leaves a batch to be sent again",
             "Self::Unknown(SegmentLogError::Equivocated { held: held.map(|held| *held), sent: *sent })",
             "Self::Definite(SegmentLogError::Equivocated { held: held.map(|held| *held), sent: *sent })"),
            ("a later group the seat cannot take now is sent only after every earlier group returned, through the rolling append, and holds the pipeline",
             "let holds = !deferred.is_empty();", "let holds = false;"),
            ("a later group waits for room in the seat's pipeline, never for the capability",
             "&& !sent.is_empty() && seat.writer.room().await {", "&& !sent.is_empty() && { seat.writer.ready().await; true } {"),
        ):
            self.check_rejected_replacements(shell, law, original, (replacement,))
        self.check_rejected_replacements(
            "seat-roll", "an append in flight shares the capability until its outcome returns, so a roll or withdrawal waits for it",
            "let appended = observed(&stand, pending.await);\n            drop(held);",
            ("drop(held);\n            let appended = observed(&stand, pending.await);",),
        )
        self.check_rejected_replacements(
            "seat-roll", "an append in flight shares the capability until its outcome returns, so a roll or withdrawal waits for it",
            "Arc::clone(&self.held).try_read_owned().map_err(|_| WriteError::Definite(Refusal::Busy))?;\n        self.send_on(held, at, records, kind)",
            ("Arc::clone(&self.held).try_read_owned().map_err(|_| WriteError::Definite(Refusal::Busy))?;\n        drop(held);\n        self.send(at, records, kind)",),
        )

    def test_row_deadlines_group_with_neighbours_and_settle_each_keeper_append(self):
        for law, original, replacement in (
            ("the contiguous order and size bound group queue records regardless of deadline transitions",
             "&& staged.front().is_some_and(|next| next.write.at == position)",
             "&& staged.front().is_some_and(|next| next.write.at == position && (writes.is_empty() || !row_deadlines::reserves(&next.write)))"),
            ("deadline transitions fold in group order over the prior write's roots",
             "edits.stage(&index, roots, &mut timers, &mut ended)", "edits.stage(&index, before, &mut timers, &mut ended)"),
            ("each exact keeper group settles before the next, and a partial append reports Unknown",
             "if landed.is_some() { error.after_prefix() } else { error }", "error"),
            ("an arming is published before its exact keeper group and ended slots are forgotten after settlement",
             "reporter.arm_row_deadline(self.reported.0, timer).await", "Ok(())"),
            ("an arming is published before its exact keeper group and ended slots are forgotten after settlement",
             "settle(&self.log).await?;", ""),
        ):
            self.check_rejected_replacements("group-commit", law, original, (replacement,))
        for original, replacement in (
            ("batch.seal.last == append.at && commitment == append.commitment", "commitment == append.commitment"),
            ("else { batch.seal.plain_root }", "else { *commit }"),
        ):
            self.check_rejected_replacements(
                "row-deadline-head", "settling a row append verifies the end and whole authenticated group before selecting new roots",
                original, (replacement,),
            )

    def test_reserved_keeper_groups_use_their_own_acknowledged_witness(self):
        for law, original, replacement in (
            ("a reserved keeper group updates its own acknowledged witness and checks the end",
             "let upper = Timestamp(ack.witnessed.hi);", "let upper = Timestamp(ack.witnessed.lo);"),
            ("a reserved keeper group updates its own acknowledged witness and checks the end",
             "if ack.end != expected {", "if false {"),
            ("the upper bound of a reserved writer group covers every acknowledged keeper group",
             "previous.max(upper)", "previous.min(upper)"),
        ):
            self.check_rejected_replacements("append-witness", law, original, (replacement,))

    def test_group_commit_of_queued_writes_at_home_and_at_a_shard_writer(self):
        shell = "group-commit"
        take = "a group is a prefix of the queue in arrival order: the first batch always, then batches within GROUP_FRAMES"
        run = ("every request that reaches one shard joins the batch in arrival order, an adapter submission included; "
               "a cross-shard request shares its append with the batch before it")
        head = "            let ready = self.ready(request);\n            match self.cross_participants(&ready) {"
        for law, original, replacement in (
            (take, "if taken > 0 && frames + queued.batch.frames.len() > GROUP_FRAMES {", "if taken > 0 {"),
            (take, "        taken += 1;\n        frames += queued.batch.frames.len();\n", "        taken += 1;\n        break;\n"),
            ("a group holds at most today's group size", "const GROUP_FRAMES: usize = 64;", "const GROUP_FRAMES: usize = usize::MAX;"),
            ("a group's frames are laid out by version", "        frames.sort_by_key(|(version, ..)| *version);\n", ""),
            (run, head,
             "            let ready = self.ready(request);\n            if ready.transact.adapter_submit().is_some() {\n                replies.extend(self.transact_batch(&std::mem::take(&mut batch)).await);\n            }\n            match self.cross_participants(&ready) {"),
            (run, "                None => batch.push(ready),\n            }\n            if batch.len() == BATCH {",
             "                None => batch.push(ready),\n            }\n            if batch.len() == 1 {"),
            ("a batch is one grant request, one ask for each request admitted",
             "applied_through: Version(self.pipeline.durable().cut().basis.position()), asks,\n            };\n            let granted",
             "applied_through: Version(self.pipeline.durable().cut().basis.position()), asks: Vec::new(),\n            };\n            let granted"),
            ("a request refused at admission is refused alone and its batch-mates go on",
             "Err(error) => planned[index] = Some(Planned::Reply(Err(error))),\n            }\n        }\n        let mut receipts",
             "Err(error) => return Err(error),\n            }\n        }\n        let mut receipts"),
            ("a batch is one append to the shard's own log, its terms asking nothing of home's group",
             "terms: AppendTerms { admit_before: None }, shard: self.shard,",
             "terms: AppendTerms { admit_before: Some(Timestamp::MIN) }, shard: self.shard,"),
            ("on a multiplexed log the cut's position is its frame's, never through home's aligned offset",
             "        if state.sharded() {\n            return state.home.lsn(version)",
             "        if false {\n            return state.home.lsn(version)"),
            ("a write's caller prefetches its reads at the writer's last published snapshot before queueing it",
             "            work.prefetched = self.prefetch(&work.request, &work.claims, work.origin.visibility()).await;\n", ""),
            ("the writer reads again only the snapshot keys a later decision touched and the first-round keys the snapshot lacks, at its own head",
             "let touched = reads.touched(mark.position, &written);", "let touched = BTreeSet::new();"),
            ("the writer reads again only the snapshot keys a later decision touched and the first-round keys the snapshot lacks, at its own head",
             "    stale.extend(keys.into_iter().filter(|key| !reads.contains(key)));\n", ""),
            ("the writer reads again only the snapshot keys a later decision touched and the first-round keys the snapshot lacks, at its own head",
             "pipeline.staged_since(mark)", "Some((Vec::new(), Vec::new()))"),
            ("the overlay brings touched reads forward from the contiguous staged decisions under the head's erasures",
             "let mut stale = reads.bring_forward(touched, &staged, cut, head.snapshot().lineage_erasures(), admission)?;",
             "let mut stale = touched;"),
            ("the same contiguous decisions provide their footprints and events, across acknowledgement",
             "Some(self.written_since(mark)?", "Some(self.written_since(SnapshotMark { position: self.durable.cut().basis.position(), ..mark })?"),
            ("replacing the representation of the acknowledged prefix preserves the snapshot generation",
             "self.durable.rebase(head)", "self.next_generation(); self.durable.rebase(head)"),
            ("a new range or seek identity needs the retained snapshot point history",
             "let Some(history) = points.get(&(table.clone(), event.iid)) else { return Ok(false); };",
             "let history = &Vec::new();"),
            ("bringing forward adds only a staged event of an entity the key holds, and gives back every key it cannot bring forward",
             "if staged.iter().any(|write| !write.index_changes().is_empty() || write.renews_tables()) {",
             "if staged.iter().any(|write| write.renews_tables()) {"),
            ("bringing forward adds only a staged event of an entity the key holds, and gives back every key it cannot bring forward",
             "for event in written.iter().filter(|event| event.iid == *iid) {", "for event in written.iter() {"),
            ("a snapshot's reads are brought forward only while the head is the snapshot plus every decision staged on it",
             "if mark.generation != self.generation || mark.position > head {", "if mark.position > head {"),
            ("a snapshot's reads are brought forward only while the head is the snapshot plus every decision staged on it",
             "(contiguous && through == head).then_some(written)", "contiguous.then_some(written)"),
            ("every staged decision records what it wrote",
             "        self.written.push_back(WrittenDecision { footprint, write: Arc::clone(&write), bytes });\n", ""),
            ("a withdrawal, a recovered or folded record, new lineage erasures and any other change to the durable head end the snapshot generation",
             "    pub(crate) fn withdraw(&mut self) -> Vec<TxKey> {\n        self.next_generation();\n",
             "    pub(crate) fn withdraw(&mut self) -> Vec<TxKey> {\n"),
            ("a withdrawal, a recovered or folded record, new lineage erasures and any other change to the durable head end the snapshot generation",
             "    pub(crate) fn durable_mut(&mut self) -> &mut TransactState {\n        self.next_generation();\n",
             "    pub(crate) fn durable_mut(&mut self) -> &mut TransactState {\n"),
            ("a prefetched key is touched where a later write meets it, and a read at the cut's time by any write",
             "if range.valid_at().is_none() || written.iter()", "if written.iter()"),
            ("a prefetched key is touched where a later write meets it, and a read at the cut's time by any write",
             "for pos in self.batch_times.keys().filter(|pos| **pos > snapshot) {",
             "for pos in self.batch_times.keys().filter(|pos| **pos > snapshot + 1) {"),
            ("a range or seek is touched by a put in its bounds or a write of an entity it holds",
             "\n            || held.iter().any(|(_, events)| events.iter().any(|event| touch.rows.contains_key(&event.iid)))", ""),
        ):
            self.check_rejected_replacements(shell, law, original, (replacement,))
        self.check_forbidden_replacements(shell, "a batch is never cut for an adapter submission", head,
            ("            let ready = self.ready(request);\n            let alone = false;\n            match self.cross_participants(&ready) {",))

    def test_no_request_kind_runs_alone_in_a_shard_writer_s_batch(self):
        shell = "group-commit"
        law = "no request kind runs alone in its batch, and no batch asks home for an append of its own (SHARD-v2 GroupCommitQueuedWrites)"
        entry = "    /// The transaction the request runs.\n    pub fn transact(&self) -> &GuardedWrite {"
        self.check_forbidden_replacements(shell, law, entry,
            ("    pub(super) fn alone(&self) -> bool { self.transact().adapter_submit().is_some() }\n\n" + entry,))
        self.check_forbidden_replacements(shell, law, "    pub admit_before: Option<Timestamp>,\n",
            ("    pub admit_before: Option<Timestamp>,\n    pub alone: bool,\n",))

    def test_home_s_own_timed_global_write_ships_at_its_one_record(self):
        shell = "timed-global"
        for law, original, replacement in (
            ("the cut's time is the grant's and the deadline is judged at the later of the sample and it",
             "let decision_time = now.max(cut.system_time);", "let decision_time = now;"),
            ("a write decided at or past its deadline is refused rtdb/window-expired",
             "if before.is_some_and(|before| time >= before) {", "if before.is_some_and(|before| time > before) {"),
            ("a caller error is refused with no effects and no metadata and still appended",
             "Err(error) if error.is_caller_error() => (Outcome::Refused { error }, Decided::default()),",
             "Err(error) if error.is_caller_error() => (Outcome::Refused { error }, request_effects(request)),"),
            ("a conflict is a caller error",
             "| AnomalyCategory::NotFound | AnomalyCategory::Forbidden | AnomalyCategory::Conflict)",
             "| AnomalyCategory::NotFound | AnomalyCategory::Forbidden)"),
            ("a transaction gates shard grants only by an effect that masks or places, or by a definition",
             "&& (!tx.metadata().defines().is_empty()", "&& (!tx.metadata().is_empty()"),
            ("a transaction gates shard grants only by an effect that masks or places, or by a definition",
             "&& (!tx.metadata().defines().is_empty()", "&& (false"),
            ("a replay folds a global transaction's metadata that names no row and its declared placements",
             "    state.fold_declared_placements(&tx)?;\n", ""),
            ("a live shard applies a shipped transaction's metadata that names no row and its declared placements",
             "if let Some(TransactionRecord::Tx(tx)) = TransactionRecord::from_entry(&global.sections)? {",
             "if let Some(TransactionRecord::Tx(tx)) = None::<TransactionRecord> {"),
            ("a decided transaction's frame holds its transaction's entry alone",
             "                sections: entry,\n", "                sections: rtdb_history::Entry::default(),\n"),
            ("a transaction's entry is its metadata sections, then its TxBatch, and nothing else",
             "        let mut entry = sections.encode()?;\n", "        let mut entry = Vec::new();\n"),
            ("a replay folds a global transaction's metadata that names no row and its declared placements",
             "let Some(TransactionRecord::Tx(tx)) = rtdb_tx::transact::TransactionRecord::from_entry(sections)? else { return Ok(()) };",
             "let Some(TransactionRecord::Tx(tx)) = None::<TransactionRecord> else { return Ok(()) };"),
            ("home's write that is not only puts and deletes may write a global record",
             "fn may_gate(request: &GuardedWrite) -> bool {\n    request.adapter.is_some()",
             "fn may_gate(request: &GuardedWrite) -> bool {\n    false && request.adapter.is_some()"),
            ("a transaction frame ships exactly when it gates shard grants or a shard's replay folds it",
             "rtdb_tx::log_entry::gates_shard_grants(&entry).unwrap_or(true)", "true"),
            ("a transaction frame ships exactly when it gates shard grants or a shard's replay folds it",
             " || rtdb_tx::log_entry::folds_on_shards(&entry).unwrap_or(true)", ""),
            ("a transaction frame ships exactly when it gates shard grants or a shard's replay folds it",
             "rtdb_tx::log_entry::folds_on_shards(&entry).unwrap_or(true)", "false"),
            ("every global a shard's replay folds is shipped to the live shard",
             "Ok(tx.metadata().folds_globally() ||", "Ok(false ||"),
            ("every global a shard's replay folds is shipped to the live shard",
             " || !tx.declared_placements().is_empty())\n}", ")\n}"),
            ("every global a shard's replay folds is shipped to the live shard",
             "else { return Ok(false) };\n    Ok(tx.metadata()", "else { return Ok(false) };\n    Ok(false && tx.metadata()"),
            ("a transaction's metadata folds on shards for a definition, a released hold or a source step",
             "!self.defines.is_empty() || self.source.is_some()", "self.source.is_some()"),
            ("a transaction's metadata folds on shards for a definition, a released hold or a source step",
             "matches!(hold.command, ScopedHoldCommand::Release { .. })", "false"),
            ("home's own global ask is outstanding and armed at its version",
             "                                state.armed.insert(grant.version, Reach::Visible);\n", ""),
            ("a frame of home's passes its outstanding holes out of the gate before settling its own",
             "self.settle_home(holes.into_iter().filter(|hole| *hole < version))", "self.settle_home(std::iter::empty())"),
            ("a resumed home ships home's frames that ship, in version order",
             "            if ships_to_shards(record, sections) {\n                resume.globals.push",
             "            if true {\n                resume.globals.push"),
            ("a resumed home ships home's frames that ship, in version order",
             "        home_frames.sort_by_key(|(version, ..)| *version);\n", ""),
        ):
            self.check_rejected_replacements(shell, law, original, (replacement,))

    def test_a_resumed_home_grants_above_the_log_under_a_later_epoch(self):
        shell = "home-resume"
        for law, original, replacement in (
            ("the runtime's home resumes above the newest stream head at its head's time, and not at one shard",
             "HomeResume::after(last, Some(durable.head().cut().system_time))", "HomeResume::after(last, None)"),
            ("the runtime's home resumes above the newest stream head at its head's time, and not at one shard",
             "let last = match home_stream {", "let last = match None::<Version> {"),
            ("a home resumed below the home epoch its log names is refused",
             "if home_epoch.0 < resume.home_epoch {", "if false {"),
            ("a reseated home runs above the old home's epoch and every epoch the log names",
             "WriterEpoch(previous.home_epoch().0.max(resume.home_epoch).saturating_add(1))", "previous.home_epoch()"),
            ("an ask or a batch is answered only under home's current epoch",
             "home_epoch == home && if shard == ShardId::HOME {", "if shard == ShardId::HOME {"),
            ("of_frames folds home's Place records in version order",
             "        home_frames.sort_by_key(|(version, ..)| *version);\n", ""),
            ("of_frames takes the highest version and time its log names",
             "resume.last = resume.last.max(version);", "resume.last = version;"),
            ("home's log holds home's stream alone, and a frame of another stream is refused",
             "if !matches!(frame.coordinates.stream, FrameStream::Home) {", "if false {"),
            ("a resumed home's time covers every adopted frame, a copied tail's included",
             "self.observe(&copied_record, &copied_sections)?;", "let _ = (copied_record, copied_sections);"),
            ("a resumed home's time covers every adopted frame, a copied tail's included",
             "if let Record::Shard(ShardRecord::Adopted { tail: AdoptedTail::Copied(copied), .. }) = record {",
             "if let Record::Shard(ShardRecord::Adopted { tail: AdoptedTail::Reference { .. }, .. }) = record { let copied: &[Vec<u8>] = &[];"),
            ("a resumed home's sequencer starts above the log's version and its predecessor at the log's time, both raised to the lease",
             "let last = lease.map_or(last, |lease| last.max(Version(lease.through_version)));", "let last = last;"),
            ("raise_time only raises the predecessor",
             "state.previous = Some(state.previous.map_or(time, |previous| previous.max(time)));", "state.previous = Some(time);"),
            ("home's sequencer grants from its last version's successor",
             "Version(self.last.0.checked_add(1).ok_or_else(exhausted)?)", "Version(self.last.0)"),
        ):
            self.check_rejected_replacements(shell, law, original, (replacement,))

    def test_a_resumed_home_has_no_second_way_to_rebuild_its_shipped_globals(self):
        self.check_forbidden_replacements(
            "home-resume", "a resumed home rebuilds its shipped globals only from its log's frames, never by a later restore",
            "    /// The placement map as of home's committed global records.\n",
            ("    pub fn restore_globals(&self, _frames: &[CommittedFrame]) {}\n\n    /// The placement map as of home's committed global records.\n",),
        )

    def test_a_refused_batch_s_versions_are_holes_at_once_and_a_lost_one_s_at_the_next_frame(self):
        shell = "refused-holes"
        for law, original, replacement in (
            ("a refused batch takes every version it names out of its shard's outstanding set at once",
             "let refused: Vec<Version> = batch.frames.iter().map(|frame| frame.version).chain(batch.released.iter().copied()).collect();",
             "let refused: Vec<Version> = Vec::new();"),
            ("a landed frame passes every outstanding version of its stream at or below it and becomes the stream's last",
             "outstanding.split_off(&Version(version.0.saturating_add(1)))", "outstanding.split_off(&Version(u64::MAX))"),
            ("a landed frame passes every outstanding version of its stream at or below it and becomes the stream's last",
             "outstanding.split_off(&Version(version.0.saturating_add(1)))", "outstanding.split_off(&Version(0))"),
            ("anything but a definite refusal leaves the writer uncertain",
             "self.uncertain |= !is_definite(&error);", "self.uncertain |= false;"),
            ("an attempt settles an unknown outcome before it decides",
             "        if self.uncertain {\n            self.catch_up().await?;\n        }\n        Ok(())", "        Ok(())"),
            ("a lost submission releases nothing: it is resolved by a reopen or left outstanding",
             "Err(_) => return Err(error),", "Err(_) => { self.release_granted(); return Err(error) }"),
            ("only a stale, late or home-only-anchor refusal is definite",
             "    is_stale(error)\n        || error.is(&Kind::Conflict(ConflictKind::ShardLate))", "    true\n        || error.is(&Kind::Conflict(ConflictKind::ShardLate))"),
            ("only a stale, late or home-only-anchor refusal is definite",
             "        || error.is(&Kind::Conflict(ConflictKind::ShardAnchorElsewhere))\n", ""),
        ):
            self.check_rejected_replacements(shell, law, original, (replacement,))

    def test_a_log_refusal_is_decided_on_its_code(self):
        law = "a refusal the log service sends is decided on its kind, never on its code (SHARD-v2 R4; rtdb.error.v1 field 2 is reserved)"
        for original, replacement in (
            ("Err(error) if crate::multi::shard::is_fenced(&error) =>", "Err(error) if error.code == rtdb_log::errors::WRITER_FENCED =>"),
            ("Err(error) if crate::multi::shard::is_database_gone(&error) => {}",
             "Err(error) if error.code == rtdb_log::errors::UNKNOWN_DATABASE => {}"),
            ("Err(error) if crate::multi::shard::is_unsupported(&error) => state.xacts.not_landed(shard, v),",
             "Err(error) if error.code == crate::errors::SHARD_UNSUPPORTED => state.xacts.not_landed(shard, v),"),
            ("crate::multi::shard::is_fenced(&error) => {}", "error.code == rtdb_log::errors::WRITER_FENCED => {}"),
        ):
            self.check_forbidden_replacements("shard-fence", law, original, (replacement,))

    def test_an_exact_seal_is_never_awaited_inside_the_actor_loop(self):
        shell = "write-kinds"
        law = "the actor never awaits a typed submit's answer or its seal inside shard_write (SHARD-v2 GroupCommitQueuedWrites)"
        original = "                    let seal_jobs = seal_jobs.clone();\n                    drop(tokio::spawn(async move {\n                        match answer.await {"
        self.check_forbidden_replacements(shell, law, original, (
            "                    let result = match answer.await {\n                        Ok(receipt) => shard_seal(database, receipt).await,\n                        Err(error) => Err(error),\n                    };\n                    let _ = reply.send(result);\n" + original,
            "                    let receipt = answer.await;\n" + original,
        ))
        for law, original, replacement in (
            ("an Exact typed submit's task follows its answer and hands the receipt to the actor to seal",
             "if let Err(closed) = seal_jobs.send((receipt, reply)) {",
             "if let Err(closed) = Err::<(), _>(std::sync::mpsc::SendError((receipt, reply))) {"),
            ("the actor seals a durable receipt between submissions",
             "let result = Box::pin(shard_seal(&mut database, receipt)).await;", "let result = Ok((receipt, None));"),
        ):
            self.check_rejected_replacements(shell, law, original, (replacement,))

    def test_a_timed_write_is_admitted_across_shards(self):
        law = "a timed write is refused across shards"
        original = "        let head = self.pipeline.durable().head();\n        let max_l0 = request.tables()"
        self.check_forbidden_replacements(
            "write-kinds", law, original,
            ("        if request.window.before.is_some() {\n            return Err(Anomaly::from_code(crate::multi::shard::errors::SHARD_CROSS_SHARD, \"timed\"));\n        }\n" + original,))

    def test_a_restricted_decision_reads_under_the_callers_visibility_on_every_shard(self):
        shell = "write-kinds"
        admitted = "an admitted request is an ordinary one unless its visibility restricts, and a restricted one carries it to its decision (SHARD-v2 §4)"
        ready = "a request ready to decide carries its restricted visibility"
        for law, original, replacement in (
            (admitted, "if visibility.is_unrestricted() { Self::Plain(transact) } else { Self::Restricted { transact, visibility } }",
             "Self::Plain(transact)"),
            (admitted, "Self::Restricted { visibility, .. } => Some(visibility),", "Self::Restricted { .. } => None,"),
            (ready, "let visibility = request.visibility();", "let visibility = None;"),
            ("a shard writer's batch decision reads under the caller's visibility (SHARD-v2 §4)",
             "WriteContext::new(FEATURES, claims, None).with_visibility(ready.visibility).with_typed_places(self.typed_places),",
             "WriteContext::new(FEATURES, claims, None).with_typed_places(self.typed_places),"),
            ("a cross-shard coordinator's decision, which reads every other shard at v - 1, reads under the caller's visibility (SHARD-v2 §4)",
             "WriteContext::new(FEATURES, claims, None).with_visibility(ready.visibility).with_typed_places(self.typed_places),",
             "WriteContext::new(FEATURES, claims, None).with_typed_places(self.typed_places),"),
        ):
            self.check_rejected_replacements(shell, law, original, (replacement,))

    def test_the_shard_port_carries_no_visibility(self):
        law = "the shard port carries no visibility: a caller's visibility never crosses a machine on a shard call, so a remote shard cannot widen it (SHARD-v2 §4)"
        self.check_forbidden_replacements(
            "write-kinds", law, "pub struct RemotePeers {",
            ("pub struct RemotePeers {\n    visibility: rtdb_value::labels::DecisionVisibility,",))
        self.check_forbidden_replacements(
            "write-kinds", law, "message Call {", ("message Call {\n  bytes visibility = 9;",))

    def test_every_write_kind_runs_on_its_shard_writer_at_n_above_one(self):
        # RTDB.Multi.WriteKinds laws and Controls.
        shell = "write-kinds"
        window = "a write is decided at its grant, its window judged on the witnessed lower bound where it names a not_before and its floor raised to it otherwise"
        cross = "one doing anything but row work is refused across shards"
        for law, original, replacement in (
            ("a home-only write anchored at another shard's place is refused definitely at home, without a reroute",
             "return Err(home_only_anchor_elsewhere(placement.version(), placement.owner(request.anchor).shard));",
             "return Err(moved(placement.version(), placement.owner(request.anchor).shard));"),
            (window, "let floor = floor.max(grant.witnessed_lo);\n            // A write with", "let floor = floor;\n            // A write with"),
            (window, "let window_now = if request.window.not_before.is_some() { grant.witnessed_lo } else { floor };",
             "let window_now = floor;"),
            (window, "let window_now = if request.window.not_before.is_some() { grant.witnessed_lo } else { floor };",
             "let window_now = if request.window.not_before.is_some() { grant.commit_ts } else { floor };"),
            ("an appended decision lies at exactly its granted version",
             "if position != grant.version.0 {\n                        return Err(Anomaly::from_code(rtdb_fold_persisted::errors::TRANSACTION_ORDER, \"A decision appends at the version it was granted\"));\n                    }\n                    frames.push",
             "frames.push"),
            ("a write not yet in its window releases its version and writes no frame",
             "Ok(Decision::NotYet { retry_after }) => {\n                    released.push(grant.version);",
             "Ok(Decision::NotYet { retry_after }) => {"),
            ("a shard admits a request only at its anchor's owner, and one doing anything but row work only on home",
             "if self.shard != ShardId::HOME && home_only(request) {", "if false && home_only(request) {"),
            ("a cross-shard write is decided after the batch before it, which shares its append",
             "                    let neighbours = std::mem::take(&mut batch);\n                    replies.extend(self.transact_cross_after(",
             "                    replies.push(self.transact_cross_after("),
            ("a granted serving write's grant must outlive its admission", "if now >= *expiry", "if now > *expiry"),
            ("a cross-shard decision reads every other shard at the version below its own",
             "before: Version(version.0.saturating_sub(1))", "before: version"),
            (cross, "if home_only(request) {\n            return Err(Anomaly::from_code(crate::multi::shard::errors::SHARD_CROSS_SHARD,",
             "if false {\n            return Err(Anomaly::from_code(crate::multi::shard::errors::SHARD_CROSS_SHARD,"),
            ("a cross-shard decision judges its window as a shard's does",
             "let floor = if request.window.not_before.is_some() { grant.witnessed_lo } else { floor };",
             "let floor = floor;"),
            ("each participant's share holds the decision's effects at the places it owns",
             "tx.retaining_places_and_routers(&head, |place| placement.owner(place).shard == shard, self.typed_places)?",
             "tx.retaining_places_and_routers(&head, |_place| true, self.typed_places)?"),
            ("every write asks the observed time and no terminal", "time: TimeReq::Observed(floor.0), window: TimeWindow::of(request), global }",
             "time: TimeReq::Observed(floor.0), window: TimeWindow::of(request), global: true }"),
            ("home grants an ordinary batch one version per write, no terminal",
             "time: ask.time, window: ask.window, slots: Slots::One,", "time: ask.time, window: ask.window, slots: Slots::Framed,"),
            ("a request doing anything but row work is routed to home, any other to its anchor's owner",
             "if home_only(transact) { ShardId::HOME } else { self.home.route(transact.anchor).shard }",
             "self.home.route(transact.anchor).shard"),
            (VISIBLE_DISPATCH, "Origin::Scoped(_, reply) => {", "Origin::Scoped(_, reply) if false => {"),
            (VISIBLE_DISPATCH,
             "Origin::Admitted { visibility, reply } => shard_ordinary(database, ShardRequest::admitted(request, visibility), reply).await,",
             "Origin::Admitted { reply, .. } => shard_ordinary(database, ShardRequest::Plain(request), reply).await,"),
            (VISIBLE_DISPATCH,
             "Origin::Admitted { visibility, reply } => shard_ordinary(database, ShardRequest::admitted(request, visibility), reply).await,",
             "Origin::Admitted { visibility, reply } if !visibility.is_unrestricted() => drop(reply),\n        Origin::Admitted { reply, .. } => shard_ordinary(database, ShardRequest::Plain(request), reply).await,"),
            (VISIBLE_DISPATCH,
             "Origin::Local(reply) => shard_ordinary(database, ShardRequest::Plain(request), reply).await,",
             "Origin::Local(reply) => drop(reply),"),
            ("a serving grant names home's writer epoch, is admitted by the register, and is refused once the witnessed upper bound reaches its expiry",
             "if self.keeper_time().await?.upper() >= expiry {", "if self.keeper_time().await?.lower() >= expiry {"),
            ("an ungranted adapter submission must name home's writer epoch", "if epoch != home_epoch {", "if false {"),
            ("a write whose not_before the window instant has not reached is not yet, with no decision",
             "crate::decide::check_not_before(not_before, now)\n    {", "crate::decide::check_not_before(not_before, Timestamp::MAX)\n    {"),
            ("the decision's time is the window instant raised to the grant's time",
             "let decision_time = now.max(cut.system_time);", "let decision_time = now;"),
            ("a deadline is judged at the decision's time, expired at or past it",
             "if before.is_some_and(|before| time >= before) {", "if before.is_some_and(|before| sample >= before) {"),
        ):
            self.check_rejected_replacements(shell, law, original, (replacement,))

    def test_the_serving_layer_reads_across_shards_at_one_complete_version_and_its_feed_emits_each_version_once(self):
        # RTDB.Multi.ShardedServing laws and Controls; fresh_across's completeness is fresh-read's.
        shell = "sharded-serving"
        admitted = "a read across shards routes its statements, every shard for a read held for any statement, and is admitted at the selected cuts"
        feed = "the merged feed reads every shard at one fresh version, each stream above its birth and complete through it"
        rows = "a part emits every write of a key no earlier part of the version emitted, and only then marks its keys"
        for law, original, replacement in (
            ("at one shard a query is admitted on today's path, across shards only through admit_sharded",
             "if let Some(read) = self.admit_sharded(at, statements).await? {", "if let Some(read) = None::<HeldRead> {"),
            (admitted, "            None => every,\n        };\n        let cuts = sharded_read::select(",
             "            None => BTreeSet::from([ShardId::HOME]),\n        };\n        let cuts = sharded_read::select("),
            (admitted, "        for part in &mut cuts.parts {\n            part.head = admission.mask(&part.head);",
             "        for part in &mut cuts.parts {\n            part.head = part.head.clone();"),
            ("the merged feed's progress is bounded by every placed owner's provable version",
             "let fresh = reads.fresh(&reads.every_shard(), None).await?;",
             "let fresh = reads.fresh(&reads.readers.keys().copied().collect(), None).await?;"),
            (feed, "born: *born, complete: fresh.version.0", "born: 0, complete: fresh.version.0"),
            (feed, "complete: fresh.version.0 })", "complete: u64::MAX })"),
            ("a read or feed covers every owner shard of the ranges it touches",
             ".chain(self.placement.shards().filter(|shard| !self.placement.ranges_of(*shard).is_empty()))",
             ".chain(self.readers.keys().copied())"),
            ("a writer's read across shards answers at the version fresh answered, every part at its own cut at or below it",
             "ReadPoint::Head | ReadPoint::Linearizable => fresh.version.0,", "ReadPoint::Head | ReadPoint::Linearizable => u64::MAX,"),
            ("each part reads at its own last batch at or below the read's version",
             "let cut = if current.basis.position() <= version { current }", "let cut = if true { current }"),
            ("the read's cut is its version at the latest part time, taken at the provable version where the version is above it",
             "parts.iter().map(|part| part.cut.system_time).max().unwrap_or(first.system_time)",
             "parts.iter().map(|part| part.cut.system_time).min().unwrap_or(first.system_time)"),
            ("every part of a read across shards opens the tables its catalog holds through the read law at its own cut",
             "statement_cap(super::open(part.head(), part.cut(), &held).await?, part)?",
             "statement_cap(super::read(part.head(), None, part.cut())?, part)?"),
            ("the read law checks pending erasures before it opens a table",
             "    check_erasure_pending(head, cut, tables).await?;\n", ""),
            ("a statement that is not a query routes to every shard, a query to its scans' places, and no shard to home",
             "return Ok(every.clone())", "return Ok(BTreeSet::from([ShardId::HOME]))"),
            ("an unbounded read touches home and every shard holding a range, a bounded read each place's owner",
             "None => std::iter::once(ShardId::HOME)", "None => std::iter::empty()"),
            ("point access names each iid's place for a table placed by a column, Home for a table placed at home",
             "let places = if locality_column.is_none() {", "let places = if true {"),
            ("the places of a statement are none where any scanned table's keys are unbounded",
             "places.extend(keys.places()?.iter().copied());", "places.extend(keys.places().into_iter().flatten());"),
            ("a stream contributes only versions above its birth", "let after = after.max(born);", "let after = after;"),
            ("the feed's progress is the least completeness of its streams and bounds every page",
             "let head = streams.iter().map(|stream| stream.complete).min().unwrap_or(0);",
             "let head = streams.iter().map(|stream| stream.complete).max().unwrap_or(0);"),
            ("a page holds at most limit versions, its cursor the last version it emitted where more remain",
             "(false, Some(_), Some(group)) => group.cut.basis.position(),", "(false, Some(next), Some(_)) => next,"),
            (rows, "append_change_rows(&mut rows, &write.table, &write.id, &write.event, &previous, request.images)?;",
             "if emitted.insert((write.table.clone(), write.event.iid)) { append_change_rows(&mut rows, &write.table, &write.id, &write.event, &previous, request.images)?; }"),
            (rows, ".filter(|write| !emitted.contains(&(write.table.clone(), write.event.iid)))",
             ".filter(|_write| true)"),
        ):
            self.check_rejected_replacements(shell, law, original, (replacement,))

    def test_a_shard_writer_resolves_every_submission_whose_outcome_it_lost(self):
        # RTDB.Multi.LostResolution laws and Controls; the fence's drop of the old epoch's outstanding versions is
        # shard-fence's, the definite set and the uncertain flag refused-holes'.
        shell = "lost-resolution"
        fence_then_read = ("        let epoch = if shard == ShardId::HOME {\n"
                           "            // Home's own writer: its log is home's, appended by home alone, so a lost append of its stream is final only\n"
                           "            // once a later append of home's commits. Home appends a Mark, as `recover_lost` does, and every version\n"
                           "            // the writer was granted and did not land, below it, is a hole: it leaves the outstanding set.\n"
                           "            let home = self.this.upgrade().ok_or_else(|| Anomaly::from_code(rtdb_fold_persisted::errors::TRANSACTION_ORDER, \"Home stopped while its writer reopened\"))?;\n"
                           "            let marker = home.settle_log_end().await?;\n"
                           "            let unlanded: Vec<Version> = self.lock().outstanding.get(&ShardId::HOME)\n"
                           "                .map(|outstanding| outstanding.range(..=marker.through).copied().collect()).unwrap_or_default();\n"
                           "            home.release(ShardId::HOME, &unlanded);\n"
                           "            epoch\n"
                           "        } else {\n"
                           "            let home = self.this.upgrade().ok_or_else(|| Anomaly::from_code(rtdb_fold_persisted::errors::TRANSACTION_ORDER, \"Home stopped while a shard reopened\"))?;\n"
                           "            // From the fence's commit no frame of the old epoch is appended, so the log's end is final for it.\n"
                           "            home.fence(shard, None).await?\n"
                           "        };\n")
        read = "        let landed = self.log.stream_end(shard, after).await?;\n"
        reopen = "a reopen refuses a writer whose epochs are not current, and fences a shard other than home before it reads the stream's end"
        answered = "a lost submission is reopened, what landed answered by its receipts and the rest by the submission's error"
        held = "a reopen holds the fence's epoch and answers the receipts of exactly the frames that landed, then catches up"
        control = "a lost control frame counts as landed only where the reopen found the stream at its grant, and a failed reopen leaves the writer uncertain"
        for law, original, replacement in (
            (reopen, fence_then_read + read, read + fence_then_read),
            (reopen, "            home.fence(shard, None).await?\n", "            epoch\n"),
            (reopen, "if !Self::current(&state, &state.meta, shard, epoch, home_epoch) {\n                return Err(stale(\"The reopened stream's",
             "if false {\n                return Err(stale(\"The reopened stream's"),
            (answered, "receipts = landed;", "receipts = Vec::new();"),
            (answered, "terminal_error = Some(error);", ""),
            (answered, "Err(error) if is_definite(&error) => return Err(error),", ""),
            ("a request is answered by the receipt at its own version and key, else by the reason it has none",
             "receipt.basis.position() == version.0 && receipt.key == ready.transact.key", "receipt.key == ready.transact.key"),
            (held, "self.hold_epoch(reopened.epoch);", ""),
            (held, "receipts.extend(self.pipeline.recover_decoded(at.0, record)?);", "self.pipeline.recover_decoded(at.0, record)?;"),
            (control, "Ok(_) if self.last_frame.is_some_and(|(last, _)| last >= grant.version) =>", "Ok(_) if true =>"),
            (control, "self.uncertain = true;", ""),
        ):
            self.check_rejected_replacements(shell, law, original, (replacement,))
        home = "home's reopen settles its own end before reading it, and no granted home version stays outstanding"
        regressions = "home's reopen regressions: a landed frame is read after the marker, and an unlanded one's versions are released"
        for law, original, replacement in (
            (home, "            let marker = home.settle_log_end().await?;\n",
             "            let early = self.log.stream_end(shard, after).await?;\n            let marker = home.settle_log_end().await?;\n"),
            (home, "            let marker = home.settle_log_end().await?;\n", ""),
            (home, "            home.release(ShardId::HOME, &unlanded);\n", ""),
            (home, "outstanding.range(..=marker.through)", "outstanding.range(marker.through..)"),
            (regressions, "    home_s_writer_reopens_after_a_lost_append(true).await;\n", ""),
            (regressions, "    home_s_writer_reopens_after_a_lost_append(false).await;\n", ""),
            ("home's reopen regressions: the marker settles the end above every granted version and none stays outstanding",
             "assert!(database.home.complete_through(ShardId::HOME, marker.version),", "assert!(true,"),
        ):
            self.check_rejected_replacements(shell, law, original, (replacement,))

    def test_each_shard_s_flush_masks_its_files_and_home_logs_the_chain_s_punctures(self):
        # RTDB.Multi.ShardFlushErasure laws and Controls.
        shell = "shard-flush-erasure"
        written = "a shard's files are frozen masked under the erasures last handed, and their mark is merged into the unrooted mark by its earliest"
        rooted = "after home's root of roots the shards' unrooted mark is merged before cover_unrooted runs, and the punctures follow"
        appended = "                self.sharded_or_refuse()?.append_home_sections(rtdb_history::Entry::new(vec![section])?).await?;\n"
        recorded = ("                let publication = self.flush_read().publications()?.publication();\n"
                    "                rtdb_fold_persisted::ledger::erase_ledger::record_logged_puncture(publication.store.as_ref(), &domain, issuer, erase, database).await?;\n")
        for law, original, replacement in (
            (written, "let frozen = live.freeze(hi)?.masking_erased(&erased, &self.memory)?;", "let frozen = live.freeze(hi)?;"),
            (written, "|held| held.earliest(&mark)", "|_| mark.clone()"),
            (written, "        if let Some(mark) = mark {\n            let mut unrooted", "        if let Some(mark) = None::<LedgerMark> {\n            let mut unrooted"),
            ("the erasures a ledger read hands are held whole with the mark they stand at, and take_unrooted takes the flush's mark",
             "= (erased, mark);", "= (erased, None);"),
            ("a ledger read hands its erasures and mark to the shards' flushes, and only where the database is sharded",
             "sharded.erasures(Arc::clone(&erasures), self.database.erasure_reader.read_mark());", "let _ = sharded;"),
            ("masked_under merges a mark into the database's unrooted mark by its earliest",
             "Some(unrooted) => unrooted.earliest(mark),", "Some(_) => mark.clone(),"),
            ("a shard flush reads the ledgers afresh before it flushes, and runs what a root runs once the roots are cut",
             "self.erasure_work().refresh_ledgers_now().await?;\n        self.resolve_family_before_flush().await?;\n        let mut root = self.sharded_or_refuse()?.flush_all().await?;",
             "self.resolve_family_before_flush().await?;\n        let mut root = self.sharded_or_refuse()?.flush_all().await?;"),
            ("a shard flush reads the ledgers afresh before it flushes, and runs what a root runs once the roots are cut",
             "self.resolve_family_before_flush().await?;\n        let mut root = self.sharded_or_refuse()?.flush_all().await?;",
             "let mut root = self.sharded_or_refuse()?.flush_all().await?;"),
            ("a database of shards resolves its family erases through home before any flush freezes a shard's rows",
             "erasure.resolve_family_erasures().await?;\n        erasure.require_family_resolved()\n    }\n\n    /// The flush a shard over",
             "erasure.require_family_resolved()\n    }\n\n    /// The flush a shard over"),
            ("a database of shards resolves its family erases through home before any flush freezes a shard's rows",
             "erasure.finish_owed_erasure().await?;\n        erasure.resolve_family_erasures().await?;\n        erasure.require_family_resolved()\n    }\n\n    /// The flush a shard over",
             "erasure.finish_owed_erasure().await?;\n        erasure.resolve_family_erasures().await?;\n        Ok(())\n    }\n\n    /// The flush a shard over"),
            ("a park resolves its family erases while the shard runtime runs, before it merges the shards",
             "            self.resolve_family_before_flush().await?;\n        }\n        let mut sharded = self.sharded.take()",
             "        }\n        let mut sharded = self.sharded.take()"),
            ("a park resolves its family erases while the shard runtime runs, before it merges the shards",
             "        if self.sharded.is_some() {\n            self.erasure_work().refresh_ledgers_now().await?;\n            self.resolve_family_before_flush().await?;\n        }\n        let mut sharded = self.sharded.take()",
             "        let mut sharded = self.sharded.take()"),
            ("a shard's rows are frozen over writers at rest, so no resolution lands between its freeze and its fold",
             "        self.rest().await?;\n        for shard in due.into_iter()", "        for shard in due.into_iter()"),
            ("a shard's rows are frozen over writers at rest, so no resolution lands between its freeze and its fold",
             "    pub async fn flush_all(&mut self) -> Result<ShardRoot> {\n        self.rest().await?;\n", "    pub async fn flush_all(&mut self) -> Result<ShardRoot> {\n"),
            (rooted, "            self.erasure_work().masked_under(&mark);\n", "            let _ = mark;\n"),
            ("each puncture is appended on home's stream before it is recorded as logged", appended + recorded, recorded + appended),
            ("earliest is the issuer-wise min of two marks, None lowest",
             "self.newest(db).min(other.newest(db))", "self.newest(db).max(other.newest(db))"),
            ("an erase needs masking past a mark iff its newest entry is above it",
             "newest_entry > masked_through", "newest_entry > masked_through && false"),
            ("at N = 1 today's cut masks its upload under the ledgers it read and holds their mark",
             "erasure.refresh_ledgers_now().await?;\n        erasure.resolve_family_erasures().await?;",
             "erasure.resolve_family_erasures().await?;"),
            ("at N = 1 today's cut masks its upload under the ledgers it read and holds their mark",
             "erasure.refresh_ledgers_now().await?;\n        erasure.resolve_family_erasures().await?;",
             "erasure.refresh_ledgers_now().await?;"),
        ):
            self.check_rejected_replacements(shell, law, original, (replacement,))

    def test_a_shard_reader_reads_under_the_epoch_its_writer_holds_now(self):
        shell = "reader-epoch"
        for law, original, replacement in (
            ("a shard reader holds no epoch of its own, only its writer's progress",
             "    home_epoch: WriterEpoch,\n    port: Arc<dyn ShardPort>,\n    progress: Arc<ShardProgress>,\n    patience: Duration,\n}",
             "    home_epoch: WriterEpoch,\n    port: Arc<dyn ShardPort>,\n    progress: Arc<ShardProgress>,\n    patience: Duration,\n    epoch: u64,\n}"),
            ("a fresh read's round names the epoch the writer holds now",
             "let round = self.port.stream_round(self.shard, self.progress.epoch(), self.home_epoch).await?;",
             "let round = self.port.stream_round(self.shard, self.epoch, self.home_epoch).await?;"),
            ("the progress's epoch is the one the writer last held",
             "pub fn hold_epoch(&self, epoch: u64) { self.epoch.store(epoch, Ordering::Release); }",
             "pub fn hold_epoch(&self, epoch: u64) { let _ = epoch; }"),
            ("the writer takes an epoch and publishes it to its progress in one step",
             "        self.progress.hold_epoch(epoch);\n", ""),
            ("a writer's reader shares its progress",
             "Arc::clone(&self.port), Arc::clone(&self.progress))",
             "Arc::clone(&self.port), ShardProgress::new(self.progress.applied(), self.epoch))"),
            ("a self-recovery holds the epoch home's fence returned, once the fence committed",
             "        let reopened = self.port.reopen(self.shard, self.epoch, self.home_epoch, before, Vec::new()).await?;\n",
             "        self.progress.hold_epoch(self.epoch + 1);\n"
             "        let reopened = self.port.reopen(self.shard, self.epoch, self.home_epoch, before, Vec::new()).await?;\n"),
            ("home answers a round only under the shard's current epoch and home's",
             "        if !Self::current(&state, &state.meta, shard, epoch, home_epoch) {\n            return Err(stale(\"The read's shard epoch or home epoch is no longer current\"));\n        }\n",
             ""),
        ):
            self.check_rejected_replacements(shell, law, original, (replacement,))
        self.check_forbidden_replacements(
            shell, "a reader's round naming an epoch other than its writer's progress's",
            "let round = self.port.stream_round(self.shard, self.progress.epoch(), self.home_epoch).await?;",
            ("let round = self.port.stream_round(self.shard, self.epoch, self.home_epoch).await?;",))
        self.check_forbidden_replacements(
            shell, "a writer epoch taken outside hold_epoch",
            "        self.hold_epoch(reopened.epoch);\n", ("        self.epoch = reopened.epoch;\n",))

    def test_home_s_root_publish_carries_the_frame_chain_at_its_beacon(self):
        shell = "root-chain"
        rooted = ("home appends the group's records, reads the chain through the record before its RootPublish, "
                  "seals it and appends the RootPublish alone")
        for law, original, replacement in (
            (rooted, "        root.sections = sealed_root(std::mem::take(&mut root.sections), sealed)?;\n", ""),
            (rooted, "self.log.chain(seed, from, Lsn(publish.through.0))", "self.log.chain(seed, from, Lsn(publish.through.0 - 1))"),
            (rooted, "if publish.through.0.checked_add(1) != Some(at) || from.0 > at {", "if from.0 > at {"),
            (rooted, "        self.log.append(logged).await?;\n", ""),
            ("sealing writes the chain into the RootPublish", "publish.chain = sealed;", "let _ = sealed;"),
            ("home's log links the evidence of every frame from the anchor through the covered record, in log order",
             "self.db_log.records(from..=through)", "self.db_log.records(from..through)"),
            ("the anchor moves to the sealed chain at the RootPublish's position",
             "Some((sealed, bound.lsn))", "Some((sealed, chain.1))"),
            ("home's root group ends with a Beacon and a RootPublish through the beacon's position, appended under the anchor",
             "            appended.push(rtdb_history::Entry::default());\n", ""),
        ):
            self.check_rejected_replacements(shell, law, original, (replacement,))

    def test_no_batch_grant_is_framed_and_only_a_cross_shard_slot_takes_two_versions(self):
        law = "no batch grant is framed: an ask carries no framed flag, and only a cross-shard slot takes (v, v + 1)"
        self.check_forbidden_replacements(
            "framed-grant", law,
            "        let ask = Ask::of(request, floor, false);\n",
            ("        let mut ask = Ask::of(request, floor, false);\n        ask.framed = true;\n",
             "        let ask = Ask { framed: true, ..Ask::of(request, floor, false) };\n"))

    def test_every_remote_shard_call_is_keyed_or_idempotent_and_safe_under_a_lost_reply(self):
        shell = "remote-port"
        for law, original, replacement in (
            ("a grant is answered from home's memo under its call key",
             "cell.get_or_try_init(|| self.local.grant(key, ask)).await.cloned()", "self.local.grant(key, ask).await"),
            ("a cross-shard grant is answered from home's memo under its call key",
             "cell.get_or_try_init(|| self.local.grant_xact(key, ask)).await.cloned()", "self.local.grant_xact(key, ask).await"),
            ("home forgets a memoed grant only below the oldest call in flight",
             "let kept = memo.split_off(&key.after);", "let kept = memo.split_off(&key.id);"),
            ("home hands again every batch no report settled", "Ok(pending.clone())", "Ok(fresh_only)"),
            ("a report settles only the batches still pending",
             "found.push(pending.remove(at));", "found.push(pending[at].clone());"),
            ("a landed copy settles the mail it names",
             "pending.retain(|batch| batch.frames.is_empty() || !batch.frames.iter().all(|frame| landed.contains(&frame.version)));",
             "let _ = &landed;"),
            ("a lost grant is repeated with the same key",
             "resending(self.attempts, || self.inner.grant(key, ask.clone())).await", "self.inner.grant(key, ask).await"),
            ("a lost cross-shard grant is repeated with the same key",
             "resending(self.attempts, || self.inner.grant_xact(key, ask.clone())).await", "self.inner.grant_xact(key, ask).await"),
            ("only a lost call is repeated",
             "Err(error) if is_peer_lost(&error) && tried < attempts =>", "Err(_) if tried < attempts =>"),
            ("a port keys each batch grant under its own call number",
             "self.keyed(|key| home.grant_batch(key, ask.clone(), reports)).await?",
             "home.grant_batch(CallKey::default(), ask.clone(), reports).await?"),
            ("a batch grant answers the grant already made under its key before anything else",
             "grant_batch_over(self, key, ask, reports, remembered).await", "grant_batch_over(self, key, ask, reports, None).await"),
            ("a batch grant makes its grant under its key",
             "granted: home.grant(key, ask).await?", "granted: home.grant(CallKey::default(), ask).await?"),
            ("a lost batch grant is repeated with the same key",
             "resending(self.attempts, || self.inner.grant_batch(key, ask.clone(), reports.clone())).await",
             "self.inner.grant_batch(key, ask, reports).await"),
            ("the client sends a batch grant with its call key",
             "pb::GrantBatchRequest { key: call_of(key),", "pb::GrantBatchRequest { key: None,"),
            ("the service hands a batch grant its call key",
             "endpoint.grant_batch(key(q.key.as_ref())?, ask, reports).await?",
             "endpoint.grant_batch(CallKey::default(), ask, reports).await?"),
            ("a batch's reports must name the caller's own shard",
             "            role.owns(batch.shard.0)?;\n        }\n    }\n    Ok(())", "        }\n    }\n    Ok(())"),
            ("a port keys each cross-shard grant under its own call number",
             "self.keyed(|key| home.grant_xact(key, ask.clone())).await?", "home.grant_xact(CallKey::default(), ask.clone()).await?"),
            ("a keyed call names the oldest call still in flight",
             "CallKey { id, after: flying.first().copied().unwrap_or(id) }", "CallKey { id, after: id }"),
            ("what home was not told goes first at the port's next call",
             "async fn deliver(&self) -> Result<()> {\n        self.flush().await?;\n", "async fn deliver(&self) -> Result<()> {\n"),
        ):
            self.check_rejected_replacements(shell, law, original, (replacement,))

    def test_a_submit_is_one_call_to_home_before_its_append(self):
        shell = "remote-port"
        one_call = "a submit's owed, epoch, fence and admission are one call: the reports first, then what home owes, the fence, the admission"
        for law, original, replacement in (
            ("a lost submit is repeated",
             "resending(self.attempts, || self.inner.submit_batch(batch.clone(), reports.clone())).await",
             "self.inner.submit_batch(batch, reports).await"),
            (one_call,
             "    let owing = home.owed(shard).await?;\n    if owing.lost_floor.is_some() {\n        return Ok(SubmitAnswer",
             "    let owing = Owing::default();\n    if owing.lost_floor.is_some() {\n        return Ok(SubmitAnswer"),
            (one_call,
             "    if let Some(fence) = home.census_fence().await? {", "    if let Some(fence) = None::<Timestamp> {"),
            (one_call,
             "    home.admit(&batch, false).await?;\n    Ok(SubmitAnswer::default())", "    Ok(SubmitAnswer::default())"),
            ("a port submits through the one call and asks again after what home owes first",
             "match self.submitting(&home, &batch).await {", "match Ok::<SubmitAnswer, Anomaly>(SubmitAnswer::default()) {"),
        ):
            self.check_rejected_replacements(shell, law, original, (replacement,))

    def test_a_remote_merge_finds_each_step_done_and_repeats_none(self):
        shell = "remote-port"
        for law, original, replacement in (
            ("a merge adopts once, keyed by the Place", "if !home_writer.adopted(handoff.place) {", "if true {"),
            ("a merge waits for the giver to be complete through the Place",
             "if !home.complete_through(giver, handoff.place) {", "if false {"),
            ("a merge fences the giver's seat before it reads its tail",
             "let log = databases.take_over(database).await?;\n            let listed", "let log = databases.reader(database).await?;\n            let listed"),
            ("a tail over U is refused before anything is adopted",
             "let tail = copied_within(&frames, unpublished)?;", "let tail = crate::multi::shard::copied(&frames)?;"),
            ("a merge ends the stream once, only while the map still names it",
             "let mut adopted = None;\n    // An `Adopted` a replay finds is one whose carries were published first (see `finish_merge_own`).\n    let mut carries_durable = true;\n    if home.placement().stream_of(giver).is_some() {",
             "let mut adopted = None;\n    // An `Adopted` a replay finds is one whose carries were published first (see `finish_merge_own`).\n    let mut carries_durable = true;\n    if true {"),
            ("a database already gone is disposed of",
             "Err(error) if super::is_database_gone(&error) => {}", "Err(error) if false => {}"),
        ):
            self.check_rejected_replacements(shell, law, original, (replacement,))

    def test_a_cross_shard_decision_asks_x2_through_home_s_mark_and_completeness(self):
        self.check_rejected_replacements(
            "remote-port", "a cross-shard decision asks X2 through home's Mark and completeness, as for a participant on another machine",
            "while !super::super::remote_peers::answers(self.port.as_ref(), shard, self.before).await? {",
            ("while !self.port.completeness(shard, self.before).await? {",))

    def test_every_remote_topology_step_is_idempotent(self):
        shell = "remote-port"
        for law, original, replacement in (
            ("Prepare is appended only while the shard is not already prepared",
             "Some(database) if databases.reader(database).await.is_ok() => database,",
             "Some(database) => database,"),
            ("a database that opens for reading is not created again",
             "if databases.reader(database).await.is_err() {\n        databases.create(database).await?;",
             "{\n        databases.create(database).await?;"),
            ("a stream already named in the database is a prepare done",
             "if let Some(own) = placement.stream_of(shard) {\n        return Ok(own.database());\n    }",
             "if let Some(own) = placement.stream_of(shard).filter(|_| false) {\n        return Ok(own.database());\n    }"),
            ("a split asked again answers the Place already appended",
             "if placed.places == named && same_giver {", "if false {"),
            ("a repeat is found in home's own stream, not only in the placement trail",
             "for frame in home_log.tail(ShardId::HOME, after, Version(u64::MAX)).await? {",
             "for frame in Vec::<CommittedFrame>::new() {"),
            ("a receiver the map holds with no record naming its Place is never split again",
             "if placement.epoch(receiver).is_some() {\n        return Err(place_trimmed", "if false {\n        return Err(place_trimmed"),
            ("a shard is given back once: the Place is made only while it owns places",
             "let ranges = placement.ranges_of(giver);\n    if !ranges.is_empty() {", "let ranges = placement.ranges_of(giver);\n    if true {"),
            ("an adopt over the wire is keyed by the Place",
             "if receiver.adopted(handoff.place) {\n        return Ok(None);\n    }\n    let complete",
             "let complete"),
            ("a failover is keyed by the failed epoch",
             "Some(epoch) if epoch > failed_epoch => return Ok(FailedOver { shard, epoch, node }),",
             "Some(epoch) if epoch > failed_epoch => {}"),
            ("a failover fences only the epoch it was asked to fail",
             "Some(epoch) if epoch == failed_epoch => {}", "Some(_) => {}"),
            ("a registration round fails over only the shards that did not register",
             "for shard in home.await_registration(detection).await? {", "for shard in home.unregistered() {"),
        ):
            self.check_rejected_replacements(shell, law, original, (replacement,))
        self.check_forbidden_replacements(
            shell, "remote topology decides on no clock",
            "/// The shard's database and the node", ("fn late() { let _ = std::time::Instant::now(); }\n/// The shard's database and the node",))

    def test_a_remote_participant_is_read_through_its_database_and_x2_is_home_s_answer(self):
        shell = "remote-port"
        for law, original, replacement in (
            ("a remote participant is read through its own database's read seat, not through a call to it",
             "self.databases.reader(stream.database()).await?", "self.databases.take_over(stream.database()).await?"),
            ("a remote participant is read at its durable end, above its root's frontier",
             "own_tail(log, shard, listed.frontier, limit)", "own_tail(log, shard, Version(0), limit)"),
            ("the X2 answer for a remote participant is home's, after home's Mark",
             "    port.mark(v).await?;\n    port.completeness(shard, v).await", "    port.completeness(shard, v).await"),
        ):
            self.check_rejected_replacements(shell, law, original, (replacement,))
        self.check_forbidden_replacements(
            shell, "a coordinator's reads of a remote participant grant and submit nothing",
            "    pub fn new(home_epoch: WriterEpoch, port: Arc<dyn ShardPort>, heads: Arc<dyn ParticipantHeads>) -> Self {",
            ("    pub async fn push(&self) { let _ = self.port.submit(todo!()).await; }\n"
             "    pub fn new(home_epoch: WriterEpoch, port: Arc<dyn ShardPort>, heads: Arc<dyn ParticipantHeads>) -> Self {",))
        self.check_forbidden_replacements(
            shell, "remote participant reads decide on no clock",
            "    pub fn new(home_epoch: WriterEpoch, port: Arc<dyn ShardPort>, heads: Arc<dyn ParticipantHeads>) -> Self {",
            ("    fn late() { let _ = std::time::Instant::now(); }\n"
             "    pub fn new(home_epoch: WriterEpoch, port: Arc<dyn ShardPort>, heads: Arc<dyn ParticipantHeads>) -> Self {",))

    def test_the_node_builds_a_shard_front_only_for_remote_shards_and_trusts_only_the_certificate(self):
        shell = "remote-port"
        for law, original, replacement in (
            ("home's endpoint is built once, when the writer opens the front for a shard seated elsewhere",
             "self.endpoint.get_or_init(|| Arc::new(super::HomeEndpoint::new(", "Arc::new(super::HomeEndpoint::new("),
            ("a node serving home to remote shards builds the one shard peer front", "ShardFront::new()", "ShardFront::new(Vec::new())"),
            ("a node whose shards run in process builds no shard peer front", "ShardHome::Local => None,", "ShardHome::Local => Some(Arc::new(crate::shard_front::ShardFront::new())),"),
            ("a node admits a shard peer only to a home its writer opened, waking a parked one first",
             "let endpoint = self.endpoint_or_wake(db_id).await?;",
             "let endpoint = self.endpoint(db_id).unwrap();"),
            ("a follower certificate is a follower and may not name a shard",
             "(PoolRole::Follower, Some(_)) => Err(", "(PoolRole::Follower, Some(_)) => Ok(CallerRole::Follower), (_, _) if false => Err("),
            ("a member is a shard's writer only where the placement seats this node",
             "if placement.is_seated(shard, node) {", "if true {"),
            ("an unseated member is a follower and never reaches a call that writes, adopts, publishes or grants (SHARD-v2 ix-interface 2)",
             "(PoolRole::Member, None) => Ok(CallerRole::Follower),", "(PoolRole::Member, None) => Ok(CallerRole::Shard(ShardId::HOME)),"),
            ("an unseated member is a follower and never reaches a call that writes, adopts, publishes or grants (SHARD-v2 ix-interface 2)",
             "(PoolRole::Member, None) => Ok(CallerRole::Follower),", "(PoolRole::Member, None) => Ok(CallerRole::Shard(ShardId(1))),"),
            ("a member's claim is checked against home's placement",
             "placement.stream_of(shard)", "placement.stream_of(ShardId(1))"),
            ("a follower is refused every one-shot cell act",
             "if peer.role == rtdb_identity::PoolRole::Follower {\n        return false;",
             "if peer.role == rtdb_identity::PoolRole::Follower {\n        return true;"),
            ("a follower opens only a read-only shard connection in its own pool",
             "!own.is_control() && peer.scope.same_pool(own) && (peer.role != PoolRole::Follower || shard.is_none())",
             "peer.scope.same_pool(own)"),
            ("a follower opens only a read-only shard connection in its own pool",
             "!own.is_control() && peer.scope.same_pool(own) && (peer.role != PoolRole::Follower || shard.is_none())",
             "!own.is_control() && (peer.role != PoolRole::Follower || shard.is_none())"),
            ("the shard ALPN is offered on the node peer listener",
             "protocols.push(SHARD_ALPN.as_bytes().to_vec());",
             "protocols.push(ADAPTER_ALPN.as_bytes().to_vec());"),
            ("the shard ALPN passes only an admitted certificate to the shard handler",
             "let admitted = if admits_shard(&identity.scope(), &peer, open.shard) {",
             "let admitted = if true {"),
            ("a shard writer certificate names a current pool member before the front checks its seat",
             "peer.role == PoolRole::Member && !self.node.admits_pool_node(peer).await",
             "false"),
        ):
            self.check_rejected_replacements(shell, law, original, (replacement,))
        self.check_forbidden_replacements(
            shell, "one-shot requests carry no shard stream upgrade",
            "let request: Request = timeout(",
            ("let unused = Request::ShardPort { db_id, shard };\n                let request: Request = timeout(",))
        self.check_forbidden_replacements(
            shell, "no lazy shard endpoint: the writer hands home's endpoint to no peer front on request, it opens the front itself when it wakes",
            "    StartShardsWith { shards: std::num::NonZeroU32, reply: Reply<()> },\n",
            ("    StartShardsWith { shards: std::num::NonZeroU32, reply: Reply<()> },\n    ShardEndpoint { reply: Reply<()> },\n",))
        self.check_forbidden_replacements(
            shell, "the front opens no endpoint on a request: only the writer's wake does",
            "    pub fn close(&self, db_id: DatabaseId) {",
            ("    pub async fn lazily(&self, writer: &WriterHandle) { let _ = writer.shard_endpoint().await; }\n    pub fn close(&self, db_id: DatabaseId) {",))
        self.check_forbidden_replacements(
            shell, "the host builds no endpoint of its own",
            "    let shard_ports = shard_front.clone()",
            ("    let _endpoint = HomeEndpoint::new(home, databases);\n    let shard_ports = shard_front.clone()",))
        self.check_forbidden_replacements(
            shell, "the shard peer front binds no listener of its own",
            "pub struct ShardFront {",
            ("fn listen() { let _ = tokio::net::TcpListener::bind(\"0.0.0.0:0\"); }\npub struct ShardFront {",))

    def test_a_pinned_cut_holds_a_remote_owner_by_a_lease_that_expires_and_is_never_read_once_lapsed(self):
        shell = "read-lease"
        ledger = "a lease is taken for its ttl and never past its maximum (SHARD-v2 ix-interface 2)"
        for law, original, replacements in (
            (ledger, "let until = (now + READ_LEASE_TTL).min(cap);", ("let until = now + READ_LEASE_TTL;",)),
            ("a renewal extends a lease to its ttl and never past its maximum",
             "lease.until = (now + READ_LEASE_TTL).min(lease.cap);", ("lease.until = now + READ_LEASE_TTL;", "lease.until = now + READ_LEASE_MAX;")),
            ("a lease home does not hold, or that lapsed, is refused on renewal, never taken again",
             "let lease = self.held.get_mut(&id).ok_or_else(|| lapsed(id))?;",
             ("let lease = self.held.entry(id).or_insert(Lease { shards: BTreeSet::new(), at: Version(0), until: now, cap: now + READ_LEASE_MAX });",)),
            ("a lapsed lease holds no floor: the seated trim proceeds",
             "filter(|lease| lease.until > now && lease.shards.contains(&shard))",
             ("filter(|lease| lease.shards.contains(&shard))", "filter(|lease| lease.until >= now && lease.shards.contains(&shard))")),
            ("a lapsed lease is refused CutRetired, so its reader may not read the cut",
             "Anomaly::from_code(crate::errors::CUT_RETIRED, \"The read lease lapsed or home does not hold it: the cut it held may be trimmed\")",
             ("Anomaly::from_code(crate::errors::INCOMPLETE, \"The read lease lapsed or home does not hold it: the cut it held may be trimmed\")",)),
        ):
            self.check_rejected_replacements(shell, law, original, replacements)
        self.check_rejected_replacements(
            shell, "home answers a shard's read floor from the live read leases",
            "self.lock().read_leases.floor(shard, std::time::Instant::now())", ("self.lock().xacts.open_floor(shard)", "None"))
        self.check_rejected_replacements(
            shell, "a renewal is home's, and refused when lapsed",
            "self.lock().read_leases.renew(id, std::time::Instant::now())", ("Ok(ReadLeaseGrant { id, ttl: READ_LEASE_TTL })",))
        self.check_rejected_replacements(
            shell, "a seated trim honours a read lease as it honours a local pin",
            "writer.reader().pinned() || leased", ("writer.reader().pinned()",))
        self.check_rejected_replacements(
            shell, "a seated trim asks home's read floor and trims nothing while a lease holds, or while home does not answer",
            "read leases; its own log is not trimmed and the next flush tries again\");\n                return;",
            ("read leases; its own log is not trimmed and the next flush tries again\");\n                false",))
        self.check_rejected_replacements(
            shell, "home's own trim of a shard honours a read lease",
            ".is_some_and(|reader| reader.pinned())\n            || self.home.read_floor(shard).is_some()", (".is_some_and(|reader| reader.pinned())",))
        self.check_rejected_replacements(
            shell, "a history floor raise is clamped to every live read lease, home's shard included (A21)",
            "let mut pins = self.home.read_floors();", ("let mut pins = BTreeMap::new();",))
        self.check_rejected_replacements(
            shell, "a cut holds the owners its reader cannot pin in memory by one read lease at home",
            "Some(reader) => Some(Arc::new(reader.lease(remote.clone(), at).await?)),", ("Some(_) => None,",))
        self.check_rejected_replacements(
            shell, "the lease is taken before the cut waits for completeness",
            "        let remote: BTreeSet<ShardId> = readers.iter().filter(|reader| reader.is_remote()).map(ShardReader::shard).collect();\n"
            "        let lease = match readers.iter().find(|reader| reader.is_remote()) {\n"
            "            Some(reader) => Some(Arc::new(reader.lease(remote.clone(), at).await?)),\n"
            "            None => None,\n"
            "        };\n"
            "        let pins: Vec<ReadPin> = readers.iter().map(|reader| reader.pin(at)).collect();\n"
            "        futures::future::try_join_all(readers.iter().map(|reader| reader.await_complete(at))).await?;\n",
            ("        let remote: BTreeSet<ShardId> = readers.iter().filter(|reader| reader.is_remote()).map(ShardReader::shard).collect();\n"
             "        let pins: Vec<ReadPin> = readers.iter().map(|reader| reader.pin(at)).collect();\n"
             "        futures::future::try_join_all(readers.iter().map(|reader| reader.await_complete(at))).await?;\n"
             "        let lease = match readers.iter().find(|reader| reader.is_remote()) {\n"
             "            Some(reader) => Some(Arc::new(reader.lease(remote.clone(), at).await?)),\n"
             "            None => None,\n"
             "        };\n",))
        self.check_rejected_replacements(
            shell, "a cut whose lease lapsed while it waited is refused",
            "        if let Some(lease) = &lease {\n            lease.require_held()?;\n        }\n", ("",))
        self.check_rejected_replacements(
            shell, "a part is read only while its lease is held",
            "        self.require_held()?;\n        source.sections(", ("        source.sections(",))
        for law, original, replacements in (
            ("a reader that cannot show its lease held refuses CutRetired: expiry is a liveness trigger, never a licence to read",
             "if self.lost.load(Ordering::Acquire) || now >= until {",
             ("if self.lost.load(Ordering::Acquire) {", "if now >= until {")),
            ("a renewal home refused ends the cut's right to read",
             "held.lost.store(true, Ordering::Release);\n                            return;", ("held.lost.store(false, Ordering::Release);\n                            return;",)),
            ("the instant a lease is held until counts from the call's send",
             "let sent = Instant::now();\n                    match port.renew_read_lease(id).await {",
             ("match port.renew_read_lease(id).await {\n                        // counted from the answer\n",)),
            ("a dropped lease stops renewing and is released",
             "self.renewing.abort();\n        // Released at home", ("// Released at home",)),
        ):
            self.check_rejected_replacements(shell, law, original, replacements)
        self.check_rejected_replacements(
            shell, "a ranked read opens only on a cut whose lease is held",
            "        cut.require_held()?;\n        Ok(RankedCut { cut, time, parts })", ("        Ok(RankedCut { cut, time, parts })",))
        self.check_rejected_replacements(
            shell, "a witness is judged only on a cut whose lease is held",
            "        cut.require_held()?;\n        // Row expiry", ("        // Row expiry",))
        self.check_rejected_replacements(
            shell, "only a shard's own writer asks its read floor",
            "    role.owns(q.shard)?;\n    let floor = endpoint.read_floor(ShardId(q.shard)).await?;", ("    let floor = endpoint.read_floor(ShardId(q.shard)).await?;",))
        self.check_forbidden_replacements(
            shell, "a follower may not ask a seat's read floor (SHARD-v2 ix-interface 2)",
            "FORWARDED, STREAM_ROUND, COMPLETENESS, MARK, REGISTER, XACT_READY, XACT_END, TAKE_READ_LEASE,",
            ("FORWARDED, READ_FLOOR, STREAM_ROUND, COMPLETENESS, MARK, REGISTER, XACT_READY, XACT_END, TAKE_READ_LEASE,",))
        self.check_rejected_replacements(
            shell, "a follower or a feed may take, renew and release a read lease",
            "TAKE_READ_LEASE, RENEW_READ_LEASE, RELEASE_READ_LEASE,", ("RENEW_READ_LEASE, RELEASE_READ_LEASE,",))

    def test_an_owner_calibrates_and_publishes_the_routers_of_its_own_places_through_its_own_port(self):
        shell = "shard-calibration"
        for law, original, replacements in (
            ("a calibration is ordered by the place's owner only, as every router change but a retirement is (SHARD-v2 ix-routers)",
             "Request::RouterCalibration(request) => Ok((&request.id.scope.table, &request.id.scope.place, true)),",
             ("Request::RouterCalibration(request) => Ok((&request.id.scope.table, &request.id.scope.place, false)),",)),
            ("a calibration is ordered through the router port, under the owner's epoch, seat and planned ledgers",
             "self.commit_router_kernel(planned, Request::RouterCalibration(request)).await",
             ("self.pipeline.acknowledge(0).map(|_| unreachable!())",)),
            ("an owner calibrates only the places it owns at its epoch",
             "owner.shard == shard && owner.epoch.is_none_or(|held| held == epoch)",
             ("owner.epoch.is_none_or(|held| held == epoch)", "owner.shard == shard")),
            ("an owner plans its calibration over its own head, for its own places only",
             "plan_router_maintenance_for(&head, &buffers, &memory, &owns, cancelled).await?;",
             ("plan_router_maintenance_for(&head, &buffers, &memory, &|_| true, cancelled).await?;",)),
            ("the measurement pins the activation cut it reads",
             "let _pin = self.progress.pin(target.activation());", ("",)),
            ("the measured calibration is published through the owner's own router port",
             "self.commit_router_calibration(planned, calibration).await?;", ("drop(calibration);",)),
            ("an activation the owner ordered makes its calibration pass due",
             "self.calibration_due |= activates;", ("",)),
            ("a pass that finds nothing to calibrate clears the flag, and nothing else does",
             "let Some(RouterMaintenance::Calibrate(target)) = action else {\n            self.calibration_due = false;",
             ("let Some(RouterMaintenance::Calibrate(target)) = action else {",)),
            ("an adopted place makes the receiver's calibration pass due: its generations moved with it",
             "self.calibration_due = true;", ("",)),
            ("a generation is calibrated only where the planner's owner test says its place is owned",
             "if !owns(&scope.table, &scope.place) { continue; }", ("",)),
            ("every shard writer that runs here, home's included, runs its own calibration pass",
             "for writer in self.writers.values_mut() {\n            if writer.calibrate_routers(cancelled).await? {",
             ("for writer in self.writers.values_mut().filter(|writer| writer.shard() != ShardId::HOME) {\n            if writer.calibrate_routers(cancelled).await? {",)),
            ("a database of shards schedules its owners' calibration passes, not the unsharded planner",
             "return self.calibrate_shard_routers().await.map(drop);", ("return Ok(());",)),
            ("a seated owner calibrates on its own node after each command and each fold of what home forwards",
             "job(&mut writer).await;\n                    calibrate(&mut writer).await;", ("job(&mut writer).await;",)),
        ):
            self.check_rejected_replacements(shell, law, original, replacements)
        self.check_forbidden_replacements(
            shell, "an owner never plans over places it does not own",
            "        let buffers = Arc::clone(&self.buffers);\n        let action = plan_router_maintenance_for(",
            ("        let buffers = Arc::clone(&self.buffers);\n        let _ = rtdb_tx::typed::router_maintenance::plan_router_maintenance(&head, &buffers, &memory, || false);\n        let action = plan_router_maintenance_for(",))

    def test_a_generation_activates_only_when_every_owner_s_signed_sections_cover_it(self):
        shell = "section-coverage"
        for law, original, replacements in (
            ("SQL ordered reads use the claimed range and captured temporal bounds",
             "read.entries_bitemporal(&range, ScanDirection::Forward, partition.bounds, now)",
             ("read.entries_bitemporal(&(Vec::new(), Vec::new()), ScanDirection::Forward, partition.bounds, now)",)),
            ("bitemporal entries net both signs within the half-open system window",
             "if first < system_to && entry.time <= first",
             ("if first <= system_to && entry.time <= first",)),
            ("bitemporal entries net both signs within the half-open system window",
             "net += amount * i128::from(run.head.sign.factor());",
             ("net += amount;",)),
            ("a coverage answer covers only where an owner answered and none misses a section (SHARD-v2 ix-guard)",
             "pub fn complete(&self) -> bool { self.owners > 0 && self.missing == 0 }",
             ("pub fn complete(&self) -> bool { self.missing == 0 }", "pub fn complete(&self) -> bool { self.owners > 0 }")),
            ("coverage is a conjunction: two owners' answers sum their missing sections and the owners that answered (SHARD-v2 ix-guard)",
             "missing: self.missing.saturating_add(other.missing), owners: self.owners.saturating_add(other.owners)",
             ("missing: self.missing.min(other.missing), owners: self.owners.saturating_add(other.owners)",
              "missing: self.missing.saturating_add(other.missing), owners: self.owners.max(other.owners)")),
            ("a speculative overlay that did not derive the projection owes the section (SHARD-v2 ix-guard)",
             "let overlay = u64::from(!snapshot.covers_overlay_sections(key));", ("let overlay = 0u64;",)),
            ("an owner's evidence is the section each file and live segment carries, not a row count (SHARD-v2 ix-guard)",
             "Beside::Missing => missing += 1,", ("Beside::Missing => {}",)),
            ("a segment begun above the cut, or ended before the index's generation, owes no section",
             "if position(first) > cut || segment.last_rows_at.get(&key.table).is_none_or(|last| *last < key.generation) { continue; }", ("",)),
            ("an unflushed segment of the table covers an index only through its head section (SHARD-v2 ix-guard)",
             "if segment.sections.get(key).is_some_and(|section| section.complete) { held += 1 } else { missing += 1 }", ("held += 1",)),
            ("an adopted coverage is the conjunction of every owner read at the basis (SHARD-v2 ix-guard)",
             "Some(kept) => kept.and(coverage),", ("Some(kept) => *kept,",)),
            ("a coverage read is answered from the signed sections at the cut, files and live segments",
             "crate::index::section_coverage(&reader.snapshot, &section, at.basis.position())",
             ("crate::index::SectionCoverage { held: 1, missing: 0, owners: 1 }",)),
            ("a write to the table touches its coverage read",
             "if written.iter().any(|write| write.meets_table(table)) {\n                touched.insert(ReadKey::Coverage",
             ("if false {\n                touched.insert(ReadKey::Coverage",)),
            ("a placed table's section coverage is asked of every owner at the pinned basis (SHARD-v2 ix-guard)",
             "ReadKey::Coverage { table, .. } if placed(table) => owners.iter().copied().collect(),",
             ("ReadKey::Coverage { table, .. } if placed(table) => vec![own],",)),
            ("a home table's section coverage is asked of home",
             "| ReadKey::Coverage { .. } =>\n                vec![placement.owner(rtdb_value::id::Place::Home).shard],",
             ("| ReadKey::Coverage { .. } =>\n                vec![own],",)),
            ("the owners of a placed table are every shard owning a range, home and the deciding shard",
             "placement.shards().filter(|shard| !placement.ranges_of(*shard).is_empty()).chain([ShardId::HOME, own])",
             ("placement.shards().take(1).chain([ShardId::HOME, own])",)),
            ("the owners a coverage read is sent to are counted before it is read",
             "let owed = owners_owed(&split);", ("let owed = BTreeMap::new();",)),
            ("an owner that did not answer is never omitted: the read refuses incomplete",
             "if answered != *owners {", ("if answered == 0 {",)),
            ("every owner is counted before the round is used by a decision",
             "require_every_owner(&round, &owed)?;\n        let set = match reads.take()", ("let set = match reads.take()",)),
            ("an index's activation reads the owners' section coverage and takes the conjunction (SHARD-v2 ix-guard)",
             "Ok(((table, identity), coverage.complete()))", ("Ok(((table, identity), true))", "Ok(((table, identity), coverage.held > 0))")),
            ("SQL activation checks complete coverage of every projected section at the decision basis",
             "Ok((key, coverage.complete()))", ("Ok((key, true))",)),
            ("SQL activation checks complete coverage of every projected section at the decision basis",
             "if targets.iter().all(|target| coverage[&target.key]) { continue; }",
             ("if targets.iter().any(|target| coverage[&target.key]) { continue; }",)),
            ("a SQL stage can add hidden declarations and preserves the rest of the table definition",
             "if current != *proposed { return Err(invalid_record()); }", ("",)),
            ("a first SQL stage drops all release effects and uses a receipt namespace separate from the release",
             "Some(sql_indexes::namespace(cut.basis)),", ("receipt_namespace,",)),
            ("a first SQL stage drops all release effects and uses a receipt namespace separate from the release",
             "Decided { metadata, effects: Vec::new() },", ("Decided { metadata, effects: decided.effects },",)),
            ("ordinary refusals cannot publish effects or metadata and SQL stage refusals must first pass stage validation",
             "let sql_stage = super::decide::sql_indexes::validate_stage(tx, &self.head.meta)?;",
             ("let sql_stage = true;",)),
            ("a coverage request not held is a miss the next round reads",
             "self.held(ReadKey::Coverage { table: table.clone(), identity, generation })?;",
             ("",)),
            ("the SQL declarations at a cut resolve through the one path the typed definitions do (SHARD-v2 ix-cut)",
             "Ok(self.maintained_at(head, cut).await?.declarations)", ("Ok(head.meta.tables_at(Timestamp::MAX).flat_map(|(_, table)| table.side_indexes.values().cloned()).collect())",)),
            ("the SQL declarations at a cut are those of the table definitions in force at its time (SHARD-v2 ix-cut)",
             "meta.tables_at(time).flat_map(", ("meta.tables_at(Timestamp::MAX).flat_map(",)),
            ("typed and SQL declarations are resolved together at the same cut (SHARD-v2 ix-cut)",
             "rtdb_fold_persisted::index::declarations_at(&head.meta, time)", ("rtdb_fold_persisted::index::declarations_at(&head.meta, Timestamp::MAX)",)),
        ):
            self.check_rejected_replacements(shell, law, original, replacements)
        self.check_forbidden_replacements(
            shell, "no activation judges one head's files alone",
            "    let time = view.cut.system_time;\n    let reads = submit.defined_tables()",
            ("    let time = view.cut.system_time;\n    let _ = rtdb_fold_persisted::index::unsectioned(view.head.snapshot(), &SectionKey { table: TableRef::new(\"a\", \"b\"), identity: [0; 32], generation: 0 });\n    let reads = submit.defined_tables()",))
        self.check_forbidden_replacements(
            shell, "coverage reads no row count",
            "    let (live_held, live_missing) = snapshot.live().section_coverage(key, cut);",
            ("    let (live_held, live_missing) = (snapshot.live().row_count().min(1), 0);",))
        self.check_forbidden_replacements(
            shell, "no second resolution of the SQL declarations, and none from the head",
            "    pub async fn declarations_at(", ("    pub fn heads_declarations(head: &HeadState) -> usize { head.snapshot().index_declarations().count() }\n    pub async fn declarations_at(",))

    def test_every_pinned_read_at_a_cut_takes_the_one_time_home_granted_the_version_line(self):
        shell = "cut-time"
        for law, original, replacements in (
            ("the time at a cut is that of the last timed grant at or below it on the one version line (SHARD-v2 ix-interface 2, R36)",
             "self.times.range(..=cut).next_back().map(|(_, time)| *time)",
             ("self.times.range(cut..).next().map(|(_, time)| *time)", "self.times.iter().next().map(|(_, time)| *time)")),
            ("home records the time of each timed grant on the version line it grants",
             "if timed {\n            for grant in &grants {\n                if let Some(time) = grant.time.ok() {\n                    state.times.grant(grant.version, time);",
             ("if timed {\n            for grant in &grants {\n                if let Some(time) = grant.time.ok() {\n                    let _ = (time, grant.version);",)),
            ("home answers the time of a cut from its one ledger",
             "self.lock().times.at(cut)", ("self.lock().previous",)),
            ("a cut takes home's time where home holds it",
             "if let Some(time) = self.time {\n            return Ok(time);\n        }", ("",)),
            ("a cut asks home's time once every owner is complete through it",
             "Some(reader) => reader.cut_time(at).await?,", ("Some(_) => None,",)),
            ("the fallback time is the greatest time any stream of the database records at the cut",
             "time = time.max(source.cut_time(head, self.version).await?);", ("time = source.cut_time(head, self.version).await?;",)),
            ("a cut with no time from home holds every other stream of the database through it",
             "None => self.hold_line(shards, at).await?,", ("None => None,",)),
            ("a ranked read takes the cut's one time",
             "let time = cut.time(source).await?;", ("let time = Timestamp::MIN;",)),
            ("a witness is judged at the cut's one time",
             "let now = cut.time(source).await?;", ("let now = Timestamp(1);",)),
        ):
            self.check_rejected_replacements(shell, law, original, replacements)
        self.check_forbidden_replacements(
            shell, "no pinned read derives a time of its own from an owner's head",
            "    pub fn time(&self) -> Timestamp { self.time }",
            ("    pub fn time(&self) -> Timestamp { self.time }\n    async fn own(&self, source: &SectionSource, part: &PinnedShard) { let _ = source.cut_time(part.head(), self.cut.version()).await; }",
             "    pub fn time(&self) -> Timestamp { self.time }\n    pub fn head_time(&self) -> i64 { self.cut.parts().next().unwrap().head().cut().system_time.0 }"))
        self.check_forbidden_replacements(
            shell, "no time source depends on the owners a read touches: the fallback never folds only self.parts' heads",
            "        for head in self.parts.values().map(PinnedShard::head)",
            ("        for part in self.parts.values() {\n            time = time.max(source.cut_time(part.head(), self.version).await?);\n        }\n        for head in self.parts.values().map(PinnedShard::head)",))
        self.check_forbidden_replacements(
            shell, "no witness read takes a time of its own",
            "        cut.require_held()?;\n        // Row expiry",
            ("        cut.require_held()?;\n        let _ = cut.parts().next().unwrap().head().cut().system_time;\n        // Row expiry",))

    def test_a_database_of_one_shard_runs_no_shard_endpoint_and_nothing_listens(self):
        shell = "remote-port"
        self.check_rejected_replacements(
            shell, "a database of one shard builds no shard runtime, so no endpoint and no listener",
            "if shards.get() == 1 {", ("if shards.get() == 0 {",))
        self.check_forbidden_replacements(
            shell, "the shard runtime builds no peer endpoint",
            "let claims: Arc<dyn ClaimOpener> = Arc::new(TokenClaims {",
            ("let _peer = HomeEndpoint::new;\n        let claims: Arc<dyn ClaimOpener> = Arc::new(TokenClaims {",))
        self.check_forbidden_replacements(
            shell, "the shard peer service binds no listener of its own",
            "pub const MAX_MESSAGE_BYTES: usize = 64 * 1024 * 1024;",
            ("pub const MAX_MESSAGE_BYTES: usize = 64 * 1024 * 1024;\nfn listen() { let _ = TcpListener::bind(\"0.0.0.0:0\"); }",))

    def test_no_shard_peer_call_decides_on_a_clock(self):
        self.check_forbidden_replacements(
            "remote-port", "no shard peer call decides on a clock or a timeout",
            "pub const MAX_MESSAGE_BYTES: usize = 64 * 1024 * 1024;",
            ("pub const MAX_MESSAGE_BYTES: usize = 64 * 1024 * 1024;\nfn late() { let _ = std::time::Instant::now(); }",
             "pub const MAX_MESSAGE_BYTES: usize = 64 * 1024 * 1024;\nfn late() { let _ = tokio::time::timeout(d, f); }"))

    def test_a_threshold_root_needs_k_distinct_signers(self):
        shell = "threshold-root"
        for law, original, replacements in (
            ("a threshold root needs k distinct signers",
             "if signatures.len() < self.k || signatures.len() > self.keys.len() {",
             # Fewer than k signatures admitted, or more than n.
             ("if signatures.is_empty() || signatures.len() > self.keys.len() {",
              "if signatures.len() < self.k {")),
            ("a threshold root needs k distinct signers",
             "            if !signers.insert(signer) {\n                return None;\n            }\n",
             # The defect: one key signing twice, with distinct ECDSA bytes, counts as two signers.
             ("            signers.insert(signer);\n",)),
            ("a threshold root needs k distinct signers",
             "                Some(prior) if *prior != value => return None,\n",
             # Signers of different content counted toward one link.
             ("                Some(_) if false => return None,\n",)),
            ("a threshold root needs k distinct signers",
             ".find_map(|(index, key)| signed.verify(key).ok().map(|value| (index, value)))?;",
             # Every signature attributed to the first key, so distinct signers are never told apart.
             (".find_map(|(_, key)| signed.verify(key).ok().map(|value| (0, value)))?;",)),
            ("a single root admits exactly one signature, by its key",
             "[one] => one.verify(key).ok(),",
             # A single root accepting extra, unchecked signatures.
             ("[one, ..] => one.verify(key).ok(),",)),
            ("a single root admits exactly one signature, by its key",
             "Self::Threshold(rule) => rule.verify(signed.signatures()),",
             ("Self::Threshold(rule) => signed.signatures().first().and_then(|one| one.verify(&rule.keys()[0]).ok()),",)),
            ("a threshold rule names 2 to MAX_KEYS distinct keys of which 1 <= k <= n sign",
             "if !(2..=MAX_KEYS).contains(&keys.len()) || k == 0 || k > keys.len() || !distinct {",
             ("if !(2..=MAX_KEYS).contains(&keys.len()) || k > keys.len() || !distinct {",
              "if !(1..=MAX_KEYS).contains(&keys.len()) || k == 0 || k > keys.len() || !distinct {",
              "if !(2..=MAX_KEYS).contains(&keys.len()) || k == 0 || k > keys.len() {")),
            ("a chain's first link is verified under its root's rule, and each later link under its parent's delegate",
             "root_rule.verify(leaf).ok_or_else(invalid_capability)?,",
             ("leaf.signatures()[0].verify(&ceiling_key).map_err(|_| invalid_capability())?,",)),
            ("a chain's first link is verified under its root's rule, and each later link under its parent's delegate",
             "let mut link = root_rule.verify(&delegations.first).ok_or_else(invalid_capability)?;",
             ("let mut link = delegations.first.signatures()[0].verify(&ceiling_key).map_err(|_| invalid_capability())?;",)),
            ("a rotation is signed under the root's current rule",
             "rule.verify(&signed).is_some_and(|statement| statement == expected)",
             ("rule.verify(&signed).is_some()",)),
            ("a rotation transition is authorized by the root's current rule",
             "|| !rotation.authorized_by(&current.rule, cell)",
             ("|| !rotation.authorized_by(&rotation.rule, cell)", "|| false")),
            ("a rotation transition is authorized by the root's current rule",
             "if !rotation.authorized_by(&prior.rule, cell) {",
             ("if false {", "if !rotation.authorized_by(&current.rule, cell) {")),
            ("a rotation transition is authorized by the root's current rule",
             "&& rotation.rule == current.rule",
             ("&& true",)),
            ("a rotation transition is authorized by the root's current rule",
             "if rotation.from_version != current.version {",
             ("if false {",)),
            ("a link's parent digest is the parent's domain and canonical content, whatever its signatures",
             "        hash.update(T::DOMAIN.as_bytes());\n",
             ("",)),
            ("each admitted delegation becomes the parent by its content digest",
             "digest: Chain::link_digest(link),",
             ("digest: Sha256::digest(link.encode_cbor()).into(),",)),
        ):
            self.check_rejected_replacements(shell, law, original, replacements)
        self.check_rejected_replacements(
            shell, "the grant root set is public verification material: its route reads no credential and its handler no principal",
            "cell_paths::GRANT_ROOTS => Some(Route::Public),",
            ("cell_paths::GRANT_ROOTS => Some(Route::Ordinary),",))
        grant_roots = (
            "async fn grant_roots(&self, request: Request<proto::GrantRootsRequest>) -> Result<Response<proto::GrantRootsReply>, Status> {"
            "\n        let call = PublicCall::of(&request)?;\n        let body"
        )
        self.check_rejected_replacements(
            shell, "the grant root set is public verification material: its route reads no credential and its handler no principal",
            grant_roots,
            (grant_roots.replace("PublicCall::of(&request)?;", "Admitted::of(&request)?;\n        capability_admits(&call, Verb::GrantRoots)?;"),))
        self.check_rejected_replacements(
            shell, "a public call is admitted before any credential or chain is read",
            "if route == Route::Public {",
            ("let _early = Credentials::parse(headers)?;\n        if route == Route::Public {",
             "let _chain = login::capability_chain(headers)?;\n        if route == Route::Public {",
             "if route == Route::Public && headers.is_empty() {"))
        self.check_forbidden_replacements(
            shell, "a root-signed link never has its signatures taken one at a time against a single key",
            "pub(crate) fn verify<T: Signable + PartialEq>(&self, signed: &RootSigned<T>) -> Option<T> {",
            ("pub(crate) fn verify_cose<T: Signable + PartialEq>(&self, signed: &RootSigned<T>) -> Option<T> {",))

    def test_a_pinned_read_holds_the_floors_and_pin_cut_exists_for_every_shard_count(self):
        shell = "pin-floor"
        floor = "a flush's history floor never rises above the lowest pinned read's time (SHARD-v2 ix-interface 2)"
        horizon = "a compaction's horizon never rises above the lowest pinned read's time"
        self.check_rejected_replacements(
            shell, floor, "self.database.pinned_floor_time().map_or(floor, |pin| floor.min(pin))",
            ("floor", "self.database.pinned_floor_time().map_or(floor, |pin| floor.max(pin))"))
        self.check_rejected_replacements(
            shell, horizon, "self.database.pinned_floor_time().map_or(horizon, |pin| horizon.min(pin))",
            ("horizon", "self.database.pinned_floor_time().map_or(horizon, |pin| horizon.max(pin))"))
        self.check_forbidden_replacements(
            shell, "no pinned read's time raises a floor",
            "self.database.pinned_floor_time().map_or(horizon, |pin| horizon.min(pin))",
            ("self.database.pinned_floor_time().map_or(horizon, |pin| horizon.max(pin))",))
        self.check_rejected_replacements(
            shell, "pin_cut exists for every N: across shards it delegates to ShardReads::pin_cut_for",
            "return reads.pin_cut_for(places, at).await;",
            ("return reads.pin_cut(&BTreeSet::new(), at).await;",))
        self.check_rejected_replacements(
            shell, "pin_cut at one shard is home's single part over the writer's pinned state",
            "let (pin, head) = self.writes.pin_read(at).await?;",
            ("let (pin, head) = self.writes.applied_head().await.map(|head| (head.clone(), head))?;",))
        self.check_rejected_replacements(
            shell, "a database's pinned floor is the lowest of its own pins and home's",
            "sharded.pinned_floor_time(ShardId::HOME))]\n            .into_iter().flatten().min()",
            ("sharded.pinned_floor_time(ShardId::HOME))]\n            .into_iter().flatten().max()",))
        self.check_rejected_replacements(
            shell, "a pin at one shard holds the head's time at the head and every time below it",
            "let time = if cut.basis.position() == at.0 { cut.system_time } else { rtdb_value::timestamp::Timestamp::MIN };",
            ("let time = cut.system_time;",
             "let time = if cut.basis.position() <= at.0 { cut.system_time } else { rtdb_value::timestamp::Timestamp::MIN };"))

    def test_a_history_floor_raise_gates_and_waits_for_every_shard(self):
        shell = "floor-raise"
        self.check_rejected_replacements(
            shell, "a history floor raise is a visible-class global that gates every other shard's grants (SHARD-v2 A13, A21)",
            "HistoryFloorRaised as Schema>::NAME).is_some() {",
            ("HistoryFloorRaised as Schema>::NAME).is_none() {",))
        self.check_rejected_replacements(
            shell, "a shard folds a history floor raise at home's version, before any later version (SHARD-v2 A13)",
            "meta.fold_control(section, global.version.0))?;",
            ("meta.fold_control(section, 0))?;",))
        self.check_rejected_replacements(
            shell, "a shard acknowledges the globals it folded to home through its next forwarded call (SHARD-v2 A13)",
            "if applied_globals && self.shard != ShardId::HOME {",
            ("if false && self.shard != ShardId::HOME {",))
        self.check_rejected_replacements(
            shell, "home's own writer appends a raise as a global ask, which gates",
            "self.append_control_frame(Record::Beacon, sections, true).await?;",
            ("self.append_control_frame(Record::Beacon, sections, false).await?;",))
        self.check_rejected_replacements(
            shell, "an exact read's fold of home's globals folds a history floor raise at home's version (SHARD-v2 A13)",
            "state.fold_control(|meta| meta.fold_control(section, global.version.0))?;",
            ("state.fold_control(|meta| meta.fold_control(section, 0))?;",))
        self.check_rejected_replacements(
            shell, "home takes a shard's forwarded call as its acknowledgement of the globals through globals_after, never the reader's none (SHARD-v2 A13)",
            "if shard != ShardId::HOME && globals_after.0 != u64::MAX {",
            ("if shard != ShardId::HOME {",))
        self.check_rejected_replacements(
            shell, "a raise's wait for the shards' acknowledgements is bounded by the detection interval and refused FLOOR_UNACKED (SHARD-v2 A13, §7)",
            "Anomaly::from_code(crate::errors::FLOOR_UNACKED,",
            ("Anomaly::from_code(crate::errors::SHARD_STALE,",))
        self.check_rejected_replacements(
            shell, "a raise is answered only after every shard acknowledged folding it (SHARD-v2 A13, A21)",
            "self.acknowledge_globals().await?;",
            ("",))
        self.check_rejected_replacements(
            shell, "an idle shard folds the raise before it is acknowledged, and home waits for every placed shard's acknowledgement",
            "self.home.await_globals_applied(self.home.last_global(), super::read::READ_PATIENCE).await",
            ("Ok(())",))
        self.check_rejected_replacements(
            shell, "an idle shard folds the raise before it is acknowledged, and home waits for every placed shard's acknowledgement",
            "if *shard != ShardId::HOME {",
            ("if false {",))
        self.check_rejected_replacements(
            shell, "a database of shards raises through the sharded path and the global gating raise, never a bare append (SHARD-v2 A13, A21)",
            "self.sharded_or_refuse()?.raise_floor_global(rtdb_history::Entry::new(vec![section])?).await?;",
            ("self.sharded_or_refuse()?.append_home_sections(rtdb_history::Entry::new(vec![section])?).await?;",))
        self.check_forbidden_replacements(
            shell, "no raise logs the global through a bare control append that waits for nobody (SHARD-v2 A13)",
            "self.sharded_or_refuse()?.raise_floor_global(rtdb_history::Entry::new(vec![section])?).await?;",
            ("self.sharded_or_refuse()?.append_home_sections(rtdb_history::Entry::new(vec![section])?).await?;",
             "return Err(Anomaly::from_code(crate::errors::FLOOR_RAISE_SHARDED, \"refused\"));"))
        self.check_rejected_replacements(
            shell, "each shard clamps the raise by its own pins and the reply names the shard (SHARD-v2 A21)",
            "shard: Some(shard.0) });",
            ("shard: None });",))
        self.check_rejected_replacements(
            shell, "each shard clamps the raise by its own pins and the reply names the shard (SHARD-v2 A21)",
            "if clamp.is_none_or(|held| at.0 < held.at) {",
            ("if clamp.is_none() {",))
        self.check_rejected_replacements(
            shell, "home's and each shard database's restorable floor are raised and their roots published after a raise (SHARD-v2 R1, A21)",
            "if home_rose || shards_rose {",
            ("if home_rose {",))
        self.check_rejected_replacements(
            shell, "a pinned cut below the history floor in force is refused CutRetired (SHARD-v2 A13)",
            "self.require_not_retired(at)?;",
            ("",))
        self.check_rejected_replacements(
            shell, "the floor in force now across a shard runtime is the highest raise a shard folded: the follower seam (SHARD-v2 A13)",
            ".max_by_key(|raised| raised.position)",
            (".min_by_key(|raised| raised.position)",))
        self.check_rejected_replacements(
            shell, "an unacknowledged raise is Busy and a repeat finishes it",
            'Code::new("rtdb.shard/floor-unacked", Kind::Busy(BusyKind::Busy))',
            ('Code::new("rtdb.shard/floor-unacked", Kind::Fault(FaultKind::Internal))',))

    def test_every_read_path_of_a_shard_refuses_below_the_history_floor(self):
        shell = "floor-reads"
        self.check_rejected_replacements(
            shell, "a read at a version below the history floor is refused CutRetired, and a read at the floor is answered (SHARD-v2 R1)",
            "Some(raised) if at.0 < raised.position => Err(Anomaly::from_code(crate::errors::CUT_RETIRED,",
            ("Some(raised) if at.0 <= raised.position => Err(Anomaly::from_code(crate::errors::CUT_RETIRED,",
             "Some(raised) if at.0 < raised.position => Err(Anomaly::from_code(crate::errors::CUT_UNDONE,"))
        self.check_rejected_replacements(
            shell, "the reads of every shard and one shard's reader take their floor through the one rule (SHARD-v2 R1)",
            "retired_below(self.raised_floor(), at) }",
            ("Ok(()) }",))
        self.check_rejected_replacements(
            shell, "the reads of every shard and one shard's reader take their floor through the one rule (SHARD-v2 R1)",
            "retired_below(self.floor_in_force(), at) }",
            ("Ok(()) }",))
        self.check_rejected_replacements(
            shell, "a fresh read of shards answers at a version at or above the floor in force (SHARD-v2 R1)",
            "self.require_not_retired(version)?;\n        let heads = readers.iter()",
            ("let heads = readers.iter()",))
        self.check_rejected_replacements(
            shell, "a cross-shard decision refuses a participant read at v-1 below the floor, before the wait and on the head it reads (SHARD-v2 R1, X2)",
            "reader.require_not_retired(self.before)?;",
            ("",))
        self.check_rejected_replacements(
            shell, "a cross-shard decision refuses a participant read at v-1 below the floor, before the wait and on the head it reads (SHARD-v2 R1, X2)",
            "retired_below(head.meta.raised_floor(), self.before)?;",
            ("",))
        self.check_rejected_replacements(
            shell, "a coordinator refuses a decision whose v-1 lies below the floor it folded (SHARD-v2 R1, X2)",
            "retired_below(head.meta.raised_floor(), peers.before)?;",
            ("",))
        self.check_rejected_replacements(
            shell, "an exact, as-of or head read across shards is refused CutRetired below the floor in force before it opens its cuts (SHARD-v2 R1)",
            "reads.require_not_retired(rtdb_value::coord::Version(version))?;",
            ("",))
        self.check_rejected_replacements(
            shell, "a follower's read across shards is refused CutRetired below the floor in force now, taken from the one replica-read admission and not from what the follower folded (SHARD-v2 R1)",
            "admission.require_cut(version)?;\n    for (_, head) in &heads {",
            ("for (_, head) in &heads {",))

    def test_a_shards_collected_prefix_is_evidence_on_homes_line_for_every_storage_incarnation(self):
        shell = "floor-evidence"
        self.check_rejected_replacements(
            shell, "a shard shows collection only while every retired incarnation of it is gone (SHARD-v2 R1)",
            "if !view.retired.iter().all(|retired| matches!(retired, Some(OwnStorage::Gone))) {",
            ("if !view.retired.iter().any(|retired| matches!(retired, Some(OwnStorage::Gone))) {",
             "if !view.retired.iter().all(|retired| !matches!(retired, None)) {",))
        self.check_rejected_replacements(
            shell, "a shard whose database certified no position, or cannot be read, shows nothing (SHARD-v2 R1)",
            "let Some(OwnStorage::Collected(collected)) = current.storage else { return None };",
            ("let Some(OwnStorage::Collected(collected)) = current.storage else { return Some(Lsn(raised.0)) };",
             "let collected = match current.storage { Some(OwnStorage::Collected(collected)) => collected, _ => u64::MAX };",))
        self.check_rejected_replacements(
            shell, "a log collected past its root's checkpoint maps to the root's frontier, never beyond it (SHARD-v2 R1)",
            "Some(root) if collected > root.through.0 => Some(Lsn(root.frontier.0)),",
            ("Some(root) if collected >= root.through.0 => Some(Lsn(root.frontier.0)),",
             "Some(root) if collected > root.through.0 => Some(Lsn(raised.0)),",))
        self.check_rejected_replacements(
            shell, "a log collected short of its root's checkpoint claims no more than its Stream's version (SHARD-v2 R1)",
            "Some(_) => Some(Lsn(current.since.0)),",
            ("Some(_) => Some(Lsn(raised.0)),",))
        self.check_rejected_replacements(
            shell, "an unrooted log maps its first uncollected frame, and an unreadable one shows nothing (SHARD-v2 R1)",
            "frames.iter().find(|frame| frame.lsn.0 >= collected).map_or(raised.0, |frame| frame.version.0)",
            ("frames.iter().find(|frame| frame.lsn.0 >= collected).map_or(raised.0, |frame| raised.0)",
             "frames.iter().find(|frame| frame.lsn.0 > collected).map_or(raised.0, |frame| frame.version.0)",))
        self.check_rejected_replacements(
            shell, "each shard the placement names reports at its placement epoch, and one that shows nothing is left out (SHARD-v2 R1)",
            "if let Some(collected_before) = super::collection_evidence::home_line(&view, raised) {",
            ("if let Some(collected_before) = super::collection_evidence::home_line(&view, raised).or(Some(Lsn(raised.0))) {",))
        self.check_rejected_replacements(
            shell, "every storage incarnation a shard retired is read before the shard reports (SHARD-v2 R1)",
            "for database in placement.retired_of(shard) {",
            ("for database in std::iter::empty::<uuid::Uuid>() {",))
        self.check_rejected_replacements(
            shell, "a shard's evidence is read from the database that holds its stream now, with its newest root",
            "let root = self.roots.get(&shard).cloned();",
            ("let root = None::<ShardRoot>;",))
        self.check_rejected_replacements(
            shell, "a stream given back, or replaced, retires the database that held it and the placement keeps it (SHARD-v2 R1)",
            "self.retired.entry(shard.0).or_default().insert(gave);",
            ("drop(gave);",))
        self.check_rejected_replacements(
            shell, "the placement snapshot carries the retired databases of each shard",
            "retired: self.retired.iter().flat_map(",
            ("retired: Vec::new().into_iter().flat_map(",))
        self.check_rejected_replacements(
            shell, "a shard database is gone only on RTDB's settled disposal records, never on a NotFound head (SHARD-v2 R1)",
            "Err(Refusal::NotFound) => self.gone_if_settled(&log, database).await,",
            ("Err(Refusal::NotFound) => Ok(OwnStorage::Gone),",))
        self.check_forbidden_replacements(
            shell, "a NotFound head is never Gone by itself (SHARD-v2 R1)",
            "Err(Refusal::NotFound) => self.gone_if_settled(&log, database).await,",
            ("Err(Refusal::NotFound) => Ok(OwnStorage::Gone),",))
        self.check_rejected_replacements(
            shell, "a shard database is gone only on RTDB's settled disposal records, never on a NotFound head (SHARD-v2 R1)",
            "Ok(head) if matches!(head.value, Head::End { .. }) => self.gone_if_settled(&log, database).await,",
            ("Ok(head) if matches!(head.value, Head::End { .. }) => Ok(OwnStorage::Gone),",))
        self.check_forbidden_replacements(
            shell, "a disposal that is not settled in the records is never Gone (SHARD-v2 R1)",
            "if self.disposal_settled(log, database).await? {",
            ("if true {",))
        for law, original, mutant in (
            ("the marker publication requires prepared evidence and absence of tombstones, final retirement and roots",
             "if self.is_disposed(database).await?", "if false"),
            ("the marker publication requires prepared evidence and absence of tombstones, final retirement and roots",
             "|| self.has_final_retirement(database).await?", ""),
            ("the marker publication requires prepared evidence and absence of tombstones, final retirement and roots",
             '|| !self.store.list(Some(&ObjectKey::new(format!("db/{database}/roots"))?)).await?.is_empty()', ""),
            ("the settled whole-log tile rejects gaps, unsettled keys and an incomplete tail",
             "record.extent.base != through.checked_add(1)?", "record.extent.base < through.checked_add(1)?"),
            ("the settled whole-log tile rejects gaps, unsettled keys and an incomplete tail",
             "let SegmentRetirementState::Settled(until) = record.state else { return None };",
             "let until = rtdb_log::WitnessedDeadline::from_micros(0);"),
            ("the settled whole-log tile rejects gaps, unsettled keys and an incomplete tail",
             "(through == end).then_some(lease_deadline)", "Some(lease_deadline)"),
            ("the shard reads only the permanent disposal marker and judges its lease deadline",
             "else { return Ok(false) };", "else { return Ok(true) };"),
            ("the shard reads only the permanent disposal marker and judges its lease deadline",
             "settled.lease_deadline.judge(now) == rtdb_log::Verdict::Past",
             "settled.lease_deadline.judge(now) != rtdb_log::Verdict::Future"),
        ):
            self.check_rejected_replacements(shell, law, original, (mutant,))
        self.check_rejected_replacements(
            "disposal-tombstone", "absent storage cannot report Gone without reading the completion marker",
            "Disposal::Absent => self.disposal_progress(db_id).await,",
            ("Disposal::Absent => Ok(DisposalProgress::Gone),",))
        self.check_rejected_replacements(
            shell, "a shard database's collected position is the one its head certifies",
            "OwnStorage::Collected(history.collected_before)",
            ("OwnStorage::Collected(history.in_force.position)",))
        self.check_rejected_replacements(
            shell, "shard databases that certify no collection refuse, and the shard shows nothing (SHARD-v2 R1)",
            "Err(Anomaly::from_code(crate::errors::SHARD_UNSUPPORTED, \"These shard databases certify no collection\"))",
            ("Ok(OwnStorage::Gone)",))
        self.check_rejected_replacements(
            shell, "a database of shards collects with every shard's evidence, and a database of one shard with none (SHARD-v2 R1, N = 1)",
            "return reclaim.collect_with_shard_evidence(&seat.log, &head, &evidence).await;",
            ("return reclaim.collect_with_shard_evidence(&seat.log, &head, &[]).await;",
             "return reclaim.collect(&seat.log, &head).await;",))
        self.check_rejected_replacements(
            shell, "a database of shards collects with every shard's evidence, and a database of one shard with none (SHARD-v2 R1, N = 1)",
            "        reclaim.collect(&seat.log, &head).await\n",
            ("        reclaim.collect_with_shard_evidence(&seat.log, &head, &[]).await\n",))
        self.check_rejected_replacements(
            shell, "each shard's own database is collected before its evidence is read (SHARD-v2 R1)",
            "sharded.collect_own_databases(reclaim.as_ref()).await;",
            ("",))
        self.check_rejected_replacements(
            shell, "the cell hands each shard's evidence, epoch and position as they are, to collection (SHARD-v2 R1)",
            "shard: proof.shard, placement_epoch: proof.placement_epoch, collected_before: proof.collected_before,",
            ("shard: proof.shard, placement_epoch: 0, collected_before: proof.collected_before,",
             "shard: proof.shard, placement_epoch: proof.placement_epoch, collected_before: rtdb_value::coord::Lsn(u64::MAX),",))
        self.check_rejected_replacements(
            shell, "collection passes the shards' evidence to the confirmed pass (SHARD-v2 R1)",
            ".collect_confirmed_with_shard_evidence(log, head, evidence).await.map(drop)",
            (".collect_confirmed_with_shard_evidence(log, head, &[]).await.map(drop)",))

    def test_every_shard_segment_drop_is_journalled_and_a_retired_database_is_driven_to_its_receipt(self):
        shell = "shard-disposal"
        trim = "every segment a shard's trim drops is journalled through the drop-intent path, after a pending drop resumes (SHARD-v2 R1)"
        self.check_rejected_replacements(
            shell, trim, "super::super::cut_evidence::drop_journalled_segment(store, log, &segment, end, covering).await\n        }).await.map_err",
            ("}).await.map_err",))
        self.check_rejected_replacements(
            shell, trim, "let dropped = CollectionRecords::new(self.store.as_ref()).resume_segment_drops(&seat.log, Some(&checkpoint)).await?;",
            ("let dropped = Vec::<uuid::Uuid>::new(); let _ = &seat.log;", "let dropped = CollectionRecords::new(self.store.as_ref()).resume_segment_drops(&seat.log, None).await?;"))
        self.check_forbidden_replacements(
            shell, "a shard's trim never drops a segment without its journal entry (SHARD-v2 R1)",
            "db_log.drop_covered_with(&checkpoint, &fetch, through, |segment, end| async move {",
            ("db_log.drop_covered(&checkpoint, &fetch, through, |segment, end| async move {",))
        journal = "a segment drop records its admitted extent before Logkeeper deletes it, and settles its keys after (SHARD-v2 R1)"
        self.check_rejected_replacements(
            shell, journal, "records.begin_segment_drop(log.database(), segment_id, extent)",
            ("SegmentRetirement::default()",))
        self.check_rejected_replacements(
            shell, journal, "records.withdraw_segment_drop(log.database(), segment_id).await.map_err(DropCoveredError::Evidence)?;",
            ("",))
        self.check_rejected_replacements(
            shell, journal, "records.acknowledge_segment_drop(log, segment_id).await.map_err(DropCoveredError::Evidence)",
            ("Ok(())",))
        self.check_rejected_replacements(
            shell, "home's drop takes the same journalled path as every shard database's (SHARD-v2 R1)",
            "drop_journalled_segment(self.database.store.as_ref(), log, segment, end, coverage).await",
            ("log.maintenance.drop_segment(segment, coverage).await.map_err(|error| DropCoveredError::Log(rtdb_log::segment_log::write_error(error)))",))
        driven = "a retired shard database is ended, then disposed of through the one path every ended database takes, and settled only on its Gone (SHARD-v2 R1)"
        self.check_rejected_replacements(
            shell, driven, "Ok(reclaim.dispose_ended(&log.pool(), ended).await? == crate::reclaim::DisposalProgress::Gone)",
            ("Ok(reclaim.dispose_ended(&log.pool(), ended).await? != crate::reclaim::DisposalProgress::Gone)",
             "Ok(true)",))
        self.check_rejected_replacements(
            shell, driven, "match self.dispose(database).await {\n            Ok(()) => {}\n            Err(error) if super::is_database_gone(&error) => return self.disposal_settled(&log, database).await,",
            ("match Ok::<(), Anomaly>(()) {\n            Ok(()) => {}\n            Err(error) if super::is_database_gone(&error) => return self.disposal_settled(&log, database).await,",))
        self.check_rejected_replacements(
            shell, "every database a merge retired is driven to its disposal receipt by home's collection, resuming after a crash (SHARD-v2 R1)",
            "for (shard, database) in self.home.placement().retired() {",
            ("for (shard, database) in std::iter::empty::<(ShardId, uuid::Uuid)>() {",))
        self.check_rejected_replacements(
            shell, "the cell disposes of an ended shard database as of any ended database, and reports Gone only for a gone one (SHARD-v2 R1)",
            "DisposalStep::Deferred | DisposalStep::Remaining { .. } => DisposalProgress::Pending,",
            ("DisposalStep::Deferred | DisposalStep::Remaining { .. } => DisposalProgress::Gone,",))

    def test_a_receiver_database_holds_nothing_until_its_place_is_durable_and_an_unplaced_one_is_disposed_of(self):
        shell = "receiver-placed"
        carry = "a receiver's deadline slots are carried only once the Place that names its shard is durable and folded (SHARD-v2 §2)"
        adopted = "a receiver's Adopted is appended only once the Place that names its shard is durable and folded (SHARD-v2 §2)"
        readmit = "a merge re-admits a giver's files only once the Place is durable and folded (SHARD-v2 §2)"
        guard = "the guard names a shard a Place gave places under its own epoch, home excepted (SHARD-v2 §2)"
        body = "if self.shard == ShardId::HOME || (self.head().meta.shard_placement().epoch(self.shard) == Some(self.epoch) && !self.places().is_empty()) {"
        for law, original, replacement in (
            (carry, "    pub(crate) async fn carry_slots(&self, giver: &dyn HomeLog, places: &[PlaceRange]) -> Result<()> {\n        self.require_placed()?;\n",
             "    pub(crate) async fn carry_slots(&self, giver: &dyn HomeLog, places: &[PlaceRange]) -> Result<()> {\n"),
            (adopted, "            return Ok(None);\n        }\n        self.require_placed()?;\n        let floor = (self.clock)();",
             "            return Ok(None);\n        }\n        let floor = (self.clock)();"),
            (readmit, "            return Ok(());\n        }\n        self.require_placed()?;\n        let census",
             "            return Ok(());\n        }\n        let census"),
            (guard, body, "if true {"),
            (guard, body, "if self.shard == ShardId::HOME || self.head().meta.shard_placement().epoch(self.shard) == Some(self.epoch) {"),
        ):
            self.check_rejected_replacements(shell, law, original, (replacement,))
        self.check_rejected_replacements(
            shell, "a split's receiver is built and adopts only after the Place is appended (SHARD-v2 §2)",
            "        let handoff = split_seated(&self.home, giving, receiver, places.clone(), self.node.clone()).await?;\n",
            ("",))
        self.check_rejected_replacements(
            shell, "a split's receiver database is created empty after its Prepare and holds nothing till its Place (SHARD-v2 §2)",
            "    home.begin_global(Record::Shard(ShardRecord::Prepare { shard, database }))?.commit().await?;\n    let log = databases.create(database).await?;",
            ("    let log = databases.create(database).await?;\n    home.begin_global(Record::Shard(ShardRecord::Prepare { shard, database }))?.commit().await?;",))
        unplaced = "a database home prepared for a shard no Place names is driven to its disposal receipt by home's collection, from the Prepare record (SHARD-v2 §2)"
        self.check_rejected_replacements(
            shell, unplaced, "for (shard, prepared) in self.home.placement().unplaced() {",
            ("for (shard, prepared) in std::iter::empty::<(ShardId, rtdb_fold_persisted::history::OwnStream)>() {",))
        self.check_rejected_replacements(
            shell, unplaced, "if let Err(error) = self.own.drive_disposal(prepared.database(), reclaim).await {",
            ("if let Err(error) = self.own.dispose(prepared.database()).await {",))
        self.check_rejected_replacements(
            shell, "a Prepare that orphans an earlier prepared database retires it, so its disposal is driven and never forgotten (SHARD-v2 §2)",
            "            self.retired.entry(shard.0).or_default().insert(orphan);\n        }\n        Ok(())",
            ("        }\n        Ok(())",))
        self.check_rejected_replacements(
            shell, "a split that crashed after its Stream and before its Place gives the empty receiver's stream back before starting over (SHARD-v2 §2)",
            "if self.home.placement().epoch(receiver).is_none() && self.home.placement().stream_of(receiver).is_some() {",
            ("if false {",))

    def test_a_receiver_incarnation_has_a_database_id_of_its_own_derived_from_its_prepare(self):
        shell = "receiver-placed"
        remote = "rust/crates/writer/src/multi/shard/remote_topology.rs"
        derived = "a receiver incarnation's database id derives from home's database, the shard and the version of its Prepare, which is unique per Prepare (SHARD-v2 §2)"
        self.check_rejected_replacements(
            shell, derived, "    h.update(prepared_at.0.to_be_bytes());\n", ("",))
        self.check_rejected_replacements(
            shell, derived, "    h.update(receiver.0.to_be_bytes());\n    h.update(prepared_at.0.to_be_bytes());",
            ("    h.update(prepared_at.0.to_be_bytes());\n    h.update(receiver.0.to_be_bytes());",))
        taken = "a split's Prepare is taken by begin_prepare, so the id is derived from the Prepare's own version and never handed in (SHARD-v2 §2)"
        self.check_rejected_replacements(
            shell, taken, "let (pending, database) = home.begin_prepare(shard, home_database)?;",
            ("let (pending, database) = (home.begin_global(Record::Shard(ShardRecord::Prepare { shard, database: home_database }))?, home_database);",))
        self.check_rejected_replacements(
            shell, taken, "            refuse_disposed(home, databases, database).await?;\n",
            ("",))
        self.check_rejected_replacements(
            shell, "a repeat reuses the prepared database only while it still opens for reading; a disposed one takes a new Prepare (SHARD-v2 §2)",
            "Some(database) if databases.reader(database).await.is_ok() => database,",
            ("Some(database) => database,",))
        self.check_rejected_replacements(
            shell, "a database id whose head shows a tombstone, or that home retired, is refused with a declared code (SHARD-v2 §2)",
            "if tombstoned || retired {", ("if false {", "if tombstoned {"))
        self.check_rejected_replacements(
            shell, "home names a new receiver database by the version its Prepare takes (SHARD-v2 §2)",
            "let database = super::remote_topology::database_of(home_database, shard, pending.version);",
            ("let database = super::remote_topology::database_of(home_database, shard, Version(0));",
             "let database = super::remote_topology::database_of(home_database, shard, Version(shard.0.into()));"))

    def test_a_shard_root_records_the_restorable_floor_of_its_own_database(self):
        shell = "restorable-floor"
        home = "writer_history_floor: history_floor,"
        self.check_rejected_replacements(
            shell, "home's published root records the restorable floor in force on home's own database (SHARD-v2 R1)",
            "let history_floor = home_handle.restorable_floor().await?;",
            ("let history_floor = 0u64;",))
        self.check_forbidden_replacements(
            shell, "no shard root records a literal 0 as its history floor", "reader_lease_floor: Timestamp::MIN, " + home,
            ("reader_lease_floor: Timestamp::MIN, writer_history_floor: 0,",))
        self.check_rejected_replacements(
            shell, "a shard database's trim root records the restorable floor in force on that shard's own database (SHARD-v2 R1)",
            "let history_floor = super::super::flush::history_floor_in_force(&seat.log).await?;",
            ("let history_floor = 0u64;",))
        self.check_forbidden_replacements(
            shell, "no shard database root records a literal 0 as its history floor", "reader_lease_floor: Timestamp::MIN, " + home,
            ("reader_lease_floor: Timestamp::MIN, writer_history_floor: 0,",))

    def test_a_visible_segment_without_a_section_is_repaired_and_never_reads_as_empty(self):
        shell = "pin-floor"
        marked = "sections.section(key).map_or(Beside::Missing, Beside::Held)"
        self.check_rejected_replacements(
            shell, "a segment visible at the cut with no section is missing, never passed over as predating it", marked,
            ("sections.section(key).map_or(Beside::Predates, Beside::Held)",))
        reload = "Err(error) if repairable(&error) => {}"
        self.check_rejected_replacements(
            shell, "only section damage or loss selects repair; other storage errors are returned", reload,
            ("Err(_) => {}", "Err(error) if repairable(&error) => return Ok(None),"))
        derived = "derive_section(snapshot, storage, repair, trie, key).await.map(Some)"
        self.check_rejected_replacements(
            shell, "a missing or damaged section is derived again from the file's rows, never read as empty", derived,
            ("Ok(Some(Section::default()))",))
        self.check_forbidden_replacements(
            shell, "no empty fallback stands for a missing section", "Beside::Missing => None,",
            ("Beside::Missing => return Ok(None),",))
        self.check_forbidden_replacements(
            shell, "no empty fallback stands for a missing section", marked,
            ("sections.section(key).map(Beside::Held).unwrap_or_else(|| Beside::Predates)",))

    def test_a_pinned_shard_reads_its_index_sections_through_the_one_read_path(self):
        self.check_rejected_replacements(
            "pin-floor", "a pinned shard's index sections come from the one read path, repaired_sections_at, over its head's snapshot at the cut",
            "repaired_sections_at(head.snapshot(), &self.storage, key, range, cut.0, repair).await",
            ("repaired_sections_at(head.snapshot(), &self.storage, key, range, u64::MAX, repair).await",
             "repaired_sections_at(head.snapshot(), &self.storage, key, &(Vec::new(), Vec::new()), cut.0, repair).await"))

    def test_a_pinned_cut_repairs_sections_with_the_definitions_at_the_cut(self):
        shell = "pin-floor"
        ruled = "a pinned cut repairs sections with the definitions at the cut, not the head's (SHARD-v2 ix-cut)"
        self.check_rejected_replacements(
            shell, ruled, "let maintained = self.maintained_at(head, cut).await?;",
            ("let maintained = TypedProjections.maintained(head, &self.storage).await?;",
             "let maintained = self.maintained_at(head, Version(head.cut().basis.position())).await?;"))
        self.check_rejected_replacements(
            shell, "the definitions at the cut are the typed registry read at the cut's own position and system time",
            "TypedProjections.maintained_at(head, &self.storage, at).await",
            ("TypedProjections.maintained_at(head, &self.storage, current).await",))
        self.check_rejected_replacements(
            shell, "the typed registry is read at the cut asked for, not at the head's cut (SHARD-v2 ix-cut)",
            "read_with_limit(head, storage, &keys, cut, REGISTRY_READ_BYTES)",
            ("read_with_limit(head, storage, &keys, head.cut(), REGISTRY_READ_BYTES)",))
        self.check_rejected_replacements(
            shell, "each table's generation is resolved at the cut's system time", "let time = cut.system_time;",
            ("let time = head.cut().system_time;",))

    def test_a_placed_index_cannot_activate_from_a_single_owner(self):
        shell = "index-prefetch"
        self.check_rejected_replacements(
            shell, "adapter activation uses guarded section coverage",
            "Ok(((table, identity), coverage.complete()))",
            ("Ok(((table, identity), true))", "Ok(((table, identity), coverage.held > 0))"))
        for original, replacements in (
            ("ReadKey::Coverage { table, .. } if placed(table) => owners.iter().copied().collect(),",
             ("ReadKey::Coverage { table, .. } if placed(table) => vec![own],",)),
            ("if answered != *owners {", ("if answered == 0 {",)),
            ("require_every_owner(&round, &owed)?;", ("",)),
        ):
            self.check_rejected_replacements(
                shell, "one owner's evidence cannot activate a placed table's staged index", original, replacements)
        for original, replacements in (
            ("resident = head.make_resident(&missing).await?;\n        &resident\n    };\n    let memory = Arc::clone(admission.reservation_mut().budget());",
             ("let _ = &resident;\n        head\n    };\n    let memory = Arc::clone(admission.reservation_mut().budget());",)),
            ('if !head.unresident([table]).is_empty() {\n                    return Err(Anomaly::from_code(crate::errors::READ_SET_CUT, "Coverage',
             ('if false {\n                    return Err(Anomaly::from_code(crate::errors::READ_SET_CUT, "Coverage',)),
            ("crate::index::section_coverage(&reader.snapshot, &section, at.basis.position())",
             ("crate::index::section_coverage(&reader.snapshot, &section, head.cut().basis.position())",)),
        ):
            self.check_rejected_replacements(
                shell, "section coverage is read at the prefetched decision basis with the catalog resident",
                original, replacements)
        self.check_rejected_replacements(
            shell, "coverage evidence cannot be reused at another decision basis",
            "if self.cut != at {\n            self.coverages.clear();",
            ("if self.cut == at {\n            self.coverages.clear();", "if self.cut != at {\n            let _ = &self.coverages;"))
        self.check_rejected_replacements(
            shell, "unrecorded index building has a retryable decision kind",
            "Evidence::Unrecorded(Refusal::IndexBuilding { .. }) => Outcome::Refused { error: index_building() }",
            ("Evidence::Unrecorded(Refusal::IndexBuilding { .. }) => Outcome::Then",))
        self.check_rejected_replacements(
            shell, "local coverage includes speculative rows",
            "&& snapshot.covers_overlay_sections(key)",
            ("&& true",))

    def test_a_decided_write_applies_only_after_its_index_reads_are_prefetched(self):
        shell = "index-prefetch"
        original = "state.apply_prefetched(buffers, frame.version.0, transaction).await?;"
        self.check_rejected_replacements(
            shell, "an exact read folds a transaction after prefetching its index reads at the head it applies to (SHARD-v2 ix-interface 2)",
            original, ("state.apply(frame.version.0, transaction)?;", "let _ = (buffers, transaction);"))
        self.check_rejected_replacements(
            shell, "an exact read folds a cross-shard share after prefetching its index reads",
            "state.apply_prefetched(buffers, v, record).await?;", ("state.apply(v, record)?;", "let _ = record;"))
        self.check_forbidden_replacements(
            shell, "no exact read applies a decided write without its index reads", original,
            ("state.apply(frame.version.0, transaction)?;",))
        self.check_rejected_replacements(
            shell, "an adopted tail's frames each apply after prefetching their index reads at the head the frame applies to",
            "self.transactions.apply_prefetched(&self.buffers, at.0, TransactionRecord::Tx(retained)).await?;",
            ("self.transactions.apply(at.0, TransactionRecord::Tx(retained))?;", "let _ = retained;"))
        self.check_forbidden_replacements(
            shell, "no adopted frame applies without its index reads",
            "self.transactions.apply_prefetched(&self.buffers, at.0, TransactionRecord::Tx(retained)).await?;",
            ("self.transactions.apply(at.0, TransactionRecord::Tx(retained))?;",))
        self.check_rejected_replacements(
            shell, "a decided write applies only after its index reads are prefetched",
            "self.prefetch_index_reads(buffers, &record).await?;\n        self.apply(position, record)",
            ("self.apply(position, record)",
             "let applied = self.apply(position, record);\n        self.prefetch_index_reads(buffers, &record).await?;\n        applied"))
        self.check_forbidden_replacements(
            shell, "no shard writer folds a decided write without its index reads",
            "self.pipeline.durable_mut().apply_prefetched(&self.buffers, v.0, share).await.map(drop)",
            ("self.pipeline.durable_mut().apply(v.0, share).map(drop)",))

    def test_a_place_range_boundary_is_always_prefix_aligned(self):
        shell = "place-aligned"
        aligned = "a place is never split: a Place range boundary is the whole four-byte prefix the record names (SHARD-v2 ix-interface 5)"
        whole = "a Place range is read whole from its four big-endian bytes"
        masked = "no Place range boundary is masked, shifted or truncated below a whole prefix"
        original = "PlacedRange::Prefixes { start, end } => (start, end.map_or(TOP, u64::from)),"
        self.check_rejected_replacements(shell, aligned, original, (
            "PlacedRange::Prefixes { start, end } => (start & !0xff, end.map_or(TOP, u64::from)),",
            "PlacedRange::Prefixes { start, end } => (start, end.map_or(TOP, |end| u64::from(end) >> 8 << 8)),"))
        self.check_rejected_replacements(
            shell, whole, "start: u32::from_be_bytes(*start),",
            ("start: u32::from_be_bytes(*start) >> 8,", "start: u32::from(start[0]),"))
        self.check_forbidden_replacements(
            shell, masked, "            carve(&mut next, start, end);",
            ("            let start = start & !0xff;\n            carve(&mut next, start, end);",
             "            let end = end >> 8;\n            carve(&mut next, start, end);",
             "            let start = u32::try_from(end as u16).unwrap_or(start);\n            carve(&mut next, start, end);"))

    def test_a_shard_s_writer_seat_is_recorded_in_the_same_record_as_its_place(self):
        shell = "shard-seat"
        for law, original, replacement in (
            ("a Place's seat is recorded by the fold of the Place, in the same record as its ranges and epoch",
             "                if let Some(seat) = seat {\n                    next.seat(*shard, seat)?;\n                }\n", ""),
            ("a seat names a node and a placed shard other than home",
             "if shard == ShardId::HOME || node.is_empty() || !self.epochs.contains_key(&shard.0) {",
             "if node.is_empty() {"),
            ("a split seats the receiver's writer in the Place that gives it its ranges",
             "home.place_seated(places.clone(), receiver, epoch, seat.to_owned())", "home.place(places.clone(), receiver, epoch)"),
            ("a failover seats the successor's node in the Place that bumps the epoch",
             "home.fence(shard, node.clone())", "home.fence(shard, None)"),
            ("a seated Place is the one record that carries the seat",
             "self.place_record(places, shard, epoch, Some(seat), true).await", "self.place_record(places, shard, epoch, None, true).await"),
            ("a split that runs here seats its receiver on this node in its Place",
             "split_seated(&self.home, giving, receiver, places.clone(), self.node.clone())",
             "split_seated(&self.home, giving, receiver, places.clone(), None)"),
            ("a split to another node is home's side of the receiver's birth, then the seating Place",
             "prepare_own(&self.home, receiver, self.own.as_ref(), self.database).await?;\n",
             ""),
            ("a node starts exactly the shards placement seats on it: a wake skips the ones seated elsewhere",
             "if sharded.runs_elsewhere(&placement, shard) {\n                continue;\n            }\n", ""),
            ("an unseated shard starts on no production node, only in process where no node is named",
             "(Some(_), None) => false,", "(Some(_), None) => true,"),
            ("a wake seats every unseated shard on its own node before it starts any",
             "let placement = sharded.seat_unseated().await?;", "let placement = home.placement();"),
            ("a merge of a shard seated on another node is driven from home, not folded in process",
             "if self.sharded_or_refuse()?.seated_elsewhere(shard) {\n            return self.merge_shard_remote(shard).await;\n        }\n", ""),
            ("a merge driven from home runs the one remote merge over home's log and writer",
             "merge_remote(&home, log.as_ref(), home_writer, own.as_ref()", "merge_own_remote(&home, log.as_ref(), home_writer, own.as_ref()"),
            ("seating an unseated shard moves nothing: its own places and epoch with the seat, once",
             "if placement.seat_of(shard).is_some() {\n                return Ok(());\n            }\n", ""),
            ("the seating Place carries the node",
             "Some(node.to_owned()), true)", "None, true)"),
            ("production starts the shards through the one constructor, from the count placement names",
             "self.database.start_shards_with(shards).await?;", "self.database.start_shards().await?;"),
            ("N = 1 starts nothing: no count above one, no runtime",
             ".filter(|count| count.get() > 1)", ".filter(|count| count.get() > 0)"),
            ("start_shards_with sets the count and calls the one start_shards",
             "self.options.shards = shards;\n        self.start_shards().await", "self.start_shards().await"),
        ):
            self.check_rejected_replacements(shell, law, original, (replacement,))
        self.check_forbidden_replacements(
            shell, "split and merge are operator-only: the client-facing cell.v1 carries neither",
            "  rpc UnbindSource(UnbindSourceRequest) returns (UnbindSourceReply);",
            ("  rpc UnbindSource(UnbindSourceRequest) returns (UnbindSourceReply);\n  rpc SplitShard(SplitShardRequest) returns (SplitShardReply);",
             "  rpc UnbindSource(UnbindSourceRequest) returns (UnbindSourceReply);\n  rpc Merge(MergeRequest) returns (MergeReply);"))

    def test_the_writer_opens_the_shard_front_eagerly_and_closes_it_with_its_runtime(self):
        shell = "shard-remote-run"
        for law, original, replacement in (
            ("a wake with a shard seated on another node opens the front before the runtime serves",
             "        sharded.serve_seated_elsewhere();\n", ""),
            ("a split that seats a shard on another node opens the front",
             "        self.publish().await?;\n        self.serve_seated_elsewhere();\n", "        self.publish().await?;\n"),
            ("the front opens only while placement seats a shard on another node, and once",
             "if self.front.is_none() && self.any_seated_elsewhere() {", "if self.front.is_none() {"),
            ("the writer's runtime closes the front it opened when it parks or drops",
             "fn drop(&mut self) { self.serving.close(self.database); }", "fn drop(&mut self) {}"),
            ("ShardFront::open has a caller: the writer's ShardServing hook",
             "ShardFront::open(self, DatabaseId::from_uuid(database), endpoint);", "let _ = (database, endpoint);"),
            ("a parked home is woken through the node's wake path on the first dial",
             "agent.residency().wake(db_id, rtdb_cell::agent::residency::WakeKind::Demand).await?",
             "rtdb_cell::peer::Verdict::Gone"),
            ("the opener's writers open and close the node's shard front",
             "ports.shard_serving = Some(Arc::clone(front) as Arc<dyn rtdb_writer::shard::ShardServing>)", "ports.shard_serving = None"),
            ("the front's wake path is the node's agent",
             "front.attach_wake(Arc::new(crate::shard_front::AgentWake(Arc::downgrade(&agent))));", ""),
            ("a writer opened by the node carries the node's front",
             "serving: self.ports.shard_serving.clone(),", "serving: None,"),
        ):
            self.check_rejected_replacements(shell, law, original, (replacement,))
        self.check_forbidden_replacements(
            shell, "a front is never opened lazily or without a writer: the lease is the one opener",
            "impl Drop for FrontLease {",
            ("pub fn open_front() {}\nimpl Drop for FrontLease {", "static LAZY: std::sync::OnceLock<()> = std::sync::OnceLock::new();\nimpl Drop for FrontLease {"))

    def test_a_node_starts_the_shards_seated_on_it_through_one_reconciler(self):
        shell = "shard-remote-run"
        for law, original, replacement in (
            ("a seated node starts exactly the shards placement seats on it by the one start rule",
             ".filter(|shard| starts_on(Some(node), placement.seat_of(*shard)))", ".filter(|_| true)"),
            ("N = 1 starts nothing remote: home and a shard with no places are never assigned",
             ".filter(|shard| *shard != ShardId::HOME && !placement.ranges_of(*shard).is_empty())", ".filter(|_| true)"),
            ("the reconciler starts a shard only through the host's one start",
             "self.host.start(database, shard, seat).await", "Err(gone())"),
            ("a node that is not the shard's seat stops it by dropping it, relying on the new seat's fence and no message",
             "running.remove(&(database, shard));", "let _ = shard;"),
            ("a seated writer takes its database over, which fences the writer that ran before, before it replays",
             "let log = databases.take_over(seat.database).await?;", "let log = databases.reader(seat.database).await?;"),
            ("a seated writer registers with home before it asks a grant",
             "OwnLogPort::over(shard, Arc::clone(&home), databases, seat.database, log).await?",
             "OwnLogPort::new(shard, Arc::clone(&home), databases, seat.database, log)"),
            ("a seated writer starts only under the epoch placement holds",
             "if home_head.meta.shard_placement().epoch(shard) != Some(seat.epoch) {", "if false {"),
            ("every pass settles the router witnesses each running writer owes",
             "self.host.settle(database, *shard, writer).await", "Ok::<(), Anomaly>(())"),
        ):
            self.check_rejected_replacements(shell, law, original, (replacement,))
        self.check_forbidden_replacements(
            shell, "the seated side starts no home runtime and has no second start path",
            "pub struct ShardNode {",
            ("fn second_path(core: &mut crate::multi::WriterCore) { let _ = core.start_shards_with(std::num::NonZeroU32::MIN); }\npub struct ShardNode {",))
        self.check_forbidden_replacements(
            shell, "the seated side decides on no clock",
            "pub struct ShardNode {",
            ("fn late() { let _ = std::time::Instant::now(); }\npub struct ShardNode {",))

    def test_a_seated_node_reports_its_router_witnesses_and_starts_through_one_path(self):
        shell = "shard-remote-run"
        for law, original, replacement in (
            ("report_owed_shard_routers has a caller: a seated node reports the witnesses it owes on every pass",
             "crate::due_runner::node_executor::report_owed_shard_routers(&opener, writer, own, Db(database)).await", "Ok(())"),
            ("a seated node starts its shard's writer through the one start",
             "start_seated(&factory, self.dial.home_of(database, shard), databases as Arc<dyn ShardDatabases>, &view, shard, seat).await",
             "Err(rtdb_writer::shard::Assigned::none())"),
            ("one pass reads placement and then reconciles what runs to it",
             "self.shards.reconcile(database, &placement).await", "Ok(Default::default())"),
            ("a nudge is only a hint: it enters the roll and wakes the loop",
             "self.roll.lock().unwrap_or_else(|error| error.into_inner()).insert(database);\n        self.nudged.notify_one();",
             "self.nudged.notify_one();"),
            ("a journal hint discovers a database only after placement corroborates it",
             "corroborated |= hint.matches_placement(&placement);", "corroborated = true;"),
            ("the placement wake is armed before the observed head is read",
             "let mut applied = home.watch_applied().await;\n        let placement = home.current_head().await?.shard_placement().clone();",
             "let placement = home.current_head().await?.shard_placement().clone();\n        let mut applied = home.watch_applied().await;"),
            ("the reconciler wakes on changes in hints and placement",
             "_ = hints.changed() => {}", "_ = futures::future::pending::<()>() => {}"),
            ("a node that serves remote shards runs the one reconciler of its seated shards",
             "NodeShards::new(settings.identity.node().to_string(), host, followers)", "NodeShards::none()"),
            ("a node whose shards run in process follows and reconciles none",
             "shard_front.as_ref().map(|_| rtdb_cell::shard_node::SeatedFollowers::new", "Some(()).map(|_| rtdb_cell::shard_node::SeatedFollowers::new"),
            ("a shard writer re-resolves the node that writes its database at every dial and wakes none",
             "agent.mover().home_route(self.db_id)", "agent.mover().adapter_writer(self.db_id)"),
        ):
            self.check_rejected_replacements(shell, law, original, (replacement,))
        self.check_forbidden_replacements(
            shell, "the cell starts no shard writer of its own: only the writer's start_seated does",
            "pub struct NodeShards {",
            ("fn second_path() { let _ = rtdb_writer::shard::ShardWriter::new; }\npub struct NodeShards {",))

    def test_a_desk_seat_act_records_intent_before_committing_placement(self):
        self.check_rejected_replacements(
            "shard-remote-run", "the desk placement port commits only after its exact seat hint is durable",
            "self.record_seat_hint(pool, hint).await?;\n        commit(hint).await",
            ("let placed = commit(hint).await?;\n        self.record_seat_hint(pool, hint).await?;\n        Ok(placed)",
             "let _ = self.record_seat_hint(pool, hint).await;\n        commit(hint).await"))

    def test_a_remote_seat_act_records_its_intent_before_its_place_and_a_stale_hint_is_moved(self):
        shell = "shard-remote-run"
        self.check_rejected_replacements(
            shell, "a remote split records the seat intent before its Place and stops if the append fails",
            "seating.record(receiver, named, seat, epoch).await?;\n    }\n    let Bound { through, .. } = home.place_seated(places.clone(), receiver, epoch, seat.to_owned()).await?;",
            ("let Bound { through, .. } = home.place_seated(places.clone(), receiver, epoch, seat.to_owned()).await?;\n    if let Some(seating) = seating {\n        seating.record(receiver, named, seat, epoch).await?;\n    }",
             "let _ = seating.record(receiver, named, seat, epoch).await;\n    }\n    let Bound { through, .. } = home.place_seated(places.clone(), receiver, epoch, seat.to_owned()).await?;"))
        self.check_rejected_replacements(
            shell, "a remote failover records the successor's seat intent under the next epoch before the takeover and fence",
            "seating.record(shard, placement.ranges_of(shard), successor, next).await?;\n    }\n    let log = databases.take_over(database).await?;",
            ("let log = databases.take_over(database).await?;\n    if let (Some(seating), Some(successor)) = (seating, node.as_deref()) {\n        seating.record(shard, placement.ranges_of(shard), successor, next).await?;\n    }",))
        for law, path, original, replacement in (
            ("a split to another node goes through the seat journal when the node has one",
             "rust/crates/writer/src/multi/shard/sharded.rs", "places, node, seating).await?", "places, node, None).await?"),
            ("a writer opened by the node carries the node's seat journal",
             "rust/crates/writer/src/opener.rs", "seat_intents: self.ports.seat_intents.clone()", "seat_intents: None"),
            ("the node's writers record remote seat intents in the pool's private journal",
             "rust/crates/host/src/process.rs", "ports.seat_intents = Some(rtdb_cell::shard_node::PoolSeatIntents::new(", "ports.seat_intents = Some(rtdb_cell::shard_node::NoIntents::new("),
            ("a node forwarded a request by hint answers Moved with placement unless placement and its running writer both hold the hinted seat",
             "rust/crates/cell/src/shard_node.rs", "SeatReply::Answered(()) if running => SeatReply::Answered(()),", "SeatReply::Answered(()) => SeatReply::Answered(()),"),
            ("the seat journal records the exact intent through the pool's route journal",
             "rust/crates/cell/src/shard_node.rs", "self.routes.record_seat_hint(&self.pool, &hint).await", "Ok(())"),
        ):
            self.check_rejected_replacements(shell, law, original, (replacement,))

    def test_a_seat_redirect_uses_authoritative_placement(self):
        shell = "shard-remote-run"
        self.check_rejected_replacements(
            shell, "the receiving seat checks the anchor owner node and epoch before admitting",
            "owner.epoch == Some(self.seat_epoch) && placement.is_seated(self.shard, node.as_str())",
            ("placement.is_seated(self.shard, node.as_str())", "owner.epoch == Some(self.seat_epoch)"))
        self.check_rejected_replacements(
            shell, "the edge redirects from an explicit Moved using its placement",
            "let owner = placement.owner(place);\n        let destination",
            ("let owner = ShardPlacement::default().owner(place);\n        let destination",))

    def test_forwarded_seat_requests_cannot_bypass_admission_or_the_authenticated_dial(self):
        shell = "shard-remote-run"
        self.check_rejected_replacements(
            shell, "the forwarded operation must pass seated admission before obtaining its writer",
            "match self.admit_forwarded(database, seat, place).await? {",
            ("match SeatReply::Answered(()) {",))
        self.check_rejected_replacements(
            shell, "the forwarded operation must pass seated admission before obtaining its writer",
            "SeatReply::Moved { placement } => return Ok(SeatReply::Moved { placement }),",
            ("SeatReply::Moved { .. } => {},",))
        self.check_rejected_replacements(
            shell, "request-aware ingress uses the seat router and the authenticated dial",
            "self.dialer.forward_seat(&member, database, seat, place, request,",
            ("self.dialer.forward_without_authentication(&member, database, seat, place, request,",))

    def test_a_seated_start_adopts_its_place_before_it_serves_and_adopt_over_has_a_production_caller(self):
        shell = "seated-adopt"
        adopt = "adopt_received(&received, &mut writer, &frames, listed.as_ref(), frontier).await?;"
        self.check_rejected_replacements(
            shell, "a seated start adopts the Place its shard was seated by before it replays the rest and before it hands the writer to its task, so no moved place is served before its Adopted (SHARD-v2 §2, R4)",
            adopt, ("", "let _ = frames.len();"))
        self.check_forbidden_replacements(
            shell, "a seated writer is handed to its task only after its adoption: no spawn precedes adopt_received in start_seated (SHARD-v2 §2, R4)",
            "    " + adopt + "\n",
            ("    let early = RunningShard::spawn(writer, home, seat.database);\n    " + adopt + "\n",))
        self.check_rejected_replacements(
            shell, "adopt_over has a production caller: the receiving node runs it over the giver's database and head with the node's flush (SHARD-v2 §2, R4)",
            "&handoff, writer, frontier, received.unpublished,\n        Some(received.flush),",
            ("&handoff, writer, frontier, received.unpublished,\n        None,",
             "&handoff, &mut other, frontier, received.unpublished,\n        Some(received.flush),"))
        self.check_rejected_replacements(
            shell, "an adoption done is recognised from the shard's own stream, never from what one process folded, so a restart adopts once (SHARD-v2 §2)",
            "if frames.iter().any(|frame| matches!(&frame.record, Record::Shard(ShardRecord::Adopted { .. }))) {",
            ("if false {", "if frames.is_empty() {"))
        self.check_forbidden_replacements(
            shell, "no adoption path is unpublishable: a node holds a real flush, so no NoFlush stand-in and no adoption-unpublishable code remain (SHARD-v2 R4, ix-guard R28)",
            "const LISTED_ATTEMPTS: usize = 40;",
            ("const LISTED_ATTEMPTS: usize = 40;\nstruct NoFlush;",
             "const LISTED_ATTEMPTS: usize = 40;\nconst X: &str = \"rtdb.shard/adoption-unpublishable\";"))
        self.check_rejected_replacements(
            shell, "the giver's head is read as remote peer reads do, through DatabaseHeads over home's followed head (SHARD-v2 §4 X2, R4)",
            "inner: DatabaseHeads::new(", ("inner: Bespoke::new(",))
        self.check_rejected_replacements(
            shell, "the Place a shard was seated by is read from durable records, the shard's first epoch, never from a process's fold alone (SHARD-v2 §2, R4)",
            "let epoch = 1;\n    let Some(placed) = places_to(placement, home_log, receiver, epoch, Version(0))",
            ("let epoch = 1;\n    let Some(placed) = places_to(placement, home_log, receiver, 2, Version(0))",))

    def test_a_seated_shard_trims_its_own_log_below_a_listed_root_through_the_journalled_drop(self):
        shell = "seated-trim"
        listed = "a seated node trims its shard's own log only below a root home's root of roots lists, held with the seat epoch it was published at, and only as that seat (SHARD-v2 R1, R4)"
        self.check_rejected_replacements(
            shell, listed, "let Some(root) = listed.at(writer.epoch()) else { return };",
            ("let Some(root) = listed.at(0) else { return };", "let root = listed.last_root();",
             "let Some(root) = writer.last_root() else { return };"))
        self.check_rejected_replacements(
            shell, "the listed root is recorded only by the flush that saw home list it, and is read back only for the seat's own epoch (SHARD-v2 R1, R4)",
            ".filter(|(held, _)| *held == epoch)",
            (".filter(|(_, _)| true)", ".filter(|(held, _)| *held != epoch)"))
        self.check_rejected_replacements(
            shell, "a seated trim takes home's trim floors: a pinned reader, the Stream and the last trim, through the one shared function (SHARD-v2 R1, ix-interface 2)",
            "if !trim_due(&root, Version(self.since), last, writer.reader().pinned() || leased, open) {",
            ("if !trim_due(&root, Version(self.since), last, false, open) {", "if !trim_due(&root, Version(0), last, writer.reader().pinned() || leased, open) {",
             "if !trim_due(&root, Version(self.since), None, writer.reader().pinned() || leased, open) {",
             "if !trim_due(&root, Version(self.since), last, writer.reader().pinned() || leased, None) {"))
        self.check_rejected_replacements(
            shell, "a seated trim takes the X9 bound from home, and trims nothing when home does not answer (SHARD-v2 §4 X9)",
            "let open = match home.xact_floor(writer.shard()).await {",
            ("let open = match Ok::<_, Anomaly>(None) {",))
        self.check_rejected_replacements(
            shell, "a seated trim drops through the database's trim, which drops every segment through the drop-intent journal (SHARD-v2 R1)",
            "match self.databases.trim(self.database, &root).await {\n            Ok(()) => *self.trimmed",
            ("match Ok::<(), Anomaly>(()) {\n            Ok(()) => *self.trimmed",))
        self.check_rejected_replacements(
            shell, "a shard database's trim drops each covered segment through drop_journalled_segment, so the settled extents tile the log and the collection evidence advances (SHARD-v2 R1)",
            "super::super::cut_evidence::drop_journalled_segment(store, log, &segment, end, covering).await\n        }).await.map_err",
            ("log.maintenance.drop_segment(&segment, covering).await.map_err(|error| DropCoveredError::Log(segment_log_error(log_error(error))))\n        }).await.map_err", "}).await.map_err"))

    def test_a_seated_shard_publishes_its_root_and_takes_its_givers_base_by_reference(self):
        shell = "seated-root"
        stale = "home accepts a published shard root only from the seated writer at the current seat epoch, and refuses any other stale (SHARD-v2 R4, V9)"
        self.check_rejected_replacements(
            shell, stale, "placement.epoch(shard) != Some(epoch) || placement.seat_of(shard).is_none() {",
            ("placement.epoch(shard) != Some(epoch + 1) || placement.seat_of(shard).is_none() {",
             "placement.seat_of(shard).is_none() {", "placement.epoch(shard) != Some(epoch) {"))
        self.check_rejected_replacements(
            shell, "a published root is keyed and monotone: only a root newer than the one held is recorded, so a repeat after a lost reply changes nothing (SHARD-v2 R4)",
            "(held.frontier, held.through) < key);", ("(held.frontier, held.through) != key);", "true);"))
        self.check_rejected_replacements(
            shell, "a published root is listed only once home's root of roots, durable, lists a root at least as new (SHARD-v2 R4)",
            "is_some_and(|listed| *listed >= key);", ("is_some_and(|listed| true);", "is_some_and(|listed| *listed <= key);"))
        self.check_rejected_replacements(
            shell, "only the writer of a shard publishes its root over the shard port (SHARD-v2 R4)",
            "q: pb::PublishShardRootRequest) -> Result<pb::PublishShardRootReply> {\n    role.owns(q.shard)?;",
            ("q: pb::PublishShardRootRequest) -> Result<pb::PublishShardRootReply> {\n",))
        self.check_forbidden_replacements(
            shell, "a follower may not publish a shard root (SHARD-v2 R4)",
            "    CUT_TIME,\n];", ("    CUT_TIME, PUBLISH_SHARD_ROOT,\n];",))
        seated = "a seated node's flush publishes the flushed root to home through PublishShardRoot at the shard's seat epoch and returns only once home lists it, so the receiver's files are reachable through its own listed root and it is a member of the erase plan (SHARD-v2 R4, R5c; reachability: ObjectRef life edges 252085a0ab; erasure: 0896b8cc5f)"
        self.check_rejected_replacements(
            shell, seated, "if self.home.publish_shard_root(self.shard, self.epoch, root.clone()).await? {",
            ("if self.home.publish_shard_root(self.shard, self.epoch + 1, root.clone()).await? {", "if true {",
             "if self.home.publish_shard_root(self.shard, self.epoch, root.clone()).await.is_ok() {"))
        base = "a seated start builds its base from its giver's flushed image by reference when no root of its own is listed, from the same durable inputs at every start (SHARD-v1 §9 step 6, SHARD-v2 §2)"
        self.check_rejected_replacements(
            shell, base, "let handoff = if listed.is_none() {", ("let handoff = if true {",))
        self.check_rejected_replacements(
            shell, base, "Some(handoff) => adopted_base(&home_head, handoff, shard).await?,", ("Some(_) => None,",))
        self.check_rejected_replacements(
            shell, "the seated receiver is built over the base: its durable state is the giver's image under its own catalog id, never a blank catalog while a base exists (SHARD-v2 §2)",
            "durable = TransactState::new(base.clone(), Arc::clone(&factory.memory));", ("let _ = &base;",))
        self.check_rejected_replacements(
            shell, "the base is the giver's listed root, or home's flushed image where home gives, taken over through the one split-receiver base the in-process split builds (SHARD-v1 §9 step 6)",
            "split_receiver_base(&image, shard_catalog_id(", ("split_blank_base(&image, shard_catalog_id(",))
        self.check_rejected_replacements(
            shell, "a receiver that took a base lists a root of its own before its Adopted, and a start that found the Adopted publishes it at once (SHARD-v2 R4, ix-guard R28)",
            "if writer.take_unrooted_base() {", ("if false {",))
        self.check_rejected_replacements(
            shell, "a receiver that took a base lists a root of its own before its Adopted, and a start that found the Adopted publishes it at once (SHARD-v2 R4, ix-guard R28)",
            "    if base.is_some() {\n        writer.adopt_base();\n    }", ("    if base.is_some() {\n    }",))
        self.check_forbidden_replacements(
            shell, "a seated adoption takes its base by reference: no file of the giver is copied (SHARD-v1 §9 step 6)",
            "const LISTED_ATTEMPTS: usize = 40;", ("const LISTED_ATTEMPTS: usize = 40;\nfn x() { copy_files(); }",))
        self.check_rejected_replacements(
            shell, "the root published before the Adopted is due for a carry and for an unlisted base (SHARD-v2 R4, ix-guard R28)",
            "let due = carried || self.unrooted_base;", ("let due = carried;",))
        self.check_rejected_replacements(
            shell, "the receiver's base takes over the giver's files by reference under the receiver's catalog id, with no copy and no listed shard roots (SHARD-v1 §9 step 6; reachability through the receiver's own root, SHARD-v2 R4)",
            "base.catalog().with_catalog_id(catalog).with_places(Some(places))?.with_shard_roots(Vec::new())?",
            ("base.catalog().with_places(Some(places))?.with_shard_roots(Vec::new())?",
             "base.catalog().with_catalog_id(catalog).with_places(Some(places))?"))
        self.check_rejected_replacements(
            shell, "the in-process split builds its receiver's base through the same function the seated adoption does (SHARD-v1 §9 step 6)",
            "super::topology::split_receiver_base(&base,", ("super::topology::own_receiver_base(&base,",))
        listed = "home's root of roots lists every root a shard seated elsewhere published, and records them listed once it is durable (SHARD-v2 R4)"
        self.check_rejected_replacements(
            shell, listed, "let roots = self.roots();", ("let roots = self.roots.values().cloned().collect::<Vec<_>>();",))
        self.check_rejected_replacements(
            shell, listed, "        self.home.roots_listed(&roots);\n", ("",))
        self.check_rejected_replacements(
            shell, "the roots home lists include those published by shards seated elsewhere (SHARD-v2 R4)",
            ".chain(self.home.published_roots())", (".chain(std::iter::empty())",))
        self.check_rejected_replacements(
            shell, "a flush is due while a published root is not listed yet (SHARD-v2 R4)",
            "!self.must_flush().is_empty() || self.home.roots_unlisted()", ("!self.must_flush().is_empty()",))

    def test_only_the_fence_places_without_waiting_on_home_s_slot(self):
        shell = "fence-place"
        only = "only the fence places without waiting on home's slot: a place_record outside fn fence passes false"
        self.check_forbidden_replacements(
            shell, only,
            "self.place_record(places, shard, epoch, None, true)",
            ("self.place_record(places, shard, epoch, None, false)",))
        self.check_forbidden_replacements(
            shell, only,
            "        self.admit_shard_schemas().await?;\n        self.begin_waiting",
            ("        self.admit_shard_schemas().await?;\n        self.place_record(Vec::new(), shard, epoch, None, false).await?;\n        self.begin_waiting",))
        self.check_forbidden_replacements(
            shell, "place_record's wait flag is the literal true or false",
            "self.place_record(places, shard, epoch, None, true)",
            ("self.place_record(places, shard, epoch, None, after_slot)",))
        self.check_rejected_replacements(
            shell, "the fence places without waiting on home's open slot",
            "self.place_record(places, shard, next, seat, false)",
            ("self.place_record(places, shard, next, seat, true)",))
        self.check_rejected_replacements(
            shell, "a placement waits on home's open slot",
            "self.place_record(places, shard, epoch, None, true)",
            ("self.place_record(places, shard, epoch, None, false)",))

    def test_a_handoff_moves_each_receipt_with_its_anchor_place(self):
        shell = "receipt-handoff"
        retain = ("retaining_places marks the receipt elsewhere iff the applying shard does not own the anchor, "
                  "keeping an earlier mark")
        for law, original, replacement in (
            (retain, "let receipt_elsewhere = self.receipt_elsewhere || !owns(self.anchor());",
             "let receipt_elsewhere = self.receipt_elsewhere;"),
            (retain, "let receipt_elsewhere = self.receipt_elsewhere || !owns(self.anchor());",
             "let receipt_elsewhere = self.receipt_elsewhere || owns(self.anchor());"),
            (retain, "let receipt_elsewhere = self.receipt_elsewhere || !owns(self.anchor());",
             "let receipt_elsewhere = !owns(self.anchor());"),
            ("the receipt flag is not encoded, so every record a log holds decodes it clear",
             "adapter_frame: message.adapter_frame,\n            receipt_elsewhere: false,",
             "adapter_frame: message.adapter_frame,\n            receipt_elsewhere: message.metadata.is_some(),"),
            ("publish stages the receipt row only where the receipt is not elsewhere",
             "let row = if tx.receipt_elsewhere() { None }", "let row = if false { None }"),
            ("a later mark never clears an earlier one",
             "self.receipt_elsewhere = self.receipt_elsewhere || elsewhere;", "self.receipt_elsewhere = elsewhere;"),
            ("a replay of an Adopted tail restricts each transaction to the places home owns by the placement at the fold",
             "self.transactions.apply_prefetched(&self.buffers, at.0, TransactionRecord::Tx(retained)).await?;", "self.transactions.apply_prefetched(&self.buffers, at.0, TransactionRecord::Tx(tx)).await?;"),
            ("a live receiver restricts each adopted transaction to the places it owns by the placement at the fold",
             "|place: Place| placement.owner(place).shard == own", "|_: Place| true"),
        ):
            self.check_rejected_replacements(shell, law, original, (replacement,))
        self.check_forbidden_replacements(
            shell, "a record message that carries the receipt flag",
            "  optional bytes adapter_frame = 9;\n",
            ("  optional bytes adapter_frame = 9;\n  optional bool receipt_elsewhere = 10;\n",))
        self.check_forbidden_replacements(
            shell, "a constructor that sets the receipt flag",
            "request: Some(canonical_request), adapter_frame: None, receipt_elsewhere: false,",
            ("request: Some(canonical_request), adapter_frame: None, receipt_elsewhere: true,",))

    def test_a_read_across_shards_serves_each_owned_row_once(self):
        shell = "shard-shares"
        of_table = "a partition reads a Home table only where its share holds home, and a placed table only in its range"
        gaps = "home's placed shares are the gaps the other shards' sorted ranges leave, then the Home share"
        for law, original, replacement in (
            (of_table, "Self::Shard { home, .. } if class.is_home() => home.then_some(None),",
             "Self::Shard { .. } if class.is_home() => Some(None),"),
            (gaps, "for (start, end, _) in ranges {", "for (start, end, _) in ranges.rev() {"),
            (gaps, "gaps.push(Self::prefixes(next, start));", "gaps.push(Self::prefixes(next, end));"),
            ("the other shards' ranges are every prefix range of a shard other than home",
             "let mut ranges = placement.prefix_ranges_at(cut)?.peekable();",
             "let mut ranges = placement.prefix_ranges_at(cut)?.take(1).peekable();"),
            ("a shard other than home is read as one share per prefix range it owns",
             "ranges.filter(|(_, _, owner)| *owner == shard)",
             "ranges.filter(|(_, _, owner)| *owner != shard)"),
            ("a prefix share runs from its first prefix's lowest iid to its last prefix's highest",
             "iid(end - 1, 0xff)", "iid(end - 1, 0)"),
            ("home alone is read whole", "if ranges.peek().is_none() {", "if true {"),
            ("a sharded capture reads each shard as one partition per share, each a clone of the shard's read",
             "Partition::new(read.clone(), share)", "Partition::new(read.clone(), PartitionShare::Whole)"),
            ("a shared capture caps each partition at the read's cap and its own head",
             "cap_time.min(head.system_time)", "head.system_time"),
            ("a snapshot keeps each partition's share from its capture",
             "let partitions = capture.partitions().iter().cloned().collect();",
             "let partitions = capture.partitions().iter().map(|part| Partition::whole(part.read().clone())).collect();"),
            ("a narrowed snapshot keeps its partition's share",
             "partitions: vec![self.partitions[index].clone()]",
             "partitions: vec![Partition::whole(self.partitions[index].read().clone())]"),
            ("a read is shared iff some partition serves less than every row",
             "self.partitions.iter().any(|part| *part.share() != PartitionShare::Whole)",
             "self.partitions.len() > 1"),
            ("a partition whose share reads none of the table is skipped, and every other keeps its confinement",
             "let Some(confined) = partition.share().of_table(snapshot.placement(&scan.table.name.table)) else { continue };",
             "let confined = partition.share().of_table(snapshot.placement(&scan.table.name.table)).flatten();"),
            ("a statement cap lowers each partition to the cap, and a shared one also to its own head",
             "if shared { next.min(head.system_time) } else { next }", "if shared { head.system_time } else { next }"),
            ("a shared read takes no index acceleration", "&& !database.is_shared() && !restricted;", "&& !restricted;"),
            ("an unaccelerated scan has no fragmenter",
             "accelerate.then(|| execution.context.catalog.fragmenter.clone()).flatten();",
             "execution.context.catalog.fragmenter.clone();"),
            ("the primary path confines the partition read to its share",
             "canonical_entity_iids)?;\n            read.confined = confined;", "canonical_entity_iids)?;"),
            ("only a database of one partition splits into fragments",
             "database_partitions.len() == 1 &&", "database_partitions.len() >= 1 &&"),
            ("a confined scan admits only pages meeting its range", "upper < first || last < lower", "false"),
            ("a confined scan clamps its task's rows to its range",
             "(task.range.lower.max(first), task.range.upper.min(last))", "(task.range.lower, task.range.upper)"),
        ):
            self.check_rejected_replacements(shell, law, original, (replacement,))

    def test_a_replay_follows_an_adopted_reference_restricted_to_the_moved_places(self):
        shell = "adopted-replay"
        law1 = 'a replay of an Adopted skips a frame the opened root or the moving cut already holds'
        law2 = "a replay of an Adopted restricts each frame to home's own places by the placement map at the fold"
        law3 = "a merge's Adopted drops the giver's entry from the root of roots and keeps every other"
        law4 = "a merge re-admits the root the root of roots lists under the giver and the digest, refused otherwise, at the Adopted's version"
        law5 = 'the Adopted arm folds only on a multiplexed log and only above the opened root'
        law7 = "a version is rooted iff it is at or below the opened root's frontier"
        law10 = "retaining_places keeps the transaction's metadata and every placement class"
        law11 = 'retaining_places keeps a group-count effect iff Home is owned'
        law12 = "retaining_places keeps a put iff its row's place is owned"
        law13 = "retaining_places keeps a delete or erase iff its row's place is owned"
        law14 = "a Place effect declares its table's class for the effects after it"
        law15 = "a table's class is the one declared earlier in the transaction, else the head's"
        law16 = "a home table's row lies at Home, a placed table's at its iid prefix"
        law17 = "adopt takes the giver's frames above its root through the Place, and drops what the receiver's head holds"
        law18 = "apply_tail restricts to the moved places or those the receiver's placement map gives it"
        law19 = "a shard root's head opens its cut at the root's frontier"
        law20 = "the merge's re-admission runs only for an unrooted Adopted of home's log of a database of shards"
        for law, original, replacement in (
            (law1, 'if self.rooted(held) || at.0 <= self.transactions.head().cut().basis.position() {',
             'if at.0 <= self.transactions.head().cut().basis.position() {'),
            (law1, 'if self.rooted(held) || at.0 <= self.transactions.head().cut().basis.position() {',
             'if self.rooted(held) {'),
            (law2, '|at| placement.owner(at).shard == ShardId::HOME',
             '|_at| true'),
            (law2, 'tx.retaining_places_and_routers(&head, |at| placement.owner(at).shard == ShardId::HOME, crate::typed::placer::declared_place)?',
             'tx.retaining_places(&head, |at| placement.owner(at).shard == ShardId::HOME)?'),
            (law2, 'ShardId::HOME, crate::typed::placer::declared_place)?', 'ShardId::HOME, |_, _, _| Place::At([1; 4]))?'),
            ("home's cut time covers every adopted frame", 'self.transactions.apply_prefetched(&self.buffers, at.0, TransactionRecord::Tx(retained)).await?;',
             'let _ = retained;'),
            ("home's cut time covers every adopted frame", '            let TransactionRecord::Tx(tx) = record;\n            let head = self.transactions.head().clone();',
             '            let TransactionRecord::Tx(tx) = record;\n            if true { continue; }\n            let head = self.transactions.head().clone();'),
            (law3, '.filter(|root| root.shard != from)',
             '.filter(|_root| true)'),
            (law4, 'root.shard == *from && root.root.digest == *digest',
             'root.shard == *from'),
            (law5, 'if self.sharded && !self.rooted(frame_version) {\n                    self.fold_adopted(',
             'if self.sharded {\n                    self.fold_adopted('),
            (law5, 'if self.sharded && !self.rooted(frame_version) {\n                    self.fold_adopted(',
             'if !self.rooted(frame_version) {\n                    self.fold_adopted('),
            (law7, 'self.rooted_through().is_some_and(|through| version.0 <= through)',
             'self.rooted_through().is_some_and(|through| version.0 < through)'),
            (law10, 'Effect::Place { .. } => true,',
             'Effect::Place { .. } => owns(Place::Home),'),
            (law10, 'Ok(Self { effects, receipt_elsewhere, appended: None, ..self.clone() })',
             'Ok(Self { effects, receipt_elsewhere, appended: None, metadata: Metadata::default(), ..self.clone() })'),
            (law11, 'Effect::CountGroup { .. } | Effect::FamilyErase { .. } => owns(Place::Home),',
             'Effect::CountGroup { .. } | Effect::FamilyErase { .. } => true,'),
            (law12, 'owns(row_place(keys, table, &class(table), &id, Some(cells))?)',
             'true'),
            (law13, 'owns(row_place(keys, table, &class(table), id, None)?)',
             'true'),
            (law14, 'declared.insert(table.clone(), placement.clone());',
             'let _ = (table, placement);'),
            (law15, 'declared.get(table).cloned().unwrap_or_else(|| head.snapshot().placement(table).clone())',
             'head.snapshot().placement(table).clone()'),
            (law16, 'if class.is_home() {\n        return Ok(Place::Home);',
             'if false {\n        return Ok(Place::Home);'),
            (law17, 'frames.iter().filter(|frame| frame.version > applied)',
             'frames.iter().filter(|frame| frame.version >= applied)'),
            (law17, 'own_tail(giver_log, handoff.giver, frontier, handoff.place)',
             'own_tail(giver_log, handoff.giver, Version(0), handoff.place)'),
            (law18, 'moved.iter().any(|range| range.holds(place)) || placement.owner(place).shard == self.shard',
             'moved.iter().any(|range| range.holds(place))'),
            (law19, 'i64::try_from(root.frontier.0)',
             'i64::try_from(0u64)'),
            (law20, 'if !self.rooted(version) {\n                let head = self.transactions.head().clone();\n                let listed',
             'if true {\n                let head = self.transactions.head().clone();\n                let listed'),
            (law20, 'if self.sharded\n            && let Record::Shard(ShardRecord::Adopted { from, root: Some(digest), .. }) = &entry.record\n        {',
             'if let Record::Shard(ShardRecord::Adopted { from, root: Some(digest), .. }) = &entry.record\n        {'),
        ):
            self.check_rejected_replacements(shell, law, original, (replacement,))

    def test_a_restored_takes_every_shard_s_global_replica_back_to_the_cap(self):
        shell = "replica-restore"
        law0 = "apply_global folds at home's version and time and puts the shard's own cut back"
        law1 = 'a definition is set by a cap iff it has no time or one at or below the cap'
        law2 = 'a definition is stamped at the cut it is folded at'
        law3 = "home's restore keeps the definitions set by the cap"
        law4 = 'a replica restore keeps the definitions set by the cap'
        law5 = 'the global replica restore takes the definitions back and records the restore'
        law6 = 'definitions_set_by filters each history by set_by and drops empty tables'
        law7 = 'an in-place restore is refused unless the record lies above the head, the position at or below it and the cap below its time'
        law8 = 'a shard that never wrote or is at or below the cap restores only its global replica, keeping rows and cut; else in place at its own last batch at or below the position'
        law9 = 'the transaction state folds global metadata through apply_global'
        law10 = 'the speculation folds global metadata through apply_global, durable and staged alike'
        law11 = "the live writer restores at the global record's version"
        law12 = "the live writer folds a global definition at home's version and the transaction's time"
        law13 = "the live writer's restore record is the section's at the global record's version, applied by restored_shard"
        law14 = 'the live writer restores its durable head through restored_shard'
        for law, original, replacement in (
            (law0, 'system_time: time };\n        let mut next = fold(&stamped)?;',
             'system_time: self.index.cut.system_time };\n        let mut next = fold(&stamped)?;'),
            (law0, '        let mut next = fold(&stamped)?;\n        next.index_mut().cut = self.index.cut;\n',
             '        let mut next = fold(&stamped)?;\n'),
            (law1, 'self.system_time.is_none_or(|set| set <= time)',
             'self.system_time.is_none_or(|set| set < time)'),
            (law2, 'system_time: Some(head.system_time), definition,',
             'system_time: None, definition,'),
            (law3, 'self.tables = definitions_set_by(&self.tables, cap);',
             'let _ = cap;'),
            (law4, 'let definitions = definitions_set_by(&self.tables, cap);',
             'let definitions = self.tables.clone();'),
            (law5, 'index.definitions.restore_replica(restore.cap, changed);\n',
             'let _ = changed;\n'),
            (law6, '.filter(|defined| defined.set_by(cap))',
             ''),
            (law7, '|| cap >= head.system_time {',
             '{'),
            (law8, 'let meta = Arc::new(self.meta.restored_global_replica(restore));\n            return Ok(self.clone().with_meta(meta));',
             'return Ok(self.clone());'),
            (law8, 'let position = restore.position.min(cut.basis.position());',
             'let position = restore.position;'),
            (law8, 'cut.system_time <= restore.cap {',
             'cut.system_time < restore.cap {'),
            (law9, 'metadata.fold_global(&self.head.meta, version, time)?',
             'metadata.fold_global(&self.head.meta, version, self.head.meta.head().system_time)?'),
            (law10, 'metadata.fold_global(meta, version, time).map(Arc::new)',
             'Ok(Arc::clone(meta))'),
            (law11, 'self.apply_restored(global.version, &global.sections).await?;',
             'let _ = &global.sections;'),
            (law12, 'self.pipeline.fold_global(tx.metadata(), global.version.0, tx.receipt().system_time)?;',
             'self.pipeline.fold_global(tx.metadata(), global.version.0, self.pipeline.durable().cut().system_time)?;'),
            (law13, 'at: version.0, through: at.0,',
             'at: at.0, through: at.0,'),
            (law14, 'durable.head().restored_shard(restore.clone())?',
             'durable.head().restored(restore.clone())?'),
        ):
            self.check_rejected_replacements(shell, law, original, (replacement,))

    def test_each_shard_flushes_into_its_own_catalog_and_home_publishes_the_root_of_roots(self):
        shell = "shard-catalogs"
        law0 = "a shard's root is written under its own catalog id"
        law1 = "a shard's root records its last frame's version, or the applied one if newer, and that frame's position"
        law2 = "a shard's root carries its frontier and through"
        law3 = "home's group is its records, an optional sketch drop, a beacon and the root, appended with the log to itself"
        law4 = "home's group is appended exclusively, its root chained"
        law5 = "home folds its Publish records at the group's versions, as a replay does"
        law6 = "the root covers the beacon's slot"
        law7 = "the RootPublish's frontier is the beacon's version and through its position"
        law8 = "home's returned entry names the beacon right before its root"
        law9 = "only home's catalog takes the root of roots"
        law10 = "home's catalog id is the database id, every other shard's a domain-separated hash of the database and the shard"
        law11 = 'a group takes the log only with no group holding it and no begun record in flight'
        law12 = 'a group asks one-slot grants for each record'
        law13 = 'slots pair each version with the next consecutive position'
        law14 = 'a failed build appends nothing and releases its versions'
        law15 = 'append_rooted refuses a RootPublish that does not cover the record right before it'
        law16 = "a grant's first version lies above every version taken"
        law17 = "one grant's versions are consecutive by the slots each takes"
        law18 = "the root-of-roots read installs the published page's shard roots and nothing else"
        for law, original, replacement in (
            (law0, 'let id = catalog_id(self.database, shard);',
             'let id = catalog_id(self.database, ShardId::HOME);'),
            (law1, '(version.max(writer.applied_through()), Lsn(lsn.0))',
             '(version, Lsn(lsn.0))'),
            (law1, '(version.max(writer.applied_through()), Lsn(lsn.0))',
             '(version.max(writer.applied_through()), Lsn(lsn.0 - 1))'),
            (law2, '.with_frontier(frontier, through);',
             '.with_frontier(frontier, Lsn(0));'),
            (law3, 'let count = written.records.len() + dropping + 2;',
             'let count = written.records.len() + dropping + 1;'),
            (law4, 'home_handle.append_exclusive(count, Some(chain),',
             'home_handle.append_exclusive(count, None,'),
            (law5, '|index| slots[index].0).await?;',
             '|_| above).await?;'),
            (law6, 'slots[records.len() + dropping];\n            let through',
             'slots[records.len()];\n            let through'),
            (law7, 'frontier: beacon, through, root: root.digest,',
             'frontier: Version(beacon.0 + 1), through, root: root.digest,'),
            (law8, 'let beacon = Version(bound.through.0 - 1);',
             'let beacon = bound.through;'),
            (law8, 'through: Lsn(bound.lsn.0 - 1) })',
             'through: bound.lsn })'),
            (law9, 'home_writer.head().catalog().with_shard_roots(roots)?',
             'home_writer.head().catalog().clone()'),
            (law10, 'hash.update(shard.0.to_be_bytes());',
             ''),
            (law10, 'hash.update(b"rtdb.db.catalog-shard-id.v1");',
             ''),
            (law11, 'if !state.appending && state.begun.is_empty() {\n                    state.appending = true;',
             'if !state.appending {\n                    state.appending = true;'),
            (law12, 'GrantRequest::observed(floor, false); count]',
             'GrantRequest::observed(floor, true); count]'),
            (law13, '(*version, Lsn(first.0 + offset as u64))',
             '(*version, Lsn(first.0 + 2 * offset as u64))'),
            (law14, '                self.release(ShardId::HOME, &versions);\n                self.lead().await;\n                return Err(error);',
             '                self.lead().await;\n                return Err(error);'),
            (law15, 'if publish.through.0.checked_add(1) != Some(at) || from.0 > at {',
             'if from.0 > at {'),
            (law16, 'Version(self.last.0.checked_add(1).ok_or_else(exhausted)?).max(stream.version(after.next_lsn)?)',
             'Version(self.last.0).max(stream.version(after.next_lsn)?)'),
            (law17, 'let taken = request.slots.count();',
             'let taken = request.slots.count() + 1;'),
            (law18, 'with_shard_roots(listed.shard_roots().to_vec())?;\n                self.transactions',
             'with_shard_roots(head.catalog().shard_roots().to_vec())?;\n                self.transactions'),
        ):
            self.check_rejected_replacements(shell, law, original, (replacement,))

    def test_the_stage_one_runtime_routes_each_write_and_splits_merges_and_parks_through_roots(self):
        shell = "shard-runtime"
        law0 = 'a request answered Moved is routed again at most REROUTES times'
        law1 = 'only a Moved answer under the bound is routed again; every other answer is the reply'
        law2 = 'a moved request is routed again only once the writer caught up on the placement map'
        law3 = "routing sends a home-only operation to home and every other to its anchor's owner by home's committed map"
        law4 = 'dispatch routes by that owner'
        law5 = 'a writer answers Moved before applying a request its own map gives another shard, or a home-only one off home'
        law6 = "a split's receiver opens from the giver's root at its frontier"
        law7 = "the receiver's base is the giver's head taken before the Place"
        law8 = 'the receiver is under its own catalog id and the moved places'
        law9 = "the receiver adopts the giver's tail from the frontier"
        law10 = 'the receiver flushes, the giver flushes again, and home publishes the root of roots'
        law11 = "a park merges each shard that writes its own database, and checks the database parks as one shard"
        law12 = "a park's givers are every shard that writes its own database"
        law17 = 'a database of one shard builds no runtime'
        law18 = 'home resumes after the newest version replay found on its stream'
        law19 = 'run routes to the shard writers only while a runtime runs'
        for law, original, replacement in (
            (law0, 'pub const REROUTES: usize = 2;',
             'pub const REROUTES: usize = usize::MAX;'),
            (law1, 'if error.code == crate::multi::shard::errors::SHARD_MOVED && hops < REROUTES =>',
             'if hops < REROUTES =>'),
            (law1, 'moved.push(Job { request, hops: hops + 1, reply }),',
             'moved.push(Job { request, hops, reply }),'),
            (law2, 'match writer.catch_up().await {\n                Ok(()) =>',
             'match Ok::<(), Anomaly>(()) {\n                Ok(()) =>'),
            (law3, 'if home_only(transact) { ShardId::HOME } else { self.home.route(transact.anchor).shard }',
             'self.home.route(transact.anchor).shard'),
            (law4, 'let shard = self.owner(&job.request);',
             'let shard = ShardId::HOME;'),
            (law5, 'if self.shard != ShardId::HOME && home_only(request) {',
             'if false {'),
            (law5, 'let owner = placement.owner(request.anchor);\n        if owner.shard != self.shard {',
             'let owner = placement.owner(request.anchor);\n        if false {'),
            (law6, '{ self.flush_shard(giver).await?.frontier };\n        let database',
             '{ Version(0) };\n        let database'),
            (law7, '        let giving = self.writers.get_mut(&giver).ok_or_else(|| invalid("No writer of that shard runs here"))?;\n        let base = giving.head().clone();\n        let handoff = split_seated(&self.home, giving, receiver, places.clone(), self.node.clone()).await?;',
             '        let giving = self.writers.get_mut(&giver).ok_or_else(|| invalid("No writer of that shard runs here"))?;\n        let handoff = split_seated(&self.home, giving, receiver, places.clone(), self.node.clone()).await?;\n        let base = self.writers.get(&giver).ok_or_else(|| invalid("giver"))?.head().clone();'),
            (law8, 'split_receiver_base(&base, catalog_id(self.database, receiver), places)?;\n        let durable = TransactState::new(base, Arc::clone(&self.memory));\n        let parts = self.own_parts(',
             'split_receiver_base(&base, catalog_id(self.database, giver), places)?;\n        let durable = TransactState::new(base, Arc::clone(&self.memory));\n        let mut writer = ShardWriter::new(self.parts('),
            (law9, '&handoff, &mut writer, frontier, self.limits.unpublished_bytes,',
             '&handoff, &mut writer, handoff.place, self.limits.unpublished_bytes,'),
            (law10, '        if giver != ShardId::HOME {\n            self.flush_shard(giver).await?;\n        }\n        self.publish().await?;\n        Ok(handoff)',
             '        self.publish().await?;\n        Ok(handoff)'),
            (law11, 'parks_as_one(&self.home, home_writer)?;',
             'let _ = home_writer;'),
            (law12, 'let shards: Vec<ShardId> = self.own_ports.keys().copied().collect();',
             'let shards: Vec<ShardId> = self.own_ports.keys().copied().take(1).collect();'),
            (law17, 'if shards.get() == 1 {\n            return Err(Anomaly::from_code(crate::errors::SHARD_UNSUPPORTED,',
             'if shards.get() == 0 {\n            return Err(Anomaly::from_code(crate::errors::SHARD_UNSUPPORTED,'),
            (law18, 'let last = match home_stream {',
             'let last = match None::<Version> {'),
            (law19, 'let submission = if database.sharded.is_some() {',
             'let submission = if true {'),
        ):
            self.check_rejected_replacements(shell, law, original, (replacement,))

    def test_shard_writers_run_as_their_own_tasks_behind_a_routing_pipeline(self):
        shell = "shard-lanes"
        law0 = 'a lane checks its stop first, at the top of each iteration, between two batches'
        law1 = 'a lane rests by asking its task to stop and awaiting it, which hands back the writer and the queue'
        law2 = 'dispatch never waits: an unbounded send, a request no queue takes answered Moved'
        law3 = "each shard's queue is unbounded"
        law4 = "every request of a batch gets its writer's answer or is routed again"
        law5 = "rest takes back each lane's writer and queue"
        law6 = "resume gives each writer's queue to its next lane"
        law7 = 'resume routes again the requests of a shard that runs no writer'
        law8 = 'a reply dropped unanswered is a fault, not a silent success'
        law9 = 'each turn of run resumes the lanes while a runtime runs'
        for law, original, replacement in (
            (law0, '            () = stop.cancelled() => break,\n',
             ''),
            (law1, '        self.stop.cancel();\n        self.task.await',
             '        self.task.abort();\n        self.task.await'),
            (law2, '            None => Some(job),',
             '            None => None,'),
            (law3, 'let (sender, queue) = mpsc::unbounded_channel();',
             'let (sender, queue) = mpsc::channel(1);'),
            (law4, 'requests.into_iter().zip(waiting).zip(replies)',
             'requests.into_iter().zip(waiting).zip(replies).take(1)'),
            (law5, '                    self.queues.insert(shard, queue);',
             '                    drop(queue);'),
            (law6, 'let queue = self.queues.remove(&shard).unwrap_or_else(|| self.routes.open(shard));',
             'let queue = self.routes.open(shard);'),
            (law7, '            while let Ok(job) = queue.try_recv() {\n                self.routes.dispatch(job);',
             '            while let Ok(job) = queue.try_recv() {\n                drop(job);'),
            (law8, 'Err(Anomaly::from_code(rtdb_fold_persisted::errors::TRANSACTION_ORDER, "A shard writer answers every request"))',
             'Ok(Receipt::default())'),
            (law9, '                sharded.resume();\n',
             ''),
        ):
            self.check_rejected_replacements(shell, law, original, (replacement,))

    def test_the_park_hand_back_resumes_today_s_writer_as_stream_zero_at_the_last_frame_s_offset(self):
        shell = "multi-replay"
        hand_back = ("a home replay hands back the aligned map at the highest version any stream holds, "
                     "saturated at the frame's position")
        for law, original, replacement in (
            (hand_back, "                FrameCoordinates::aligned_at(lsn, top)?\n", "                FrameCoordinates::default()\n"),
            (hand_back, "self.home.last().map_or(version, |(_, held)| held.max(version))",
             "self.home.last().map_or(version, |(_, held)| held)"),
            ("the hand-back is installed after the frame is pushed on its stream, and a one-stream replay keeps its fixed map",
             "            self.stream = aligned;\n            return Ok(version);",
             "            let _ = aligned;\n            return Ok(version);"),
            ("today's writer resumes its sequencer at the replayed stream's version of the head",
             "Sequencer::home(writer_epoch.epoch, state.stream.version(state.head)?)",
             "Sequencer::home(writer_epoch.epoch, Version(state.head.0))"),
            ("a grant's first version is above the sequencer's last and at the stream's version of the next position",
             ".max(stream.version(after.next_lsn)?);", ";"),
            ("the aligned map is home's stream at ordinal 0, and aligned_at takes the version's offset from its position",
             "Self { stream: FrameStream::Home, offset, ordinal: 0 }", "Self { stream: FrameStream::Home, offset, ordinal: 1 }"),
        ):
            self.check_rejected_replacements(shell, law, original, (replacement,))

    def test_the_wake_from_own_logs_and_the_own_log_trim(self):
        shell = "own-wake"
        wake = "the wake takes each shard database over, then reads its stream by version above the listed root's frontier, with home's global records over the same versions"
        listed = "an own log is trimmed only through a listed root above Stream, once per root"
        published = ("        let root = self.flush.publish_roots(home_writer, roots.clone()).await?;\n"
                     "        // The root of roots is durable: the shards seated elsewhere whose roots it lists can be told so.\n"
                     "        self.home.roots_listed(&roots);\n"
                     "        self.gate_of(ShardId::HOME).rooted_at(root.through);\n        self.trim_own().await;\n")
        for law, original, replacement in (
            (wake, "own_tail(log.as_ref(), shard, frontier, Version(u64::MAX))",
             "own_tail(log.as_ref(), shard, listed.as_ref().map_or(Version(0), |root| Version(root.through.0)), Version(u64::MAX))"),
            ("an own tail reads the stream's frames above a version through another, by version",
             "frame.version <= through).collect()", "frame.version >= through).collect()"),
            (wake, "let log = databases.take_over(database).await?;", "let log = databases.open(database).await?;"),
            ("the woken writer replays its stream with the global records, and home learns the replayed head",
             "            home.resumed_own(shard, writer.stream_through());\n", ""),
            ("the woken writer replays its stream with the global records, and home learns the replayed head",
             "home.resumed_own(shard, writer.stream_through());", "home.resumed_own(shard, Version(u64::MAX));"),
            ("an own log is trimmed only after the root of roots listing its root is published", published,
             "        self.trim_own().await;\n        let root = self.flush.publish_roots(home_writer, roots.clone()).await?;\n"
             "        self.home.roots_listed(&roots);\n        self.gate_of(ShardId::HOME).rooted_at(root.through);\n"),
            (listed, "trim_due(root, Version(stream.since), self.trimmed.get(shard).copied(), self.pinned(*shard), self.home.xact_floor(*shard))",
             "trim_due(root, Version(stream.since), self.trimmed.get(shard).copied(), false, self.home.xact_floor(*shard))"),
            (listed, "trim_due(root, Version(stream.since), self.trimmed.get(shard).copied(), self.pinned(*shard), self.home.xact_floor(*shard))",
             "trim_due(root, Version(stream.since), None, self.pinned(*shard), self.home.xact_floor(*shard))"),
            (listed, "trim_due(root, Version(stream.since), self.trimmed.get(shard).copied(), self.pinned(*shard), self.home.xact_floor(*shard))",
             "trim_due(root, Version(stream.since), self.trimmed.get(shard).copied(), self.pinned(*shard), None)"),
            ("every shard trim, home's and a seated node's, keeps a segment holding an Xact its shard coordinates until every participant's copy is durable (SHARD-v2 §4 X9)",
             "        && open.is_none_or(|v| root.frontier <= v)\n}", "}"),
            ("every shard trim, home's and a seated node's, keeps a segment holding an Xact its shard coordinates until every participant's copy is durable (SHARD-v2 §4 X9)",
             "open.is_none_or(|v| root.frontier <= v)", "open.is_none_or(|v| root.frontier <= Version(u64::MAX))"),
            ("home's own log is not trimmed while home coordinates a transaction a participant has not copied (SHARD-v2 §4 X9)",
             "sharded.holds_open_xact(ShardId::HOME)) {\n            return;\n        }", "false) {\n            return;\n        }"),
            ("the one trim floor (a pin, the Stream, once per root) is shared by home's trim and a seated node's (SHARD-v2 R1)",
             "!pinned && root.frontier > since && root.through.0 > 0", "!pinned && root.through.0 > 0"),
            ("the one trim floor (a pin, the Stream, once per root) is shared by home's trim and a seated node's (SHARD-v2 R1)",
             "trimmed.is_none_or(|through| through < root.through)", "true"),
            ("an own log's trimmed-through advances only after its drop succeeded",
             "match databases.trim(database, &root).await {\n                Ok(()) => { self.trimmed.insert(shard, root.through); }",
             "self.trimmed.insert(shard, root.through);\n            match databases.trim(database, &root).await {\n                Ok(()) => {}"),
        ):
            self.check_rejected_replacements(shell, law, original, (replacement,))

    def test_an_own_log_gate_counts_only_frames_its_own_log_holds(self):
        shell = "own-wake"
        law = "an own-log gate counts only frames its own log holds"
        for suffix, original, replacement in (
            (": a root names the own log only above Stream, and only such a root is the own gate's",
             "if !self.own_ports.contains_key(&shard) || self.root_in_own_log(shard, &root) {", "if true {"),
            (": the own log's root is one above the shard's Stream",
             "root.frontier > Version(stream.since))\n", "root.frontier <= Version(stream.since))\n"),
            (": a shard over U asks its own flush", ".filter(|(_, gate)| gate.must_flush())", ".filter(|(_, gate)| !gate.must_flush())"),
        ):
            self.check_rejected_replacements(shell, law + suffix, original, (replacement,))

    def test_system_time_does_not_fall_with_versions_and_may_tie(self):
        shell = "version-time"
        self.check_forbidden_replacements(
            shell, "no replay check requires a record's time to rise strictly above the head's",
            "receipt.system_time < head.system_time)", ("receipt.system_time <= head.system_time)",),
        )
        self.check_rejected_replacements(
            shell, "a record's system time may tie the head's, never fall below it",
            "receipt.system_time < head.system_time)",
            ("receipt.system_time <= head.system_time)", "receipt.system_time > head.system_time)", "false)"),
        )
        self.check_rejected_replacements(
            shell, "a submit frame's time may tie its predecessor's, never fall below it",
            "previous.is_some_and(|last| time.0 < last)",
            ("previous.is_some_and(|last| time.0 <= last)", "previous.is_some_and(|last| time.0 > last)", "false"),
        )
        self.check_rejected_replacements(
            shell, "a refused frame's time is the one the clock assigns or its predecessor's tie",
            "if expected != Ok(time.0) && previous != Some(time.0) {",
            ("if expected != Ok(time.0) {", "if previous != Some(time.0) {"),
        )
        self.check_forbidden_replacements(
            shell, "no decoder requires a frame's time to advance strictly past its predecessor's",
            "previous.is_some_and(|last| time.0 < last)", ("!system_time::advances(previous, time.0)",),
        )
        self.check_rejected_replacements(
            shell, "a time resolves to the last position whose batch time is at or below it",
            "is_none_or(|recorded| recorded <= time)",
            ("is_none_or(|recorded| recorded < time)", "is_none_or(|recorded| recorded >= time)"),
        )
        self.check_rejected_replacements(
            shell, "a feed window over a version that records its position is a window over positions",
            "Some(position) => position <= after || position > through,",
            ("Some(position) => position < after || position > through,", "Some(position) => position <= after || position >= through,",
             "Some(_) => event.system_from <= after_time || event.system_from > through_time,"),
        )
        self.check_rejected_replacements(
            shell, "the model's V11 refuses a time that falls with its version and no other",
            "if high_time < low_time {", ("if high_time <= low_time {", "if false {"),
        )
        self.check_rejected_replacements(
            shell, "the model's time lookup answers the last version at or below the time",
            "at <= time)].last()", ("at < time)].last()", "at <= time)].first()"),
        )

    def test_no_shard_decision_reads_a_wall_clock(self):
        shell = "shard-clock"
        witnessed = "if self.keeper_time().await?.upper() >= expiry {"
        self.check_forbidden_replacements(
            shell, "no shard decision reads a wall clock", witnessed,
            ("if Timestamp(self.options.wall.now().as_micros()) >= expiry {",
             "if self.options.wall.now() >= std::time::SystemTime::UNIX_EPOCH && self.keeper_time().await?.upper() >= expiry {"),
        )
        self.check_rejected_replacements(
            shell, "a shard grant is refused once the keepers' witnessed upper bound reaches its expiry", witnessed,
            ("if Timestamp(self.options.wall.now().as_micros()) >= expiry {",
             "if self.keeper_time().await?.lower() >= expiry {",
             "if self.keeper_time().await?.upper() > expiry {"),
        )

    def test_the_shard_v2_model_laws_bind_to_their_checkers(self):
        for law, original, mutants in MODEL_LAWS:
            self.check_rejected_replacements("model-laws", law, original, mutants)

    def test_a_copied_frame_never_drops_a_record(self):
        refusal = ("        if *record != Record::Beacon {\n"
                   "            return Err(Anomaly::from_code(crate::errors::COPIED_FRAME_AMBIGUOUS,\n"
                   "                \"A copied adopted frame carries both a record and sections; its copy would drop the record\"));\n"
                   "        }\n")
        self.check_rejected_replacements(
            "own-wake", "a copied frame never drops a record", refusal,
            ("", refusal.replace("*record != Record::Beacon", "false")),
        )

    def test_a_lost_own_log_append_is_resolved_definitely(self):
        shell = "lost-own"
        for law, original, replacement in (
            ("a failover resolves a lost append only after the takeover and the epoch fence",
             "    let log = databases.take_over(database).await?;\n    let floor = home.lost_floor(shard);",
             "    let log = databases.open(database).await?;\n    let floor = home.lost_floor(shard);"),
            ("the port resolves a lost append only from a read after taking the database over",
             "        let Some(floor) = home.owed(self.shard).await?.lost_floor else { return Ok(()) };\n        let log = self.databases.take_over(self.database).await?;",
             "        let Some(floor) = home.owed(self.shard).await?.lost_floor else { return Ok(()) };\n        let log = self.databases.open(self.database).await?;"),
            ("the read back starts below the lowest lost version", "lost.first()", "lost.last()"),
            ("completeness checks the lost appends", " || state.own.lost_through(shard, through)", ""),
            ("a landed frame is forwarded at most once",
             "if !forwarded.iter().any(|held| held.version == frame.version) {", "if true {"),
            ("an adopted copied tail is bounded by U before the receiver applies it",
             "    let tail = copied_within(&frames, unpublished)?;\n    let applied = receiver.applied_through();",
             "    let applied = receiver.applied_through();"),
        ):
            self.check_rejected_replacements(shell, law, original, (replacement,))

    def test_the_cross_shard_coordinator_its_reads_at_v_minus_one_and_its_shares(self):
        shell = "cross-coordinator"
        outcome = "an Xact commits only a writing decision every participant answered within its window, and every other decision refuses with no write"
        unknown = "an unknown Xact outcome is resolved by the coordinator's fence and the transaction's end, and a refused or voided committed attempt answers a definite Stale"
        admitted = "a committed Xact is admitted only with every participant's hold acknowledged and writes for participants only"
        for law, original, replacement in (
            ("a peer is read only once it is complete through the version below the decision",
             "answers(self.port.as_ref(), shard, self.before)", "answers(self.port.as_ref(), shard, Version(0))"),
            ("a peer's forwarded frames are folded through the version below only under the head they were read above",
             "now.cut() != head.cut()", "false"),
            ("a peer's forwarded frames are folded through the version below only under the head they were read above",
             "&forwarded.frames, &[], self.before, shard", "&forwarded.frames, &[], Version(u64::MAX), shard"),
            ("a peer whose head lies above the version below is read by MVCC there under the decision's time",
             "return Ok((state, at));", "return Ok((state, cut));"),
            ("a coordinator's peer read waits on completeness and published heads only, never on a writer's grant",
             "let reader = self.peers.peer(shard).ok_or_else(|| not_running(shard))?;",
             "let reader = self.peers.peer(shard).ok_or_else(|| not_running(shard))?;\n        reader.settled().await;"),
            ("the peer reads of a decision at v are at v − 1",
             "before: Version(version.0.saturating_sub(1))", "before: version"),
            ("each round reads its own keys at its head and every other shard's at that shard's state below the decision",
             "prefetch(state.head(), buffers, &keys, *at, admission)", "prefetch(state.head(), buffers, &keys, cut, admission)"),
            ("a cross-shard transaction is admitted only at its anchor's owner", "if owner.shard != self.shard {", "if false {"),
            ("the shares partition the decision's effects by owner, the coordinator always keeps one, and a share outside the participants is a miss",
             "|place| placement.owner(place).shard == shard", "|_| true"),
            ("the shares partition the decision's effects by owner, the coordinator always keeps one, and a share outside the participants is a miss",
             "if !writes && shard != self.shard {", "if !writes {"),
            ("the shares partition the decision's effects by owner, the coordinator always keeps one, and a share outside the participants is a miss",
             "if !participants.contains(&shard) {", "if false {"),
            (outcome, "(Ok(()), Ok(())) => (XactOutcome::Commit,", "(Ok(()), _) => (XactOutcome::Commit,"),
            (outcome, "Ok(Decided::Writes { shares, receipt }) => match (answered, timed) {",
             "Ok(Decided::Writes { shares, receipt }) => match (Ok::<(), Anomaly>(()), timed) {"),
            (outcome, "Ok(Decided::Missed(wrote)) => (XactOutcome::Refuse,", "Ok(Decided::Missed(wrote)) => (XactOutcome::Commit,"),
            (unknown, "(XactEnd::Refuse | XactEnd::Void, Ok(Attempted::Committed(_))) => {",
             "(XactEnd::Refuse | XactEnd::Void, Ok(Attempted::Committed(_))) if false => {"),
            (unknown, "let Ok(landed) = self.reopen_lost(before).await else { return Err(error) };", "let landed = Vec::new();"),
            ("a committing coordinator folds its own share from its Xact before it answers",
             "if committing {\n            self.fold_own_share().await;\n        }\n", ""),
            ("a coordinator waits for its participants at most slot_window_max, then refuses",
             "tokio::time::timeout(SLOT_WINDOW_MAX, self.port.xact_ready(v)).await",
             "Ok::<_, tokio::time::error::Elapsed>(self.port.xact_ready(v).await)"),
            ("a timed write's upper bound is judged once at the coordinator on home's witnessed upper bound, and enforced again at the Xact's append",
             "Some(before) if before <= grant.commit_ts => Err(late()),", "Some(before) if before < grant.commit_ts => Err(late()),"),
            ("a timed write's upper bound is judged once at the coordinator on home's witnessed upper bound, and enforced again at the Xact's append",
             "admit_before: if committing { request.window.before } else { None }", "admit_before: None"),
            (admitted, "named.insert(write.shard)) || named != open.participants {", "named.insert(write.shard)) || false {"),
            (admitted, "if open.acked != open.participants {", "if false {"),
            ("a share's receipt row folds only where the folding shard owns the anchor, by its placement at the fold",
             "tx.with_receipt_elsewhere(elsewhere)", "tx.with_receipt_elsewhere(false)"),
            ("replay folds a share at the decision's version with home's receipt",
             "receipt = self.transactions.apply(v, record)?;", "receipt = self.transactions.apply(frame_version.0, record)?;"),
            ("an exact fold folds each frame at its decision's version through the read's version once, a share with its own receipt",
             "folds_at(frame) <= v && folds_at(frame) > folded", "frame.version <= v && folds_at(frame) > folded"),
            ("an exact fold folds each frame at its decision's version through the read's version once, a share with its own receipt",
             "state.apply_prefetched(buffers, v, record).await?;", "state.apply_prefetched(buffers, frame.version.0, record).await?;"),
            ("a share folds at its decision's version",
             "record.share_of().map_or(frame.version, |(v, _)| Version(v))", "record.share_of().map_or(frame.version, |_| frame.version)"),
            ("a single-shard decision with peers reads every other shard at v − 1 too",
             "cross::resolve_across(&mut self.pipeline, &buffers, peers, self.shard, request, &mut admission,",
             "cross::resolve_across(&mut self.pipeline, &buffers, None, self.shard, request, &mut admission,"),
            ("a write on several shards is a cross-shard transaction that the writes queued before it share the append of",
             "replies.extend(self.transact_cross_after(&neighbours, &ready, participants).await);", "batch.push(ready);"),
            ("a coordinator reads each peer through that shard's running writer's read side",
             "fn peer(&self, shard: ShardId) -> Option<ShardReader> {\n        self.readers.lock().unwrap_or_else(|error| error.into_inner()).get(&shard).cloned()",
             "fn peer(&self, shard: ShardId) -> Option<ShardReader> {\n        self.readers.lock().unwrap_or_else(|error| error.into_inner()).values().next().cloned()"),
        ):
            self.check_rejected_replacements(shell, law, original, (replacement,))

    def test_a_time_window_is_filled_at_grant_and_an_impossible_one_is_refused_by_kind(self):
        """SHARD-v2 §6, R55: the store picks the instant, and the one judgement of a window is at the grant."""
        shell = "time-window"
        half_open = "a window is half-open: an instant at or past before is late, and one below not_before is early"
        for law, original, replacement in (
            (half_open, "at >= before", "at > before"),
            (half_open, "at < not_before", "at <= not_before"),
            ("a typed submission's window is its within, and a plain write's is its before only: not_before stays the witnessed bound's",
             "None => Self { not_before: None, before: request.window.before },",
             "None => Self { not_before: request.window.not_before, before: request.window.before },"),
            ("the sequencer judges the instant it assigned against the submission's window at grant, once",
             "request.window.fit(time)", "WindowFit::Inside"),
            ("a grant request carries the window of its own submission",
             "window: TimeWindow::of(request), ..Self::observed", "window: TimeWindow::OPEN, ..Self::observed"),
            ("an ask carries the window of its own submission to home",
             "window: TimeWindow::of(request), global }", "window: TimeWindow::OPEN, global }"),
            ("home hands a batch ask's window to its sequencer",
             "window: ask.window, slots: Slots::One", "window: TimeWindow::OPEN, slots: Slots::One"),
            ("home hands a transaction ask's window to its sequencer",
             "window: ask.ask.window, slots: Slots::Framed", "window: TimeWindow::OPEN, slots: Slots::Framed"),
            ("home returns the sequencer's verdict on every batch grant",
             "time: grant.time, fit: grant.fit,\n                        commit_ts",
             "time: grant.time, fit: WindowFit::Inside,\n                        commit_ts"),
            ("home returns the sequencer's verdict on a transaction's grant",
             "time: grant.time, fit: grant.fit,\n                            commit_ts",
             "time: grant.time, fit: WindowFit::Inside,\n                            commit_ts"),
            ("a window and its verdict cross the wire as optional bounds and a fit, absent when open",
             "not_before: ask.window.not_before.map(|time| time.0),", "not_before: None,"),
            ("a plain write whose window the line has passed is refused by kind without reading a peer, and its Xact is a Refuse",
             "grant.fit == WindowFit::Late", "grant.fit == WindowFit::Early"),
            ("a plain write whose window the line has passed is refused by kind without reading a peer, and its Xact is a Refuse",
             "WindowFit::Late && request.adapter_submit().is_none()", "WindowFit::Late"),
            ("a plain write whose window the line has passed is refused by kind without reading a peer, and its Xact is a Refuse",
             "Ok(Decided::Answered(Err(Anomaly::from_code(rtdb_tx::errors::WINDOW_EXPIRED,",
             "Ok(Decided::Answered(Err(Anomaly::from_code(rtdb_tx::errors::WINDOW_PENDING,"),
        ):
            self.check_rejected_replacements(shell, law, original, (replacement,))

    def test_a_read_only_participant_takes_no_hold_no_copy_and_owes_no_version(self):
        """SHARD-v2 §4, R56: only the shards a transaction writes are held; a share that writes nothing owes no copy."""
        shell = "read-only-participant"
        readers = "a participant of a committed transaction whose share is empty only read: it owes no copy and its hold lifts with the decision, and only a commit releases it"
        for law, original, replacement in (
            ("a cross-shard transaction names as participants only the shards owning a place it writes, never one it only reads",
             "row_places(&ready.transact, self.head()).into_iter()",
             "row_places(&ready.transact, self.head()).into_iter().chain([Place::Home])"),
            ("a typed submission's owners are those of the places it writes and its anchor's, never of the places its guards read",
             "self.places.iter().map(|place| placement.owner(*place).shard).collect();",
             "self.places.iter().chain(&self.reads).map(|place| placement.owner(*place).shard).collect();"),
            (readers, "if end == XactEnd::Commit {\n            open.writes", "if end != XactEnd::Void {\n            open.writes"),
            (readers, "*shard != coordinator && open.writes", "open.writes"),
            (readers, "open.writes.get(shard).is_none_or(Vec::is_empty)", "open.writes.get(shard).is_none()"),
            (readers, "open.copied.extend(readers);", "drop(readers);"),
        ):
            self.check_rejected_replacements(shell, law, original, (replacement,))

    def test_a_cross_shard_transaction_shares_its_append_with_the_writes_queued_ahead_of_it(self):
        """SHARD-v2 §4 X4, X5, R56: the writes ahead are granted with it, decided below it, and appended with its Xact."""
        shell = "xact-grouped"
        for law, original, replacement in (
            ("a write that may gate, an unsettled writer or an inadmissible transaction shares nothing: the writes run as the batch they were",
             "&& !gates && !self.uncertain", "&& !self.uncertain"),
            ("a write that may gate, an unsettled writer or an inadmissible transaction shares nothing: the writes run as the batch they were",
             "!self.uncertain\n            && self.hold_family()", "!self.uncertain\n            && true || self.hold_family()"),
            ("a write that may gate, an unsettled writer or an inadmissible transaction shares nothing: the writes run as the batch they were",
             "&& self.admit_cross(&ready.transact).is_ok();", ";"),
            ("the writes queued ahead of a transaction ask their grants with it, in order, so their versions are contiguous with v",
             "admitted.floor, false)).collect(),", "admitted.floor, false)).take(0).collect(),"),
            ("the transaction's grant is the last of the grant, and a failure after it releases the versions of the writes ahead",
             "let grant = match granted.grants.last().copied() {", "let grant = match granted.grants.first().copied() {"),
            ("the writes ahead decide at their own versions below v before the transaction decides, and a failure of theirs ends the transaction with a Refuse",
             "granted.grants[..granted.grants.len() - 1].to_vec(), globals: Vec::new()", "granted.grants.clone(), globals: Vec::new()"),
            ("the writes ahead decide at their own versions below v before the transaction decides, and a failure of theirs ends the transaction with a Refuse",
             "Err(error) => return Err(self.refuse_granted(&granted, transaction, participants, error).await),\n            }\n        };\n        let ahead",
             "Err(error) => return Err(error),\n            }\n        };\n        let ahead"),
            ("the transaction's own decision is withdrawn and the writes below v stay staged",
             "self.pipeline.withdraw_from(v.0);", "self.pipeline.withdraw();"),
            ("the writes ahead and the Xact are one append: no frame of the stream lies above v before the Xact",
             "frames.push(ShardFrame::record(xact_at, record));", "frames.insert(0, ShardFrame::record(xact_at, record));"),
            ("the writes ahead and the Xact are one append: no frame of the stream lies above v before the Xact",
             "home_epoch: self.home_epoch, frames, released };", "home_epoch: self.home_epoch, frames, released: Vec::new() };"),
            ("the writes that landed with the Xact are acknowledged before its own share folds above them",
             "match self.pipeline.acknowledge(bound.through.0) {", "match self.pipeline.acknowledge(0) {"),
            ("a refusal of the append releases the versions of the writes ahead, which run again as a batch",
             "frames: Vec::new(), released: ahead,", "frames: Vec::new(), released: Vec::new(),"),
            ("an abandoned transaction releases the versions of the writes that were to share its append",
             "granted.grants[..granted.grants.len() - 1].iter()", "granted.grants[..0].iter()"),
            ("home grants the writes ahead of a transaction first and its framed grant after, in one grant",
             "slots: Slots::One,\n        }).chain([GrantRequest { floor: floored(ask.ask.floor)",
             "slots: Slots::One,\n        }).take(0).chain([GrantRequest { floor: floored(ask.ask.floor)"),
            ("home grants the writes ahead of a transaction first and its framed grant after, in one grant",
             "window: ask.ask.window, slots: Slots::Framed }]).collect();", "window: ask.ask.window, slots: Slots::One }]).collect();"),
            ("the transaction opens at the last grant, and every grant is returned in order",
             "*taken.last().expect", "*taken.first().expect"),
            ("a partial withdraw drops the decisions at a position and above and keeps those below",
             "entry.position >= position) {\n            let entry = self.in_flight.pop_back()", "entry.position > position) {\n            let entry = self.in_flight.pop_back()"),
            ("a partial withdraw drops the decisions at a position and above and keeps those below",
             "*staged >= position) {", "*staged > position) {"),
            ("a transaction's ask carries the asks of the writes ahead of it", "pub joined: Vec<Ask>,", "pub joined: Option<Ask>,"),
            ("the asks of the writes ahead cross the wire with the transaction's",
             "joined: ask_.joined.iter().map(ask).collect(),", "joined: Vec::new(),"),
        ):
            self.check_rejected_replacements(shell, law, original, (replacement,))

    def test_home_s_xact_ledger_the_participant_hold_and_the_installed_end(self):
        shell = "xact-ledger"
        held = "let held = state.xacts.holds(ask.shard);\n                if !held && !state.armed.gates(ask.shard) {\n                    let seat = Seat { shard: ask.shard, epoch: ask.epoch };\n                    "
        held_batch = held.replace("!held && ", "!held && !windowed && ")
        for law, original, replacement in (
            ("opening a transaction holds every participant and owes nothing before the decision",
             "acked.insert(coordinator);\n        acked.retain", "acked.retain"),
            ("a participant's copy is due only once nothing is outstanding to its stream and may_end holds, at a fresh version",
             " || !state.xacts.may_end(shard, behalf.v)", ""),
            ("a participant's copy is due only once nothing is outstanding to its stream and may_end holds, at a fresh version",
             "outstanding.is_some_and(|outstanding| !outstanding.is_empty()) || ", ""),
            ("a participant's copy is due only once nothing is outstanding to its stream and may_end holds, at a fresh version",
             "state.armed.gates(shard)", "false"),
            ("an Xact names every participant exactly once, and a committed one is admitted only once every participant acknowledged its hold",
             "|| named != open.participants {", "|| false {"),
            ("an Xact names every participant exactly once, and a committed one is admitted only once every participant acknowledged its hold",
             "if open.acked != open.participants {", "if false {"),
            ("a refused Xact carries no writes", "if writes.iter().any(|write| !write.payload.is_empty()) {", "if false {"),
            ("the installed end folds the Xacts read back from the coordinator's stream before it voids the rest",
             "state.xacts.landed(coordinator, &frame.record);", "drop(frame);"),
            ("a held shard is granted no batch", held_batch + "let grants = match", held_batch.replace("state.xacts.holds(ask.shard)", "false") + "let grants = match"),
            ("a held coordinator is granted no transaction", held + "let taken = match", held.replace("state.xacts.holds(ask.shard)", "false") + "let taken = match"),
            ("a participant's copy may land only once its transaction is decided and every lower open transaction it holds has been copied on it",
             "\n            && !self.open.range(..v).any(|(_, open)| open.participants.contains(&shard) && !open.copied.contains(&shard))", ""),
            ("a transaction is decided once, and its decision owes every participant that has not copied it its copy",
             "self.open.get_mut(&v).filter(|open| open.end.is_none()) else { return };", "self.open.get_mut(&v) else { return };"),
            ("a transaction is decided once, and its decision owes every participant that has not copied it its copy",
             ".filter(|shard| !open.copied.contains(shard))\n            .map(|&shard| Owed { shard, v })", ".map(|&shard| Owed { shard, v })"),
            ("the installed end voids every undecided transaction of the coordinator's fenced epochs",
             "open.coordinator_epoch < epoch", "open.coordinator_epoch <= epoch"),
            ("a copy is the participant's share of a commit, a Refuse copy of a refusal and a Void copy of a voided transaction",
             "Some(XactEnd::Refuse) => CopyKind::Refuse,", "Some(XactEnd::Refuse) => CopyKind::Void,"),
            ("a copy is the participant's share of a commit, a Refuse copy of a refusal and a Void copy of a voided transaction",
             "open.writes.get(&owed.shard)", "open.writes.get(&open.coordinator)"),
            ("a landed Xact is its coordinator's own copy and decides its transaction by its outcome",
             "XactOutcome::Refuse => XactEnd::Refuse,", "XactOutcome::Refuse => XactEnd::Commit,"),
            ("a landed Xact is its coordinator's own copy and decides its transaction by its outcome",
             "                    open.copied.insert(shard);\n                }\n                self.decide(v, end, writes);",
             "                    let _ = shard;\n                }\n                self.decide(v, end, writes);"),
            ("a participant is complete through a version only once no transaction at or below it holds it uncopied",
             "let slotted = state.xacts.open_through(shard, through);", "let slotted = false;"),
            ("a participant is complete through a version only once no transaction at or below it holds it uncopied",
             "&& !state.xacts.open_through(shard, v)", ""),
            ("a participant is open through a version while a transaction at or below it holds it uncopied",
             "self.open.range(..=through).any(", "self.open.range(..through).any("),
            ("a writer appends no copy, and an Xact only for its undecided open transaction, as its coordinator under the epoch it opened under, at the version after it",
             "|| v.checked_add(1) != Some(version.0)", ""),
            ("a writer appends no copy, and an Xact only for its undecided open transaction, as its coordinator under the epoch it opened under, at the version after it",
             "|| *coordinator != shard", ""),
            ("a reseated home decides each transaction by the Xact its log holds, voids every other and owes every uncopied participant its copy",
             "let owed: Vec<Owed> = ledger.open.iter().filter(|(_, open)| open.end.is_some())", "let owed: Vec<Owed> = ledger.open.iter()"),
            ("a hold is acknowledged by its participant alone, and a transaction is ready only once every participant acknowledged",
             "(open.acked == open.participants).then_some(Ok(()))", "Some(Ok(()))"),
            ("a gating global waits until every Xact below its version is decided",
             "self.open.range(..version).any(|(_, open)| open.end.is_none())", "self.open.range(..version).any(|(_, open)| false)"),
            ("home admits a frame only above its stream's last frame and at a version outstanding to the stream",
             "if previous.is_some_and(|previous| frame.version <= previous) {", "if false {"),
            ("a writer's own frames pass the ledger's admission; only home's frames on a participant's behalf skip it",
             "state.xacts.admit(batch.shard, batch.epoch, frame.version, &frame.record)", "{ let _ = frame; Ok(()) }"),
            ("a fence installs the fenced coordinator's end under the new epoch once its Place committed",
             "self.install_end(shard, next).await?;", ""),
            ("a resumed home rebuilds its ledger from the log's cross-shard records in version order",
             "resume.xacts = XactLedger::resumed(&cross, &predicted);", "resume.xacts = XactLedger::default();"),
            ("an idle participant folds what home appended on its behalf",
             "head > writer.stream_through()", "head > Version(u64::MAX)"),
        ):
            self.check_rejected_replacements(shell, law, original, (replacement,))

    def test_a_lost_or_refused_cross_shard_copy(self):
        shell = "lost-copy"
        refused = "a refused copy is owed again at once at most IMMEDIATE_RETRIES times in a row, and a lost one waits for the read back"
        recover = "a lost copy is read back above its stream's head before the lost group, only after a later append of home's committed"
        for law, original, replacement in (
            (refused, "*refusals <= IMMEDIATE_RETRIES", "true"),
            (refused, "self.lost.insert((shard, Version(*v)), after);\n                false",
             "self.owe(Owed { shard, v: Version(*v) });\n                false"),
            ("an immediate retry budget of four", "const IMMEDIATE_RETRIES: u32 = 4;", "const IMMEDIATE_RETRIES: u32 = u32::MAX;"),
            ("a lost copy is owed again only once the read back holds none and the participant has not copied the transaction",
             "self.open.get(&v).is_some_and(|open| !open.copied.contains(&shard))", "true"),
            ("a participant takes no version until its copy landed",
             "self.open.values().any(|open| open.participants.contains(&shard) && !open.copied.contains(&shard))",
             "self.open.values().any(|open| open.participants.contains(&shard) && !open.copied.contains(&shard) && !self.lost.keys().any(|(lost, _)| *lost == shard))"),
            ("only a landed copy ends the transaction on its participant, clearing its lost and refused marks",
             "self.refusals.remove(&(shard, v));\n                if let Some(open)", "if let Some(open)"),
            (recover, "if let Err(error) = self.settle_log_end().await {", "if let Err(error) = Ok::<(), Anomaly>(()) {"),
            (recover, "let read = self.log.stream_end(shard, after).await;", "let read = self.log.stream_end(shard, state_head).await;"),
            ("a copy whose append's outcome is lost is recorded with its stream's head before the group, and recovered",
             "state.xacts.refused(shard, record, before.get(&shard).copied());", "state.xacts.refused(shard, record, Some(*version));"),
            ("a copy whose append's outcome is lost is recorded with its stream's head before the group, and recovered",
             "drop(runtime.spawn(async move { home.recover_lost().await }));", "drop(runtime);"),
            ("a copy owed again takes a fresh version under the participant's epoch then",
             "self.take(state, seat, GlobalGate::Owner, &ask, false)?[0].version", "behalf.v"),
        ):
            self.check_rejected_replacements(shell, law, original, (replacement,))

    def test_the_slot_hold_serialises_an_old_place_write_against_a_move(self):
        shell = "placed-row-keys"
        for law, original, replacement in (
            ("home grants a participant no version while it holds an open cross-shard transaction, so a one-shard write at a moved row's old place decides before the move or after its ending",
             "let held = state.xacts.holds(ask.shard);\n                if !held && !windowed && !state.armed.gates(ask.shard) {\n                    let seat = Seat { shard: ask.shard, epoch: ask.epoch };\n                    let grants = match",
             "let held = false;\n                if !held && !windowed && !state.armed.gates(ask.shard) {\n                    let seat = Seat { shard: ask.shard, epoch: ask.epoch };\n                    let grants = match"),
            ("home grants a coordinator no slot while it holds an open cross-shard transaction",
             "let held = state.xacts.holds(ask.shard);\n                if !held && !state.armed.gates(ask.shard) {\n                    let seat = Seat { shard: ask.shard, epoch: ask.epoch };\n                    let taken = match",
             "let held = false;\n                if !held && !state.armed.gates(ask.shard) {\n                    let seat = Seat { shard: ask.shard, epoch: ask.epoch };\n                    let taken = match"),
        ):
            self.check_rejected_replacements(shell, law, original, (replacement,))

    def test_an_anchored_receipt_read_passes_session_admission(self):
        shell = "view-cache"
        read = "an anchored receipt read decodes its anchor, then is admitted, then reads through the admitted session"
        for law, original, replacement in (
            (read, "match admitted.tx_status(request.key, anchor).await", "match database.tx_status(request.key, anchor).await"),
            (read, "let anchor = transact::status_anchor(&mut request, call.memory())?;\n        let database",
             "let anchor = transact::status_anchor(&mut request, call.memory())?;\n        let _place = self.host.node().catalog().database(&call.database).map_err(rtdb_wire::grpc::anomaly)?;\n        let database"),
            ("decoding a receipt anchor reads no database",
             "request.anchor.take().map(|anchor| decode_anchor(anchor, memory)).transpose()",
             "request.anchor.take().map(|anchor| decode_anchor(anchor, memory)).transpose().and_then(resolve_place)"),
            ("an admitted receipt read checks its attachment before and after the read",
             ".tx_status(&key, anchor.as_ref(), ports.cancellation)\n            .await?;\n        self.check_still_attached()?;",
             ".tx_status(&key, anchor.as_ref(), ports.cancellation)\n            .await?;"),
            ("the anchor chooses the shard of an unscoped receipt only; a scoped receipt is never anchored",
             "(Self::Scoped { .. }, Some(_)) => Err(", "(Self::Scoped { writer, scope }, Some(_)) => Ok(writer.tx_status_scoped(key, &scope, cancellation).await?).or(Err("),
            ("an anchored receipt is read at the shard owning the anchor's place in the current lineage",
             "self.tx_status_at_via(key, place, route).await", "self.tx_status(key).await"),
            ("the placed attachment routes a native anchored receipt read",
             "self.handle.tx_status_anchored_via(key, anchor, self.anchor_route()).await",
             "self.handle.tx_status_anchored_via(key, anchor, None).await"),
        ):
            self.check_rejected_replacements(shell, law, original, (replacement,))

    def test_a_placed_write_keeps_its_admission_and_routing(self):
        shell = "view-cache"
        self.check_rejected_replacements(
            shell, "the Multi writer admits ordinary requests and submits them to its database under cancellation",
            "cancellation.run_until_cancelled(self.0.placed.serve(async {\n            self.0.placed.transact(request).await\n        }))",
            ("cancellation.run_until_cancelled(self.0.placed.transact(request))",))
        self.check_rejected_replacements(
            shell, "the placed attachment submits the admitted ordinary request with its routing authority",
            "self.handle.transact_via(request, self.anchor_route()).await",
            ("self.handle.transact_via(request, None).await",))

    def test_home_s_mark_replaces_the_idle_markers_and_v5_prime_reads_it(self):
        shell = "home-mark"
        forbidden = (
            ("no shard writer or home appends an idle marker, and no replay or read knows one (SHARD-v2 §3)",
             "    pub async fn settle(&mut self) -> Result<()> {", "    pub async fn mark_idle(&mut self) -> Result<()> {"),
            ("no shard lane or writer runs an idle timer: nothing is written while idle (SHARD-v2 §3)",
             "    let mut pushed = routes.home().pushed();\n",
             "    let mut cover_due = tokio::time::interval(std::time::Duration::from_millis(100));\n    let mut pushed = routes.home().pushed();\n"),
            ("a database of one stream writes no Mark (SHARD-v2 §9): only home's own Mark writer builds the record",
             "pub(super) async fn admit_schemas(&mut self, writer_epoch: AppendAuthority) -> Result<()> {",
             "pub(super) async fn admit_schemas(&mut self, writer_epoch: AppendAuthority) -> Result<()> {\n        let _ = ShardRecord::Mark { w: 0 };"),
        )
        for law, original, replacement in forbidden:
            self.check_forbidden_replacements(shell, law, original, (replacement,))
        v5 = "V5': a shard is complete through v iff it reaches min(last_grant, v) in the earliest Mark's vector"
        earliest = "V5': the Mark that decides v is the earliest with w at or above v"
        frontier = "V5': the frontier is the highest min(w, lowest reach of a shard behind its last grant) over the Marks, never below the floor"
        full = "the first Mark is full and so is every K-th"
        for law, original, replacement in (
            (v5, "(*last).min(v)", "*last"),
            (v5, "*reached >= mark.last_grant", "*reached > mark.last_grant"),
            (earliest, "self.vectors.iter().find(|mark| mark.w >= v)", "self.vectors.iter().rev().find(|mark| mark.w >= v)"),
            (earliest, "|mark| mark.w >= v)", "|mark| mark.w > v)"),
            (frontier, "behind.min(mark.w)", "behind"),
            (frontier, ".unwrap_or(Version(0)).max(floor)", ".unwrap_or(Version(0))"),
            ("a reader starting at a root needs no scan to genesis: Marks count from the first full one, and the root's vector ends the list",
             "let Some(held) = vector.as_mut() else { continue };", "let held = vector.get_or_insert_with(BTreeMap::new);"),
            ("the follower's merge takes home's Marks from its log and the newest its placement map folded",
             "Marks::read(&home, MarkVector::of_placement(&placement))", "Marks::default()"),
            ("a follower's read across shards is complete through the frontier home's Mark proves, never through the lowest stream",
             "marks.frontier(&reached, rtdb_value::coord::Version(0)).0", "reached.values().map(|reached| reached.0).min().unwrap_or(0)"),
            ("a Mark is no frame of home's stream: it never stands in for home's own copy",
             "let last = self.frames.iter().rev().find(|frame| !matches!(&frame.record, Record::Shard(ShardRecord::Mark { .. })));",
             "let last = self.frames.last();"),
            (full, "self.since_full.is_none_or(|since| since + 1 >= MARK_FULL_EVERY)", "self.since_full.is_some_and(|since| since + 1 >= MARK_FULL_EVERY)"),
            (full, "since + 1 >= MARK_FULL_EVERY", "since + 1 > MARK_FULL_EVERY"),
            ("a delta lists only the shards whose last grant changed",
             "if full || self.listed.get(&shard) != Some(&version) {", "if true {"),
            ("a Mark lists no grant of home's own stream, which its log orders: home is listed only where it owes a copy",
             "        if shard != ShardId::HOME {\n            vector.insert(shard, head);", "        if true {\n            vector.insert(shard, head);"),
            ("a shard the old home may have granted above what this one reads is listed at the old lease's bound",
             "for (&shard, &floor) in &state.own.unknown_through {", "for (&shard, &floor) in &BTreeMap::<ShardId, Version>::new() {"),
            ("a Mark lists each predicted participant but the coordinator at v until its copy lands",
             "!open.copied.contains(participant))\n                .map(|&shard| (*v, MarkGrant", ")\n                .map(|&shard| (*v, MarkGrant"),
            ("a delta lists a transaction's participants once, a full Mark every open transaction's",
             ".filter(|(v, _)| all || !listed.contains(v))", ".filter(|(v, _)| true)"),
            ("a full Mark replaces the vector a root checkpoint carries, a delta sets the shards it lists",
             "        if last_grant.is_full() {\n            self.last_grants.clear();\n        }\n", ""),
            ("a Mark is written at lease extension, and the lease is durable with it before any grant above it",
             "self.write_mark(Some(lease)).await", "self.write_mark(None).await"),
            ("on demand a reader's ask waits for a durable Mark at or above its version, clamped to what was granted",
             "let through = through.min(state.sequencer.last());", "let through = through;"),
            ("one Mark is in flight at a time: every trigger inside it is coalesced into it",
             "        if state.marks.in_flight() {\n            return Err(mark_in_flight());\n        }\n", ""),
            ("the backstop runs only while a registration is live and ends with the last one",
             "if state.marks.live(Instant::now()) == 0 {", "if state.marks.live(Instant::now()) == usize::MAX {"),
            ("the backstop writes only while some grant is unaccounted for",
             "state.marks.unaccounted(&vector, &state.xacts)\n                };", "{ let _ = &vector; true }\n                };"),
            ("a reseated home takes its open transactions from the Marks of its log, from the newest full one",
             ".skip(newest_full.unwrap_or(0))", ".skip(0)"),
            ("a reseated home decides a transaction its log holds no Xact for by its coordinator's stream, never by voiding it",
             "self.install_end(coordinator, u64::MAX).await?;", "let _ = coordinator;"),
            ("home's own stream decides home's completeness: the Mark after home's copy retracts home's owed entry",
             "let retract = !full && self.home_owed && !xacts.lists_owed(ShardId::HOME);", "let retract = false;"),
            ("the backstop owes the Mark that retracts home's owed entry",
             "\n            || (self.home_owed && !xacts.lists_owed(ShardId::HOME))", ""),
            ("a delta lists a shard no grant of which is left at version 0, so a stale entry never outlives its release",
             "self.listed.keys().filter(|shard| !vector.contains_key(shard))", "self.listed.keys().filter(|shard| false)"),
            ("a Mark lists a shard's granted and unwritten versions (outstanding), which only a release or a fence drops",
             "if let Some(&last) = outstanding.last() {", "if let Some(&last) = None::<&Version> {"),
            ("a released grant's frame can never land: a frame is admitted only at a version still outstanding to its shard",
             "if !outstanding.is_some_and(|outstanding| outstanding.contains(&frame.version)) {", "if false {"),
            ("a Mark owes a predicted participant until its copy lands, the coordinator excepted",
             "open.coordinator != shard && open.participants.contains(&shard) && !open.copied.contains(&shard))",
             "open.coordinator != shard && open.participants.contains(&shard))"),
            ("a renewal keeps a registration home holds, and only an unknown id takes a new one",
             "let renewed = held.filter(|id| state.marks.attached.contains_key(id));", "let renewed = None::<u64>;"),
            ("every call that names a registration extends its lease by ATTACH_TTL and appends nothing",
             "state.marks.attached.insert(id, now + ATTACH_TTL);", "state.marks.attached.insert(id, now);"),
            ("home registers a reader through the shard port with the lease of its marks ledger",
             "Ok(home.register_lease(held))", "Ok(Registration { id: 0, ttl: std::time::Duration::MAX })"),
            ("a shard's own-log port registers a reader with home",
             "self.home().register(held).await }", "Ok(Registration { id: 0, ttl: std::time::Duration::MAX }) }"),
            ("the unpublished gate passes a registration through to its port",
             "self.port.register(held).await }", "Ok(Registration { id: 0, ttl: std::time::Duration::MAX }) }"),
            ("a registration renews through its port every third of the lease home answered",
             "let period = (first.ttl / 3).clamp(", "let period = (first.ttl * 3).clamp("),
        ):
            self.check_rejected_replacements(shell, law, original, (replacement,))

    def test_home_failover_registers_every_shard_before_it_grants_and_keeps_only_valid_frames(self):
        shell = "home-failover"
        keys = [law for check in json.loads((RULES / f"{shell}.json").read_text())["checks"] for law in check["require"]]

        def law(prefix):
            matches = [key for key in keys if key.startswith(prefix)]
            self.assertEqual(len(matches), 1, prefix)
            return matches[0]

        valid = law("V9': a frame the old home granted is valid only at or below")
        epoch = law("V9': a frame of an older home epoch is admitted only for a shard other than home")
        voided = law("V9': a frame of a transaction the new home voided")
        holds = law("V9': home grants nothing while some shard has not registered")
        registered = law("V9': a shard registers by being taken out")
        successor = law("V9': a successor drops the beacon")
        straggler = law("V9': a straggler is the shard still awaited")
        resumed = law("V9': a resumed home awaits every shard")
        waits = law("V9': a grant waits while a shard has not registered")
        refused = law("V9': a new grant of an older home epoch stays refused")
        follows = law("V9': a shard registers with the home its port turns to")
        fails_over = law("V9': a failed-over shard's successor registers")
        lands_first = law("V9': a frame of an older home epoch lands before")
        wakes = law("V9': a woken shard registers its epoch")
        arms = law("V9': the gating globals the old home never committed arm")
        committed = law("V9': a gating global the readback finds is committed")
        rebuilt = law("V9': a resume's gating set is the assigned")
        reads_back = law("V9': the new home reads back the old home's possibly-landed")
        reseated = law("V9': a reseated home resumes with the visible-class globals")
        writer = law("V9': a shard refuses a new grant of an older home epoch than the one it registered")
        for law_text, original, replacement in (
            (valid, "if version > self.lease_v {", "if version >= self.lease_v {"),
            (valid, "if version > self.lease_v {", "if false {"),
            (valid, "if time.is_some_and(|time| time > self.lease_t) {", "if time.is_some_and(|time| time >= self.lease_t) {"),
            (valid, "if time.is_some_and(|time| time > self.lease_t) {", "if false {"),
            (valid, "find(|global| **global < version)", "find(|global| **global > version)"),
            (epoch, "batch.home_epoch < home && batch.shard != ShardId::HOME", "batch.home_epoch != home"),
            (epoch, "meta.shard_placement().epoch(batch.shard) != Some(batch.epoch)", "meta.shard_placement().epoch(batch.shard) == Some(batch.epoch)"),
            (epoch, "frame.version <= previous", "frame.version < previous"),
            (voided, "self.xacts.end(Version(*v)) == Some(XactEnd::Void)", "self.xacts.end(Version(*v)) != Some(XactEnd::Void)"),
            (holds, "{ !self.awaiting.is_empty() }", "{ false }"),
            (registered, "if registered {", "if false {"),
            (successor, "Some(batch.epoch) != epoch", "Some(batch.epoch) == epoch"),
            (successor, "self.release(shard, &released);", "let _ = &released;"),
            (successor, "self.owe_beacon(&mut state, shard)?;", "let _ = &mut state;"),
            (successor, "self.registered(shard);", "let _ = shard;"),
            (straggler, "Err(_) => Ok(self.unregistered())", "Err(_) => Ok(Vec::new())"),
            (resumed, "!placement.ranges_of(*shard).is_empty()", "true"),
            (resumed, "placement.epoch(*shard).is_some() &&", ""),
            (resumed, "failover::Takeover::new(Version(lease.through_version)", "failover::Takeover::new(Version(u64::MAX)"),
            (waits, "if state.registry.holds() {\n                    break 'step false;", "if false {\n                    break 'step false;"),
            (waits, "if state.registry.holds() {\n                    break 'step (None, false);", "if false {\n                    break 'step (None, false);"),
            (refused, "home_epoch == home &&", "home_epoch <= home &&"),
            (follows, "home.registered(self.shard);", "let _ = &home;"),
            (fails_over, "home.successor_registered(shard)?;", ""),
            (lands_first, "if owing.owes && batch.home_epoch >= home.home_epoch().await? {", "if owing.owes {"),
            (wakes, "home.registered(shard);\n            sharded.writers.insert(shard, writer);", "sharded.writers.insert(shard, writer);"),
            (arms, ".filter(|version| *version > installed) {", ".filter(|version| *version > Version(u64::MAX)) {"),
            (arms, "armed.insert(version, Reach::Visible);\n            lost_globals.insert(version, LostGlobal { after: installed });", "lost_globals.insert(version, LostGlobal { after: installed });"),
            (arms, "lost_globals.insert(version, LostGlobal { after: installed });\n        }\n        let takeover", "}\n        let takeover"),
            (committed, "takeover.committed(version);", "let _ = takeover;"),
            (rebuilt, ".filter(|version| !landed.contains(version))", ".filter(|version| landed.contains(version))"),
            (rebuilt, "self.gating = assigned.into_iter()", "self.gating = Vec::<Version>::new().into_iter()"),
            (reads_back, "Arc::clone(self).recover_lost().await;", "let _ = Arc::clone(self);"),
            (reseated, "resume.gating_over(previous.uncommitted_globals(), &log.frames())?", "resume.gating_over([], &log.frames())?"),
            (writer, "self.home_epoch = self.home_epoch.max(home_epoch);", "self.home_epoch = home_epoch;"),
            (writer, "(grant.shard, grant.epoch, grant.home_epoch) != (self.shard, self.epoch, self.home_epoch)",
             "(grant.shard, grant.epoch) != (self.shard, self.epoch)"),
        ):
            self.check_rejected_replacements(shell, law_text, original, (replacement,))
        self.check_rejected_replacements(
            "version-lease", "an owed beacon takes a fresh version and is mailed under the shard's current epoch and this home's",
            "let version = self.take(state, seat, super::GlobalGate::Owner, &ask, false)?[0].version;",
            ("let version = Version(0);",))
        self.check_rejected_replacements(
            "shard-fence", "admit_batch refuses a batch whose epochs are not current, stale",
            "return state.admit_granted_before(meta, batch);", ("return Ok(());",))

    def test_the_version_lease_and_the_beacon(self):
        shell = "version-lease"
        for law, original, replacement in (
            ("check_lease admits a grant only within the lease home holds, and refuses it before the first",
             "last <= lease.through && time <= lease.time", "time <= lease.time"),
            ("home holds the larger of each bound of the leases committed", "lease.through.max(through)", "through"),
            ("the beacon takes a fresh version under a lease of this home's and is owed to every own-log shard",
             "self.ensure_lease().await?;", ""),
            ("a landed frame above the old lease clears the unknown floor", "frame.version > *floor", "frame.version >= *floor"),
            ("frames given back are owed again ahead of anything owed since",
             "let later = std::mem::replace(mail, batches);\n        mail.extend(later);", "mail.extend(batches);"),
            ("a grant to a shard writing its own log is checked against the lease before it is taken",
             "self.check_lease(state, &grants)?;", "let _ = &grants;"),
            ("home takes a lease only once its record committed in home's log",
             "self.own.leased(Version(*lease_v), Timestamp(*lease_t));", "let _ = (lease_v, lease_t);"),
            ("a home over a lease takes every own-log shard as unknown through it",
             "(shard, Version(lease.through_version))", "(shard, Version(0))"),
            ("a batch is admitted only above the last version of its stream", "frame.version <= previous", "frame.version < previous"),
            ("home's log admits no frame of a shard other than home",
             "if batch.shard != ShardId::HOME {", "if false {"),
        ):
            self.check_rejected_replacements(shell, law, original, (replacement,))

    def test_the_copied_adopted_tail_and_the_merge_back(self):
        shell = "copied-tail"
        merge = "the merge back copies the frames it applies, read from its own log, up to the Place"
        for law, original, replacement in (
            ("a copied Adopted folds only the giver frames at or below its Place",
             "if held <= place {", "if true {"),
            ("each adopted frame folds at its own version above the head, restricted to home's places",
             "|at| placement.owner(at).shard == ShardId::HOME", "|_| true"),
            ("a copied frame carries its version ahead of its body and decodes back to it",
             "version.0.to_be_bytes()", "version.0.to_le_bytes()"),
            ("copied_frame refuses a non-Beacon record with sections, so a copied frame never drops a record",
             "if *record != Record::Beacon {", "if false {"),
            ("a unit test pins that copied_frame refuses a record with sections and round-trips a Beacon with sections",
             "assert_eq!(copied_frame(Version(4), &place, &window).unwrap_err().code.name, SHARD_COPIED_FRAME_AMBIGUOUS);",
             "let _ = copied_frame(Version(4), &place, &window);"),
            ("a unit test pins that decode_copied inverts copied_frame on records, beacons and sections entries",
             "assert_eq!(decode_copied(&bytes).unwrap(), (version, record, sections));",
             "let _ = decode_copied(&bytes);"),
            (merge, "giver.head().catalog().frontier(), handoff.place",
             "Version(0), handoff.place"),
            ("the giver's database is disposed of only after its Adopted and Stream nil are durable",
             "    home.begin_global(Record::Shard(ShardRecord::Stream { shard, database: uuid::Uuid::nil() }))?.commit().await?;\n"
             "    // The giver is the only copy of the carries until home's root holds them: it is disposed of only once they are durable.\n    if !carries_durable {\n        return Err(Anomaly::from_code(crate::multi::shard::errors::TOPOLOGY_INVALID,\n            \"The giver's database is disposed of only once the carries it handed home are durable\"));\n    }\n    databases.dispose(port.database()).await?;",
             "    databases.dispose(port.database()).await?;\n"
             "    home.begin_global(Record::Shard(ShardRecord::Stream { shard, database: uuid::Uuid::nil() }))?.commit().await?;\n"
             "    // The giver is the only copy of the carries until home's root holds them: it is disposed of only once they are durable.\n    if !carries_durable {\n        return Err(Anomaly::from_code(crate::multi::shard::errors::TOPOLOGY_INVALID,\n            \"The giver's database is disposed of only once the carries it handed home are durable\"));\n    }\n"),
            ("a failover takes the own database over before home's fence",
             "let log = databases.take_over(database).await?;", "let log = databases.open(database).await?;"),
            ("only a prepared database no Stream names is disposed of",
             "        if named.contains(&database) {\n            continue;\n        }\n", ""),
        ):
            self.check_rejected_replacements(shell, law, original, (replacement,))

    def test_the_follower_s_merge_across_logs(self):
        shell = "stream-merge"
        for law, original, replacement in (
            ("a stream is complete through its last frame or its newest fence",
             "map_or(Version(0), |frame| frame.version)", "map_or(Version(u64::MAX), |frame| frame.version)"),
            ("the frontier is the least completeness of the streams, never below after",
             "marks.frontier(&reached, after)", "marks.frontier(&reached, Version(0))"),
            ("the frontier is the least completeness of the streams, never below after",
             "read.reached().max(after)", "read.reached()"),
            ("the frontier is the least completeness of the streams, never below after",
             "reads.iter().filter(|read| selected(&read.shard))", "reads.iter()"),
            ("a merge over some streams delivers only the frames of the streams it selects (SHARD-v2 R58)",
             "if !selected(&read.shard) { continue; }", ""),
            ("a feed over the places of some owners reads only those owners' own logs, home's always (SHARD-v2 R58)",
             ".filter(|shard| scope.is_none_or(|scope| scope.contains(shard)))", ""),
            ("a stream out of version order is refused",
             "pair[0].version >= pair[1].version", "pair[0].version > pair[1].version"),
            ("only frames above after and at or below the frontier are delivered, sorted by version",
             "after < frame.version && frame.version <= frontier", "after < frame.version"),
            ("two streams at one version are refused",
             "if frames.windows(2).any(|pair| pair[0].1.version == pair[1].1.version) {", "if false {"),
            ("only a Place that raises a shard's held epoch fences it", "epoch > held", "epoch >= held"),
            ("the follower reads every Place of home's stream for the fences and gives each stream its own",
             "fenced.get(&shard).copied().unwrap_or(Version(0))", "Version(u64::MAX)"),
            ("a feed takes each committed transaction's writes once, every participant's from the coordinator's Xact and never from a copy",
             "outcome: XactOutcome::Commit, writes, .. }) = &frame.record {", "outcome: XactOutcome::Refuse, writes, .. }) = &frame.record {"),
            ("a feed takes each committed transaction's writes once, every participant's from the coordinator's Xact and never from a copy",
             ".filter(|write| !write.payload.is_empty())", ""),
        ):
            self.check_rejected_replacements(shell, law, original, (replacement,))

    def test_home_fences_a_shard_epoch_at_its_append(self):
        shell = "shard-fence"
        for law, original, replacement in (
            ("a batch or grant is current only under the placement map's epoch and home's epoch, home's own under the writer epoch",
             "meta.shard_placement().epoch(shard) == Some(epoch)", "meta.shard_placement().epoch(shard) >= Some(epoch)"),
            ("admit_batch refuses a batch whose epochs are not current, stale",
             "if !Self::current(state, meta, batch.shard, batch.epoch, batch.home_epoch) {", "if false {"),
            ("a refused batch answers its refusal and appends nothing of itself",
             "                    drop(reply.send(Err(error)));\n                    continue;",
             "                    drop(reply.send(Err(error)));"),
            ("a group checks each batch under the placement map its own accepted Place records leave",
             "Self::admit_batch(&state, group_meta.as_ref().unwrap_or(&state.meta), &batch)",
             "Self::admit_batch(&state, &state.meta, &batch)"),
            ("the fence places the shard's ranges under epoch + 1 and drops its outstanding versions at or below the fence",
             "outstanding.retain(|version| *version > fenced.through);", "outstanding.retain(|_| true);"),
            ("a Place below the shard's current epoch is refused and any other sets it",
             "is_some_and(|current| epoch < *current)", "is_some_and(|_| false)"),
            ("a shard writer re-admits a stale batch only once caught up and not fenced, else fails it for good",
             "Ok(()) => !self.fenced(),", "Ok(()) => true,"),
        ):
            self.check_rejected_replacements(shell, law, original, (replacement,))

    def test_every_exit_after_a_cross_shard_grant_appends_its_xact(self):
        shell = "xact-refuse"
        law = "every exit after a cross-shard grant appends its Xact, a Refuse where it does not commit"
        refuse = "return Err(self.refuse_granted(&granted, transaction, participants, error).await);"
        unrefused = "return Err(error);"
        take = "if let Err(error) = self.take_granted(&granted).await {\n            "
        check = "if let Err(error) = self.check_grant(&grant) {\n            "
        framed = "let error = Anomaly::from_code(rtdb_fold_persisted::errors::TRANSACTION_ORDER, \"A cross-shard grant is framed\");\n            "
        helper = "let refuse = xact_record(v, transaction, self.shard, XactOutcome::"
        tail = "&[], participants);\n        let batch = FrameBatch { terms: Default::default(), shard: self.shard, epoch: self.epoch, home_epoch: self.home_epoch,\n            frames: vec![ShardFrame::record(xact_at, refuse)]"
        for original, replacement in (
            # One mutant per exit between the grant and the decision: each leaves its transaction held.
            (take + refuse, take + unrefused),
            (check + refuse, check + unrefused),
            (framed + refuse, framed + unrefused),
            # The helper appends a refusal, once, through the port.
            (helper + "Refuse, " + tail, helper + "Commit, " + tail),
            ("match self.port.submit(batch).await {\n            Ok(Some(_)) => {}", "match self.port.submit(batch).await.map(|_| None::<()>) {\n            Ok(Some(_)) => {}"),
            ("        cause\n    }", "        Anomaly::from_code(rtdb_fold_persisted::errors::TRANSACTION_ORDER, \"refused\")\n    }"),
        ):
            self.check_rejected_replacements(shell, law, original, (replacement,))

    def test_an_abandoned_transaction_s_refuse_that_does_not_land_is_reported(self):
        shell = "xact-refuse"
        law = "an abandoned transaction's Refuse that does not land is warned of, and leaves the writer uncertain unless home refused it definitely"
        lost = "\"A refusing Xact of an abandoned transaction did not land\");\n                "
        for original, replacement in (
            ("an abandoned transaction\");\n                self.uncertain = true;", "an abandoned transaction\");\n                self.uncertain = false;"),
            (lost + "self.uncertain |= !is_definite(&error);", lost + "self.uncertain |= false;"),
            ("Ok(None) => {\n                tracing::warn!(shard = self.shard.0, v = v.0, \"Home appended no refusing Xact of an abandoned transaction\");",
             "Ok(None) => {"),
        ):
            self.check_rejected_replacements(shell, law, original, (replacement,))

    def test_the_v6_prime_gate_narrows_place_and_stream_batches_windows_and_spares_retention(self):
        shell = "global-gate"
        for law, original, replacements in (
            ('a Place gates only the shard it gives to and the owners of the ranges it moves, never home',
             'Some(Reach::Shards(std::iter::once(*shard).chain(givers).filter(|shard| *shard != ShardId::HOME).collect()))',
             ('Some(Reach::Visible)', 'Some(Reach::Shards(std::iter::once(*shard).chain(givers).collect()))',)),
            ('a Stream and a Prepare gate only the shard they name',
             'Record::Shard(ShardRecord::Stream { shard, .. } | ShardRecord::Prepare { shard, .. }) => Some(Reach::Shards(BTreeSet::from([*shard]))),',
             ('Record::Shard(ShardRecord::Stream { shard, .. } | ShardRecord::Prepare { shard, .. }) => Some(Reach::Visible),',)),
            ("a shard's failover, the Place that bumps its epoch over the ranges it holds, gates nobody",
             'if placement.epoch(*shard).is_some_and(|current| current.checked_add(1) == Some(*epoch)) && held == *places {\n                return None;\n            }',
             ('if false && held == *places {\n                return None;\n            }', 'if placement.epoch(*shard).is_some_and(|current| current.checked_add(1) == Some(*epoch)) && held == *places {\n                return Some(Reach::Visible);\n            }',)),
            ('a version lease, a retention-only record and every other shard record gate nobody, and only a visible-class record gates every shard',
             'Record::Shard(_) => None,\n        _ => rtdb_tx::log_entry::gates_shard_grants(&probe(record, sections)).unwrap_or(true).then_some(Reach::Visible),',
             ('Record::Shard(_) => Some(Reach::Visible),\n        _ => rtdb_tx::log_entry::gates_shard_grants(&probe(record, sections)).unwrap_or(true).then_some(Reach::Visible),', 'Record::Shard(_) => None,\n        _ => Some(Reach::Visible),',)),
            ('a global record home begins takes its reach from its class',
             'let reach = gate.then(|| reach_of(state.meta.shard_placement(), &record, &sections)).flatten();',
             ('let reach = gate.then_some(Reach::Visible);',)),
            ("home's global asks wait for a gate window to open",
             'let windowed = ask.shard == ShardId::HOME && ask.asks.iter().any(|ask| ask.global) && !state.window_may_open();',
             ('let windowed = false;',)),
            ('a gate window opens once the gap passed or no other shard holds a grant',
             'fn window_may_open(&self) -> bool { self.armed.may_open(self.others_busy()) }',
             ('fn window_may_open(&self) -> bool { true }',)),
            ('only a grant in flight to a shard other than home is held back by a window',
             'self.outstanding.iter().any(|(shard, versions)| *shard != ShardId::HOME && !versions.is_empty())',
             ('self.outstanding.iter().any(|(shard, versions)| !versions.is_empty())',)),
            ('every sequencer round shortens the gap',
             'state.armed.tick();',
             ('',)),
            ('a retention-only global never waits for a gate window',
             'if !visible {\n            return Ok(());\n        }',
             ('if false {\n            return Ok(());\n        }',)),
            ('a visible-class global begun through sections waits until a window may open',
             'if self.lock().window_may_open() {\n                return Ok(());\n            }',
             ('if true {\n                return Ok(());\n            }',)),
            ("a home batch's asks are granted together, at consecutive versions",
             'let grants = match self.take(&mut state, seat, gate, &requests, true) {',
             ('let grants = match self.take(&mut state, seat, gate, &requests[..1], true) {',)),
            ('home has no gating version',
             'if shard == ShardId::HOME {\n            return None;\n        }',
             ('if false {\n            return None;\n        }',)),
            ('a visible-class record reaches every shard and a scoped one the shards it names',
             'Reach::Visible => true,\n            Reach::Shards(shards) => shards.contains(&shard),',
             ('Reach::Visible => true,\n            Reach::Shards(shards) => true,', 'Reach::Visible => false,\n            Reach::Shards(shards) => shards.contains(&shard),',)),
            ('only the last visible-class global closes a gate window',
             'if was_open && !self.window_open() {\n            self.closed_at = Some(self.rounds);\n        }',
             ('if false {\n            self.closed_at = Some(self.rounds);\n        }',)),
            ('a gate window is open while a visible-class global is uncommitted',
             'self.versions.values().any(|reach| *reach == Reach::Visible)',
             ('!self.versions.is_empty()',)),
            ('the gap is over once gate_window_gap rounds passed since the last window closed',
             'self.closed_at.map_or(true, |closed| self.rounds.saturating_sub(closed) >= self.gap)',
             ('self.closed_at.map_or(true, |closed| self.rounds.saturating_sub(closed) >= 0)', 'self.closed_at.map_or(true, |closed| self.rounds.saturating_sub(closed) > self.gap)',)),
            ('a window joins the open one, or opens after the gap, or when nobody is held',
             'self.window_open() || !busy || self.gap_elapsed()',
             ('self.window_open() || !busy', 'self.window_open() || !busy || true',)),
            ('the default gate_window_gap is ten rounds',
             'pub const GATE_WINDOW_GAP: u64 = 10;',
             ('pub const GATE_WINDOW_GAP: u64 = 0;',)),
        ):
            self.check_rejected_replacements(shell, law, original, replacements)

    def test_the_global_record_gate_holds_for_other_shards_and_never_for_home(self):
        shell = "global-gate"
        grant_wait = ("                let held = state.xacts.holds(ask.shard);\n"
                      "                if !held && !windowed && !state.armed.gates(ask.shard) {\n"
                      "                    let seat = Seat { shard: ask.shard, epoch: ask.epoch };\n"
                      "                    let grants = match")
        home_gate = ("                let gate = if ask.shard == ShardId::HOME {\n                    GlobalGate::Owner\n"
                     "                } else {\n                    GlobalGate::Shard { uncommitted: state.armed.oldest_for(ask.shard) }\n"
                     "                };\n                // V6′: home's global asks")
        for law, original, replacement in (
            ("home's grants take the owner gate and another shard's wait while a global record is armed",
             grant_wait, grant_wait.replace("!state.armed.gates(ask.shard)", "true")),
            ("home's grants take the owner gate and another shard's wait while a global record is armed",
             home_gate, home_gate.replace("ask.shard == ShardId::HOME", "false")),
            ("home's gate has no ceiling and another shard's stops below the oldest uncommitted global record",
             "Self::Shard { uncommitted: Some(global) } => Some(Version(global.0.saturating_sub(1))),",
             "Self::Shard { uncommitted: Some(global) } => Some(global),"),
            ("every committed global above the shard's mark ships and a global is kept until every placed shard applied it",
             ".map(|shard| state.globals_applied.get(&shard).copied().unwrap_or(Version(0)))",
             ".filter_map(|shard| state.globals_applied.get(&shard).copied())"),
            ("home's own write that may write a global record arms its versions", "if ask.global {", "if false {"),
            ("each appended frame of home's settles its version and a committed global that ships joins the shipped list",
             "if ships {", "if false {"),
            ("a shard writer folds the shipped global records before it decides at its grant",
             "        self.take_granted(&granted).await?;\n        let buffers", "        let buffers"),
            ("every granted version of a decision that does not append is released",
             "Ok(Decision::Answer(receipt)) => {\n                    released.push(grant.version);",
             "Ok(Decision::Answer(receipt)) => {"),
            ("a possibly-landed home global keeps its version gating until recovery",
             "resumed |= state.settle_begun([*version]);", "resumed |= state.settle_home([*version]);"),
            ("a possibly-landed home global keeps its version gating until recovery",
             "state.lost_globals.insert(*version, LostGlobal { after });\n                                lost = true;",
             "lost = true;"),
            ("home reads back each lost global of its own above its stream's head before the lost group, and recovers it",
             "let read = self.log.stream_end(ShardId::HOME, after).await;", "let read = self.log.stream_end(ShardId::HOME, Version(u64::MAX)).await;"),
            ("home reads back each lost global of its own above its stream's head before the lost group, and recovers it",
             "Ok(frames) => state.recovered_global(version, frames.into_iter().find(|frame| frame.version == version)),",
             "Ok(_) => state.recovered_global(version, None),"),
            ("a recovered home global leaves the gate, and a landed one that ships joins the shipped list in version order",
             "if ships_to_shards(&frame.record, &frame.sections) && !self.globals", "if false && !self.globals"),
            ("a recovered home global leaves the gate, and a landed one that ships joins the shipped list in version order",
             "        self.settle_home([version]);\n    }\n\n    /// Records that `shard`'s stream holds", "    }\n\n    /// Records that `shard`'s stream holds"),
            ("a recovered home global leaves the gate, and a landed one that ships joins the shipped list in version order",
             "let at = self.globals.partition_point(|global| global.version < version);", "let at = self.globals.len();"),
            ("home recovers its lost globals as it recovers its lost copies",
             "state.xacts.lost().is_empty() && state.lost_globals.is_empty()", "state.xacts.lost().is_empty()"),
        ):
            self.check_rejected_replacements(shell, law, original, (replacement,))

    def test_home_s_log_keeps_version_order_along_each_stream(self):
        shell = "stream-order"
        for law, original, replacement in (
            ("a frame is admitted only above the last version appended for its own stream",
             "if previous.is_some_and(|previous| frame.version <= previous) {", "if false {"),
            ("a frame is admitted only above the last version appended for its own stream",
             "let mut previous = state.streams.get(&batch.shard).copied();", "let mut previous = Some(state.appended);"),
            ("home's batch above a begun global record outside the group is deferred",
             "&& state.begun.range(..first.version).any(|begun| !in_group.contains(begun))", "&& false"),
            ("a group lands in version order", "        frames.sort_by_key(|(version, ..)| *version);\n", ""),
            ("a nonzero offset sets OFFSET, a negative one NEGATIVE, over its unsigned magnitude",
             "if offset < 0 { tag |= NEGATIVE; }", "if offset != 0 { tag |= NEGATIVE; }"),
            ("a sign with no offset and a zero magnitude are refused",
             "(false, true) => return Err(malformed()),", "(false, true) => 0,"),
            ("a stream's index refuses a frame not above its last in both coordinates",
             "lsn <= at || version <= last", "version <= last"),
            ("at one shard only home's aligned nonnegative offset is accepted",
             "if self.offset >= 0 && self == Self::aligned(self.offset) {", "if self == Self::aligned(self.offset) {"),
        ):
            self.check_rejected_replacements(shell, law, original, (replacement,))

    def test_a_split_s_handoff_gives_the_receiver_the_giver_s_state(self):
        shell = "split-handoff"
        adopt_guard = ("    if receiver.adopted(handoff.place) {\n        return Ok(None);\n    }\n"
                       "    adopt_tail(home.complete_through(handoff.giver, handoff.place),")
        for law, original, replacement in (
            ("a shard routes only the work whose anchor the placement map gives it",
             "let owner = placement.owner(request.anchor);\n        if owner.shard != self.shard {",
             "let owner = placement.owner(request.anchor);\n        if false {"),
            ("a receiver adopts once, and only once the giver is complete through the Place",
             adopt_guard, adopt_guard.replace("home.complete_through(handoff.giver, handoff.place)", "true")),
            ("a receiver adopts only a giver complete through the Place, in process or over the wire",
             "    if !complete {\n        return Err(Anomaly::from_code(crate::multi::shard::errors::GIVER_INCOMPLETE,",
             "    if false {\n        return Err(Anomaly::from_code(crate::multi::shard::errors::GIVER_INCOMPLETE,"),
            ("the receiver takes the giver's frames in (frontier, Place] with home's global records and copies them",
             "global_records(home_log, frontier.max(applied), handoff.place).await?", "Vec::new()"),
            ("a merge takes the tail only once the giver is complete through the Place",
             "if !home.complete_through(shard, handoff.place) {", "if false {"),
            ("a tail holding a transaction at or below the head is refused before anything is applied",
             "frame.version <= applied && holds_transaction(&frame.sections)", "false"),
            ("Adopted is appended once per Place",
             "        if self.adopted(place) {\n            return Ok(None);\n        }\n        self.require_placed()?;\n        let floor",
             "        let floor"),
            ("a shard ends only once it owns no place", " || !giver.places().is_empty()", ""),
        ):
            self.check_rejected_replacements(shell, law, original, (replacement,))

    def test_a_claim_across_shards_reads_its_cut_time_and_points_where_they_lie(self):
        shell = "claim-across"
        for law, original, replacement in (
            ("a claim's cut time is read on every placed shard, home and the decider",
             "ReadKey::CutTime { .. } => every.iter().copied().collect(),", "ReadKey::CutTime { .. } => vec![own],"),
            ("a placed row's point is read on the shard owning its place",
             "vec![placement.owner(rtdb_value::id::Place::At(prefix)).shard]", "vec![own]"),
            ("a decision across shards reads every other shard at the version below its own and merges the reads",
             "round.read_across(peers.before.0);", ""),
            ("the peers' version is the one below the decision's",
             "before: Version(version.0.saturating_sub(1))", "before: version"),
            ("the shards' cut times merge by max", "*kept = (*kept).max(time);", ""),
            ("a decision or read over a placed table at N > 1 does not proceed with peers None: it refuses retryably",
             "        require_peers_for(&head, &keys, own)?;\n        let decide = failing_closed(head, own, decide);", "        let decide = failing_closed(head, own, decide);"),
            ("a decision or read over a placed table at N > 1 does not proceed with peers None: it refuses retryably",
             "            require_peers_for(&head, &keys, own)?;\n            let decide = failing_closed(head.clone(), own, decide);", "            let decide = failing_closed(head.clone(), own, decide);"),
            ("a decision or read over a placed table at N > 1 does not proceed with peers None: it refuses retryably",
             "*shard != own && owned.iter().any(&reaches_placed)", "false && owned.iter().any(&reaches_placed)"),
            ("a decision or read over a placed table at N > 1 does not proceed with peers None: it refuses retryably",
             "require_peers_for(&head, more, own)?;", "let _ = more;"),
        ):
            self.check_rejected_replacements(shell, law, original, (replacement,))

    def test_the_x9_floor_advances_within_one_failover_of_a_silent_shard(self):
        shell = "x9-live"
        start = "a seated shard's start replays its stream and catches up on what home owes it before its writer is handed to the task that serves (SHARD-v2 §4 X6, X9)"
        self.check_rejected_replacements(
            shell, start, "    writer.replay_stream(&above, globals, globals_through).await?;\n    writer.catch_up().await?;\n",
            ("    writer.replay_stream(&above, globals, globals_through).await?;\n",
             "    writer.catch_up().await?;\n    writer.replay_stream(&above, globals, globals_through).await?;\n"))
        self.check_rejected_replacements(
            shell, start, "Ok(RunningShard::spawn_flushing(writer, home, seat.database, Some(Flushing {",
            ("Ok(RunningShard::spawn(writer, home, seat.database, Some(Flushing {",))
        reowed = "a successor's registration owes again, under its own epoch, the copies its dead seat was owed, so the X9 floor advances within the failover (SHARD-v2 §4 X6, X9)"
        for original, mutant in (
            ("state.xacts.refused(shard, record, None);", "let _ = record;"),
            ("Record::Beacon | Record::Shard(rtdb_format::log_record::shard::ShardRecord::Copy { .. })", "Record::Beacon"),
            ("copies.extend(batch.frames.iter().map(|frame| frame.record.clone()));", ""),
        ):
            self.check_rejected_replacements(shell, reowed, original, (mutant,))
        detector = "the stall detector answers only the shards an open transaction waited on throughout a whole detection interval (SHARD-v2 §4 X9, §7)"
        for original, mutant in (
            ("tokio::time::sleep(detection).await;", ""),
            ("before.intersection(&after)", "after.intersection(&after)"),
        ):
            self.check_rejected_replacements(shell, detector, original, (mutant,))
        self.check_rejected_replacements(
            shell, "a stalled shard is failed over from its seat, through the one failover keyed by epoch (SHARD-v2 §4 X9, §7)",
            "for shard in home.await_stalled(detection).await {", ("for shard in Vec::<ShardId>::new() {",))
        waits = "an open transaction waits on its unacknowledged participants, then on its coordinator's Xact, then on each copy not durable (SHARD-v2 §4 X9)"
        for original, mutant in (
            ("waiting.insert((open.coordinator, *v));", "let _ = v;"),
            ("} else if open.participants.iter().any(|shard| !open.acked.contains(shard)) {", "} else if false {"),
        ):
            self.check_rejected_replacements(shell, waits, original, (mutant,))

    def test_the_failover_timer_drives_the_stalled_and_registration_rounds(self):
        shell = "x9-live"
        law = ("home's shard runtime tick fails over the shards silent past slot_window_max plus a detection interval, and the shards "
               "unregistered after a home failover, through fail_over_stalled and complete_registration (SHARD-v2 §4 X9, §7)")
        for original, mutant in (
            ("failed.extend(complete_registration(&self.home,", "failed.extend(Vec::<FailedOver>::new()); let _ = (&self.home,"),
            ("failed.extend(fail_over_stalled(&self.home,", "failed.extend(Vec::<FailedOver>::new()); let _ = (&self.home,"),
            ("tokio::time::sleep(self.intervals.detection).await;", ""),
            ("if let Err(error) = self.round().await {", "if let Err(error) = Ok::<(), rtdb_value::error::Anomaly>(()) {"),
        ):
            self.check_rejected_replacements(shell, law, original, (mutant,))
        self.check_rejected_replacements(
            shell, "the shard runtime starts the failover timer once, above one shard, where a node is named and the pool seat candidates are known (SHARD-v2 §4 X9, §7)",
            "super::failover_driver::FailoverDriver::of_node(", ("super::failover_driver::Unstarted::of_node(",))

    def test_seat_failover_chooses_from_pool_membership_by_rendezvous(self):
        shell = "seat-candidates"
        for law, original, mutants in (
            ("seat candidates come from the node's followed pool membership through the writer's port (SHARD-v2 §7)",
             "view.seat_candidates(crate::wall_millis(self.wall.as_ref()))",
             ("view.records().iter().map(|record| &record.node).collect::<Vec<_>>()",
              "view.rank(\"\", 0, None).iter().map(|candidate| &candidate.key.node).collect::<Vec<_>>()")),
            ("seat candidates come from the node's followed pool membership through the writer's port (SHARD-v2 §7)",
             "let Some(view) = self.membership.pool(&self.pool) else { return Vec::new() };",
             ("let view = self.membership.pools().remove(0);",)),
            ("a seat candidate is a live, undrained data-plane node of the pool view (SHARD-v2 §7)",
             ".filter(|candidate| !candidate.record.draining())", ("",)),
            ("a seat candidate is a live, undrained data-plane node of the pool view (SHARD-v2 §7)",
             "self.live_nodes(now)\n            .filter(|candidate| !candidate.record.draining())",
             ("self.records().iter().filter(|record| record.expires_at_millis > now).map(|record| Candidate::of(record.clone())).collect::<Vec<_>>().iter()\n            .filter(|candidate| !candidate.record.draining())",)),
            ("the node's opener hands its writers the pool's seat candidates (SHARD-v2 §7)",
             "ports.seat_candidates = Some(", ("ports.seat_candidates = None; let _ = Some(",)),
            ("a failover round chooses from the port's live nodes and, with none, fails nothing over (SHARD-v2 §7)",
             "let nodes = self.candidates.live();", ("let nodes = seated_nodes(&placement);",)),
            ("a failover round chooses from the port's live nodes and, with none, fails nothing over (SHARD-v2 §7)",
             "if nodes.is_empty() {\n            return Ok(Vec::new());\n        }\n        let seating", ("let seating",)),
            ("the successor is the rendezvous first of the candidates for database, shard and new seat epoch, other than the failed node (SHARD-v2 §7)",
             'let key = format!("{database}/{}/{seat_epoch}", shard.0);',
             ('let key = format!("{database}/{}", shard.0);', 'let key = format!("{database}/{seat_epoch}");')),
            ("the successor is the rendezvous first of the candidates for database, shard and new seat epoch, other than the failed node (SHARD-v2 §7)",
             "rtdb_value::rendezvous::rank(SHARD_FAILOVER_DOMAIN, &key, candidates, |node| node.as_str()).into_iter().find(|node| node.as_str() != failed)",
             ("candidates.first()", "{ let mut sorted: Vec<&String> = candidates.iter().collect(); sorted.sort(); sorted.into_iter().find(|node| node.as_str() != failed) }",
              "rtdb_value::rendezvous::rank(SHARD_FAILOVER_DOMAIN, &key, candidates, |node| node.as_str()).into_iter().next()")),
            ("a failover with no live candidate but the failed node refuses before its intent, takeover and fence (SHARD-v2 §7)",
             "let Some(successor) = node.as_deref() else {", ("let Some(successor) = node.as_deref().or(Some(failed)) else {",)),
        ):
            self.check_rejected_replacements(shell, law, original, mutants)

    def test_a_move_s_participant_hold_serialises_writes_at_the_old_place(self):
        shell = "xact-hold"
        for law, original, replacement in (
            ("a shard is held while an open transaction names it and it has not copied it",
             "self.open.values().any(|open| open.participants.contains(&shard) && !open.copied.contains(&shard))",
             "self.open.values().any(|open| false)"),
            ("a cross-shard write's participants are the owners of every row place it writes and the decider",
             ".map(|place| placement.owner(place).shard).collect();", ".map(|_| self.shard).collect();"),
            ("a grant carries the copies home appended on the shard's behalf above its applied version",
             "matches!(frame.record, Record::Shard(ShardRecord::Copy { .. }))", "false"),
            ("a placement record never lands inside a transaction that holds a shard it involves: a Place is refused while its receiver, home or a giver is held",
             "if involved.into_iter().any(|shard| state.xacts.holds(shard)) {", "if false {"),
            ("a placement record never lands inside a transaction that holds a shard it involves: a Place is refused while its receiver, home or a giver is held",
             ".chain([ShardId::HOME])", ""),
            ("a restore record never lands inside a transaction that holds home: a Restored section is refused while home is held",
             "if after_slot && restored_cap(&sections)?.is_some() && state.xacts.holds(ShardId::HOME) {",
             "if after_slot && restored_cap(&sections)?.is_some() && false {"),
            ("a placement change waits for the slot's ending, retrying a refusal until it lands",
             "Err(error) if is_home_slot_held(&error) => {", "Err(error) if false => {"),
            ("a public placement change waits behind a slot, and only a fence, which voids the slot, does not",
             "self.place_record(places, shard, epoch, None, true).await", "self.place_record(places, shard, epoch, None, false).await"),
            ("a restore of shards begins its Restored behind an open slot that holds home",
             "home.begin_global_after_slot(sections).await?;", "home.begin_global_sections(sections)?;"),
            ("a gating global's append waits until every Xact below its version is decided",
             "if self.gate {\n            self.home.decided_below(self.version).await?;\n        }\n", ""),
            ("a global record waits on the ledger until no Xact below its version is undecided",
             "if !self.lock().xacts.undecided_below(version) {", "if true {"),
        ):
            self.check_rejected_replacements(shell, law, original, (replacement,))

    def test_home_s_multiplexed_log_replays_per_stream(self):
        shell = "multiplexed-replay"
        for law, original, replacement in (
            ("a multiplexed frame of another stream is refused, then home's stream index takes the header's version",
             "            if coordinates.stream != FrameStream::Home {", "            if false {"),
            ("a stream's index reads the frame's version from its own header and pushes it on its own stream",
             "let version = coordinates.version(lsn)?;\n        self.push(", "let version = FrameCoordinates::default().version(lsn)?;\n        self.push("),
            ("a multiplexed frame's version is its header's, an aligned one's the stream's",
             "if self.sharded { entry.coordinates.version(lsn) } else", "if false { entry.coordinates.version(lsn) } else"),
            ("the Tx arm applies the record at the frame's own version unless the opened root holds it",
             "receipt = self.transactions.apply(frame_version.0, record)?;", "receipt = self.transactions.apply(self.stream.version(lsn)?.0, record)?;"),
            ("home seals each frame under its writer epoch at the coordinates it placed the frame at",
             "epoch: self.epoch, record: frame.record,", "epoch: WriterEpoch(0), record: frame.record,"),
            ("an acknowledged group moves next past it, and another head or an error past the head the log holds",
             "self.set_next(next(last)?);", "self.set_next(first);"),
            ("an acknowledged group moves next past it, and another head or an error past the head the log holds",
             "                if let Ok(head) = self.db_log.head().await {\n                    self.set_next(next(head)?);\n                }\n", ""),
        ):
            self.check_rejected_replacements(shell, law, original, (replacement,))

    def test_a_shard_s_completeness_admits_no_later_frame_at_or_below(self):
        shell = "shard-completeness"
        for law, original, replacement in (
            ("completeness answers from the stream head, or from the sequencer's last and no unwritten grant at or below",
             "(streamed || (through <= state.sequencer.last() && !unwritten))", "(streamed || !unwritten)"),
            ("completeness answers from the stream head, or from the sequencer's last and no unwritten grant at or below",
             "(streamed || (through <= state.sequencer.last() && !unwritten))", "(through <= state.sequencer.last() && !unwritten)"),
            ("a fence drops the old epoch's outstanding versions at or below it",
             "            outstanding.retain(|version| *version > fenced.through);\n", ""),
            ("home appends only a version outstanding for its shard",
             "if !outstanding.is_some_and(|outstanding| outstanding.contains(&frame.version)) {", "if false {"),
            ("the sequencer's last only rises as versions are taken",
             "self.last = self.last.max(last);", "self.last = last;"),
            ("a grant's versions are taken and outstanding for their shard",
             "            outstanding.insert(grant.version);\n", ""),
            ("a reader is complete from its writer's own head, else asks home",
             "if self.progress.applied() >= through {", "if self.progress.applied() <= through {"),
        ):
            self.check_rejected_replacements(shell, law, original, (replacement,))

    def test_a_fresh_read_waits_for_every_earlier_request_and_complete_shards(self):
        shell = "fresh-read"
        for law, original, replacement in (
            ("a fresh read takes its round, then counts the requests and waits for them, then the writer's head through the round's",
             "every frame the round saw.\n        self.progress.settled(self.progress.issued()).await;\n", "every frame the round saw.\n"),
            ("a request is counted and unsettled before it leaves the writer",
             "            progress.unsettled.insert(ticket);\n", ""),
            ("a read waits for every request numbered below its count",
             "is_none_or(|first| *first >= issued)", "is_none_or(|first| *first + 1 >= issued)"),
            ("a read of one shard is fresh, and across shards waits until every touched shard is complete through v_r",
             "            futures::future::try_join_all(readers.iter().map(|reader| reader.await_complete(v_r))).await?;\n", ""),
            ("a fresh read across shards answers at or below the version every touched shard was checked complete through",
             "            Ok(v_r)\n        }\n    }\n}", "            Ok(heads_max_above(v_r))\n        }\n    }\n}"),
            ("a writer's attempt takes its request guard before the grant",
             "let _requested = (!admitted.is_empty()).then(|| self.progress.request());", "let _requested: Option<()> = None;"),
            ("only a current writer's round answers",
             "return Err(stale(\"The read's shard epoch or home epoch is no longer current\"));", "return Ok(StreamRound { head: None });"),
        ):
            self.check_rejected_replacements(shell, law, original, (replacement,))

    def test_a_shard_writer_judges_not_before_on_the_keeper_witnessed_lower_bound(self):
        shell = "window-pending"
        single = "a shard writer judges a write's not_before on its grant's keeper-witnessed lower bound"
        cross = "a cross-shard coordinator judges a write's not_before on its grant's keeper-witnessed lower bound and answers window-pending without a frame"
        for law, original, replacement in (
            (single, "let window_now = if request.window.not_before.is_some() { grant.witnessed_lo } else { floor };",
             "let window_now = floor;"),
            (single, "                        grant.frame(),\n                        window_now,", "                        grant.frame(),\n                        floor,"),
            (cross, "let floor = if request.window.not_before.is_some() { grant.witnessed_lo } else { floor };", ""),
            ("a shard writer's window-pending answer releases its versions and writes no frame",
             "                    released.push(grant.version);\n                    released.extend(grant.terminal);\n                    Planned::Reply(Err(rtdb_tx::decide::window_pending(retry_after)))",
             "                    Planned::Reply(Err(rtdb_tx::decide::window_pending(retry_after)))"),
        ):
            self.check_rejected_replacements(shell, law, original, (replacement,))

    def test_home_grants_a_shard_the_lower_bound_of_a_fresh_keeper_round(self):
        shell = "window-pending"
        grant = "home's grant carries its fresh keeper round's lower bound as witnessed_lo and the round's commit time as commit_ts"
        slot = "home's cross-shard grant carries its fresh keeper round's lower bound as witnessed_lo and the round's commit time as commit_ts"
        fallback = "a log without a keeper round gives its newest witnessed lower bound, never above the commit time"
        seated = "home's seated log takes the bound from a fresh keeper round, never below an earlier append's witness, and its commit time from the same round"
        for law, original, replacement in (
            (grant, "commit_ts, witnessed_lo, shard: grant.shard, epoch: grant.epoch, home_epoch: grant.home_epoch,",
             "commit_ts, witnessed_lo: commit_ts, shard: grant.shard, epoch: grant.epoch, home_epoch: grant.home_epoch,"),
            (grant, "unwrap_or(Timestamp::MIN);\n        let (witnessed_lo, witnessed) = self.log.commit_window(fallback).await?;",
             "unwrap_or(Timestamp::MIN);\n        let (witnessed, witnessed_lo) = self.log.commit_window(fallback).await?;"),
            (slot, "commit_ts, witnessed_lo, shard: grant.shard, epoch: grant.epoch, home_epoch,",
             "commit_ts, witnessed_lo: commit_ts, shard: grant.shard, epoch: grant.epoch, home_epoch,"),
            (slot, "unwrap_or(ask.ask.floor);\n        let (witnessed_lo, witnessed) = self.log.commit_window(fallback).await?;",
             "unwrap_or(ask.ask.floor);\n        let (witnessed, witnessed_lo) = self.log.commit_window(fallback).await?;"),
            (fallback, "Ok((self.witnessed_lower().min(upper), upper))", "Ok((upper, upper))"),
            (seated, "Ok((fresh.lower().max(self.witnessed_lower()), fresh.upper().max(fence)))",
             "Ok((self.witnessed_lower(), fresh.upper().max(fence)))"),
            (seated, "Ok((fresh.lower().max(self.witnessed_lower()), fresh.upper().max(fence)))",
             "Ok((fresh.upper().max(fence), fresh.upper().max(fence)))"),
        ):
            self.check_rejected_replacements(shell, law, original, (replacement,))

    def test_the_cross_shard_records_fold_only_an_apply_s_share_at_its_slot(self):
        shell = "cross-fold"
        guard = "outside a multiplexed log a cross-shard record is refused before the frame's stream is read and its witness folds"
        fold = "an Xact folds its coordinator's share and a Copy the participant's, at the decision's version, unless a root holds the frame"
        masks = "a refused or voided decision masks nothing, and an Xact or a Copy masks as the shares it carries do"
        commits = "a refused or voided decision commits nothing beyond erasure, and an Xact or a Copy commits as the shares it carries do"
        for law, original, replacement in (
            (guard, "!(self.sharded && (cross_shard(record) || stage_2(record)))",
             "!(cross_shard(record) || (self.sharded && stage_2(record)))"),
            ("the cross-shard records are the Xact and the Copy",
             "ShardRecord::Xact { .. } | ShardRecord::Copy { .. })\n}",
             "ShardRecord::Xact { .. })\n}"),
            (fold, "receipt = self.transactions.apply(v, record)?;", "receipt = self.transactions.apply(frame_version.0, record)?;"),
            (fold, "shard_record.share_of()\n                    && !self.rooted(frame_version)", "shard_record.share_of()\n                    && !self.rooted(Version(v))"),
            ("an adopted share is held at its giver frame's version and folds at the decision's version",
             "Some((held, Version(v), crate::log_entry::share_transaction(share)?))",
             "Some((held, held, crate::log_entry::share_transaction(share)?))"),
            (masks, "masks |= tx.effects().iter().any(effect_masks);", "let _ = tx;"),
            (commits, "beyond |= tx_commits_beyond_erasure(&tx);", "let _ = tx;"),
            ("a transaction's batch masks by its effects, as an Apply's share does",
             "Some(TransactionRecord::Tx(tx)) => tx.effects().iter().any(effect_masks),",
             "Some(TransactionRecord::Tx(_)) => false,"),
            ("a shard writer folds a share at the decision's version",
             "Some((Version(v), rtdb_tx::log_entry::share_for(share, head, own)?))",
             "Some((version, rtdb_tx::log_entry::share_for(share, head, own)?))"),
            ("an exact read places a share at its decision's version and folds it there",
             "record.share_of().map_or(frame.version, |(v, _)| Version(v))", "record.share_of().map_or(frame.version, |_| frame.version)"),
            ("an exact read places a share at its decision's version and folds it there",
             "state.apply_prefetched(buffers, v, record).await?;", "state.apply_prefetched(buffers, frame.version.0, record).await?;"),
        ):
            self.check_rejected_replacements(shell, law, original, (replacement,))

    def test_a_shard_root_drops_inherited_erase_sketches_and_is_cut_again_once_overtaken(self):
        shell = "root-sketches"
        shard = "a shard's root drops the sketches its catalog with the publications folded needs, before the root is written"
        home_drops = "home's drops are read off its head with the publications folded"
        group = "home's group, appended alone, folds the drop after its publications and before the beacon, and its root names the catalog with the drop folded"
        order = "home's group appends its publications, its SketchesDropped, the Beacon and the RootPublish, in that order"
        looked = "home and every placed shard are looked at, as flush_all flushes them"
        again = "after the roots are written the ledgers are read again, and an overtaken root is cut again, up to DROP_ATTEMPTS times, else root-overtaken"
        for law, original, replacement in (
            (shard, "let drops = head.catalog().sketch_drops(&self.erased());",
             "let drops = writer.head().catalog().sketch_drops(&self.erased());"),
            (shard, "let event = CatalogEvent::DropSketches(drops);\n            let head = head.make_event_resident(&event).await?;\n            head.step(folded_at.max(writer.applied_through()), &event)?",
             "let _ = drops;\n            head"),
            (home_drops, "let drops = Self::fold(head.clone(), &written.records, |_| above).await?.catalog().sketch_drops(&self.erased());",
             "let drops = head.catalog().sketch_drops(&self.erased());"),
            (group, "folded.step(slots[records.len()].0, &event)?", "folded.step(slots[records.len() + dropping].0, &event)?"),
            (order, "            if !drops.is_empty() {\n                appended.push(rtdb_history::Entry::single(&SketchesDropped { tables: drops })?);\n            }\n            appended.push(rtdb_history::Entry::default());\n            appended.push(rtdb_history::Entry::single(&RootPublishSection(root_publish))?);",
             "            appended.push(rtdb_history::Entry::default());\n            appended.push(rtdb_history::Entry::single(&RootPublishSection(root_publish))?);\n            if !drops.is_empty() {\n                appended.push(rtdb_history::Entry::single(&SketchesDropped { tables: drops })?);\n            }"),
            (looked, "            .filter(|(shard, writer)| **shard == ShardId::HOME || !writer.places().is_empty())\n            .any(", "            .any("),
            ("a flush reads the ledgers before it flushes and cuts its roots again once overtaken",
             "        self.resolve_family_before_flush().await?;\n        if let Some(root) = self.sharded_or_refuse()?.enforce_flush().await? {",
             "        if let Some(root) = self.sharded_or_refuse()?.enforce_flush().await? {"),
            (again, "            self.erasure_work().refresh_ledgers_now().await?;\n            if !self.sharded_or_refuse()?.roots_overtaken() {",
             "            if !self.sharded_or_refuse()?.roots_overtaken() {"),
            ("today's drop attempts", "pub(super) const DROP_ATTEMPTS: usize = 4;", "pub(super) const DROP_ATTEMPTS: usize = 1;"),
        ):
            self.check_rejected_replacements(shell, law, original, (replacement,))

    def test_an_exact_read_takes_each_shard_root_complete_against_its_frontier(self):
        shell = "shard-image"
        HOME_IMAGE_CHECK = ("            if !catalog.image_complete(beacon) {\n"
                            "                return Err(Anomaly::from_code(crate::multi::shard::errors::SHARD_IMAGE_INCOMPLETE, \"Home's image is incomplete at its root's frontier\"));\n"
                            "            }\n")
        HOME_ROOT_WRITTEN = "            let (root, image) = write_root(&catalog, &since, through, &publication.store).await?;"
        for law, original, replacement in (
            ("a shard root serves an exact read at v only if it covers no version above v",
             "pub fn serves_exact_read(&self, v: Version) -> bool { self.frontier <= v }",
             "pub fn serves_exact_read(&self, v: Version) -> bool { let _ = v; true }"),
            ("an image records its frontier only where it differs from its position, and reads the position otherwise",
             "self.frontier.unwrap_or(Version(through.0))",
             "Version(through.0)"),
            ("a root publish section writes a frontier only where it differs from its position and refuses one equal to it",
             "if wire.frontier == Some(through) {",
             "if false && wire.frontier == Some(through) {"),
            ("a root publish section writes a frontier only where it differs from its position and refuses one equal to it",
             "let frontier = (self.0.frontier != Version(self.0.through.0)).then_some(self.0.frontier.0);",
             "let frontier = Some(self.0.frontier.0);"),
            ("image_complete compares versions against the root's frontier",
             "&& slot.scalars.flushed <= frontier",
             ""),
            ("a shard's root records the frontier and position its entry carries",
             "?.with_frontier(frontier, through);", "?.with_frontier(Version(through.0), through);"),
            ("a shard's flush publishes its root only when its image is complete, as home's flush does",
             "if !catalog.image_complete(frontier) {", "if false && !catalog.image_complete(frontier) {"),
            ("home's flush judges its image against the beacon, Busy when incomplete, before its root is written",
             "if !catalog.image_complete(beacon) {", "if false && !catalog.image_complete(beacon) {"),
            ("home's flush judges its image against the beacon, Busy when incomplete, before its root is written",
             "if !catalog.image_complete(beacon) {", "if !catalog.image_complete(Version(through.0)) {"),
            # RTDB.Repr.ShardFlush.flushHome: Busy before the root is written, so a refused group appends nothing.
            ("home's flush judges its image against the beacon, Busy when incomplete, before its root is written",
             "crate::multi::shard::errors::SHARD_IMAGE_INCOMPLETE, \"Home's",
             "rtdb_log::errors::LOG_UNAVAILABLE, \"Home's"),
            ("home's flush judges its image against the beacon, Busy when incomplete, before its root is written",
             HOME_IMAGE_CHECK + HOME_ROOT_WRITTEN, HOME_ROOT_WRITTEN + "\n" + HOME_IMAGE_CHECK),
        ):
            self.check_rejected_replacements(shell, law, original, (replacement,))

    def test_a_shard_s_flush_publishes_its_root_only_when_its_image_is_complete(self):
        shell = "shard-image"
        law = "a shard's image is judged against its root's frontier, Busy when incomplete, before its root is written and its writer rebased"
        check = ("        if !catalog.image_complete(frontier) {\n"
                 "            return Err(Anomaly::from_code(crate::multi::shard::errors::SHARD_IMAGE_INCOMPLETE, \"The shard's image is incomplete at its root's frontier\"));\n"
                 "        }\n")
        written = ("        let since = self.since(shard, &catalog);\n"
                   "        let publication = self.publications.publication();\n"
                   "        let (root, image) = write_root(&catalog, &since, through, &publication.store).await?;")
        for original, replacement in (
            ("if !catalog.image_complete(frontier) {", "if !catalog.image_complete(Version(through.0)) {"),
            ("if !catalog.image_complete(frontier) {", "if false && !catalog.image_complete(frontier) {"),
            (check + written, written + "\n" + check),
            ("crate::multi::shard::errors::SHARD_IMAGE_INCOMPLETE, \"The shard's", "rtdb_log::errors::LOG_UNAVAILABLE, \"The shard's"),
        ):
            self.check_rejected_replacements(shell, law, original, (replacement,))

    def test_placed_rows_are_keyed_alike_by_the_decision_and_by_staging(self):
        shell = "placed-row-keys"
        for law, original, replacement in (
            ("a decision reads a row at the iid it keyed, else at row_iid under the head's class",
             "if let Some(iid) = self.placed_iid(table, id) { return Ok(iid); }\n", ""),
            ("a table the arm touched, or one holding rows or a definition, is not placed",
             "|| self.touched.contains(table) || !self.entities(table)?.is_empty()", "|| !self.entities(table)?.is_empty()"),
            ("staging declares a Place effect's placement before the effects after it",
             "buffer.declare_placement(table.clone(), placement.clone())?;", ""),
            ("key_placed notes nothing for a home row, refuses a delete by _id alone of a column-placed table and notes row_iid otherwise",
             "if cells.is_none() && !class.placed_by_id() {", "if false {"),
            ("the TTL's trailing delete of a column-placed table is a DeletePlaced at the decision's entity_iid, else a Delete by _id",
             "None if by_column => Effect::DeletePlaced { table: table.clone(), id: id.clone(), iid: self.view.reads.entity_iid(table, &id)?, valid },",
             ""),
            ("the TTL's trailing delete of a column-placed table is a DeletePlaced at the decision's entity_iid, else a Delete by _id",
             'let by_column = self.placement(table).column().is_some_and(|column| column != "_id");',
             "let by_column = self.placement(table).column().is_some();"),
        ):
            self.check_rejected_replacements(shell, law, original, (replacement,))

    def test_a_placed_row_is_erased_at_its_place(self):
        shell = "placed-row-keys"
        for law, original, replacement in (
            ("a row's iid at its locality value is the table's iid at that value's place",
             "self.iids.at(self.iids.place_of(&self.class, locality), id)",
             "self.iids.of(id)"),
            ("a column-placed row is erased at the iid the decision keyed it at, every other row by its _id",
             'Some(column) if column != "_id" => Effect::EraseIid { table: table.clone(), id: id.clone(), iid: self.view.reads.entity_iid(table, id)? },',
             ""),
            ("key_placed_erase keys a home or id-placed row as key_placed does, a column-placed row at its named locality value, else only where the decision keyed it",
             "Some(iid) => self.view.reads.note_placed(table, id, iid),",
             "Some(_) => self.view.reads.note_placed(table, id, keys.table(table).of(id)),"),
            ("key_placed_erase keys a home or id-placed row as key_placed does, a column-placed row at its named locality value, else only where the decision keyed it",
             "None if self.view.reads.placed_iid(table, id).is_some() => Ok(()),", "None => Ok(()),"),
        ):
            self.check_rejected_replacements(shell, law, original, (replacement,))

    def test_a_placed_row_is_deleted_at_its_place(self):
        # RTDB.Writer.PlacedDelete laws and Controls.
        shell = "placed-row-keys"
        keying = "key_placed_delete keys a home or id-placed row as key_placed does, and a column-placed row as a delete at its named locality value, else only where the decision keyed it"
        for law, original, replacement in (
            ("delete_at pushes a DeletePlaced at the keyed iid",
             "self.effects.push(Effect::DeletePlaced { table: table.clone(), id, iid, valid });",
             "self.effects.push(Effect::Delete { table: table.clone(), id, valid });"),
            (keying,
             "let iid = match locality.and_then(|locality| rtdb_keys::lineage::RowIids::new(keys.table(table), class).of(id, Some(locality))) {",
             "let iid = match locality.and_then(|_| Some(keys.table(table).of(id))) {"),
            (keying,
             "None => self.view.reads.placed_iid(table, id).ok_or_else(|| Anomaly::from_code(rtdb_fold_persisted::errors::PLACEMENT_LOCALITY,",
             "None => Some(keys.table(table).of(id)).ok_or_else(|| Anomaly::from_code(rtdb_fold_persisted::errors::PLACEMENT_LOCALITY,"),
            (keying, "self.view.reads.note_keyed(table, id, iid, PlacedWrite::Delete)?;", ""),
            ("a delete by _id keys without a locality value and a DeletePlaced with its row's, each deleting at the keyed iid, else by _id",
             "Some(iid) => self.delete_at(table, row.id.clone(), iid, valid)?,",
             "Some(_) => self.write(table, row.id.clone(), valid, None)?,"),
            ("the buffer deletes a placed row at the iid it is given",
             "self.append_to(table, StoredEvent { position: None, origin: None, commit_position: 0, entity_key: None, iid, system_from: self.tx_key.system_time, valid_time, operation: StoredOperation::Delete,",
             "self.append_to(table, StoredEvent { position: None, origin: None, commit_position: 0, entity_key: None, iid: Iid::default(), system_from: self.tx_key.system_time, valid_time, operation: StoredOperation::Delete,"),
            ("a placed delete never masks",
             "Effect::Place { .. } | Effect::DeletePlaced { .. }\n        | Effect::CensusIndex { .. } => false,",
             "Effect::Place { .. }\n        | Effect::CensusIndex { .. } => false,\n        Effect::DeletePlaced { .. } => true,"),
            ("a placed delete commits beyond erasure",
             "Effect::Place { .. } | Effect::DeletePlaced { .. } | Effect::CensusIndex { .. } => true,",
             "Effect::Place { .. } | Effect::CensusIndex { .. } => true,\n            Effect::DeletePlaced { .. } => false,"),
            ("a share keeps a placed delete where its iid's prefix lies, a home table's at Home",
             "Effect::EraseIid { table, iid, .. } | Effect::DeletePlaced { table, iid, .. } | Effect::EraseVersions { table, iid, .. } => owns(",
             "Effect::DeletePlaced { .. } => owns(Place::Home),\n                Effect::EraseIid { table, iid, .. } => owns("),
            ("a placed delete's row is a row the transaction writes",
             "Effect::Delete { table, id, .. } | Effect::DeletePlaced { table, id, .. } => Some(Ok(",
             "Effect::DeletePlaced { .. } => None,\n            Effect::Delete { table, id, .. } => Some(Ok("),
            ("a DeletePlaced is routed to the place of its row's iid at its locality value",
             "iids.of(&row.id, Some(&row.locality))", "iids.of(&row.id, Some(&row.id))"),
            ("a placed delete is row work, not home's alone",
             "!request.then.catalog.is_empty() || !request.otherwise.catalog.is_empty()\n}",
             "!request.then.is_empty() || !request.otherwise.catalog.is_empty()\n}"),
            ("a placed delete never gates a grant",
             "| RowEffect::Delete { .. } | RowEffect::DeletePlaced { .. }))", "| RowEffect::Delete { .. }))"),
            ("a session delete of a row with a known locality value lowers to DeletePlaced, else to Delete by _id",
             "_ => rows.push(RowEffect::DeletePlaced { table: table.clone(), rows: vec![row], valid: Some(valid) }),",
             "_ => rows.push(RowEffect::Delete { table: table.clone(), ids: vec![row.id], valid: Some(valid) }),"),
        ):
            self.check_rejected_replacements(shell, law, original, (replacement,))

    def test_a_placed_row_s_move_across_shards_is_one_cross_shard_transaction(self):
        # RTDB.Writer.PlacedCrossMove laws and Controls.
        shell = "placed-row-keys"
        for law, original, replacement in (
            ("an update names the places it reads and the place of the locality value it assigns",
             "places.insert(rows.place(&constant(expr, parameters)?));", "let _ = constant(expr, parameters)?;"),
            ("a cross-shard transaction's participants are this writer and every row place's owner, once one lies elsewhere",
             "if shards.iter().all(|shard| *shard == self.shard) {", "if shards.iter().any(|shard| *shard == self.shard) {"),
            ("each shard's share is the decision retained to its places, and no share is written while a writing shard is no participant",
             "missed.insert(shard);", "let _ = shard;"),
            ("a write deciding alone is refused for a row at a place another shard owns",
             "if let Some(place) = misplaced_row(request, self.head(), self.shard) {",
             "if let Some(place) = None::<Place> {"),
        ):
            self.check_rejected_replacements(shell, law, original, (replacement,))
        self.check_forbidden_replacements(
            shell, "a move across shards is neither refused nor special-cased", "fn combine_places(",
            ("fn refuse_cross_move() {}\nfn combine_places(", "fn cross_move() {}\nfn combine_places("),
        )

    def test_a_placed_row_moves_as_a_delete_and_a_put(self):
        # RTDB.Writer.PlacedMove laws and Controls.
        shell = "placed-row-keys"
        keyed = "note_keyed leaves the row keyed at the iid it accepts"
        moves = "a row keyed at an iid other than the one it was read at is deleted there over its put's valid interval"
        for law, original, replacement in (
            (keyed, "if write == PlacedWrite::Put && row.deleted && row.vacated.is_none() {",
             "if write == PlacedWrite::Put && row.vacated.is_none() {"),
            (keyed, "if write == PlacedWrite::Put && row.deleted && row.vacated.is_none() {",
             "if write == PlacedWrite::Put && row.deleted {"),
            ("a put keys its row as a put, every other write as neither put nor delete",
             "let write = if cells.is_some() { PlacedWrite::Put } else { PlacedWrite::Other };",
             "let write = PlacedWrite::Other;"),
            ("vacated_iid reads the iid a moved row left", ".and_then(|row| row.vacated)", ".and(None)"),
            ("a moved row counts as present before at the place it left",
             "let before = vacated || in_range(&self.view.history(table, id)?);",
             "let before = in_range(&self.view.history(table, id)?);"),
            ("a column-placed table's put stages its moves' deletes before its puts",
             "    if rows.locality_column().is_some() && let Some(read_at) = read_at {\n        stage_moves(buffer, table, page.as_record_batch(), read_at)?;\n    }\n    stage_put_with_iids(buffer, table, &page, memory)",
             "    stage_put_with_iids(buffer, table, &page, memory)"),
            ("a column-placed table's put stages its moves' deletes before its puts",
             "    if rows.locality_column().is_some() && let Some(read_at) = read_at {\n        stage_moves(buffer, table, page.as_record_batch(), read_at)?;\n    }\n    stage_put_with_iids(buffer, table, &page, memory)",
             "    stage_put_with_iids(buffer, table, &page, memory)?;\n    if rows.locality_column().is_some() && let Some(read_at) = read_at {\n        stage_moves(buffer, table, page.as_record_batch(), read_at)?;\n    }\n    Ok(())"),
            ("a row keyed at an iid other than the one it was read at is deleted there over its put's valid interval",
             "OutputColumn::new(batch.schema_ref().field(read_at), batch.column(read_at).as_ref())?",
             "mutation_column(batch, \"_iid\")?"),
            (moves, "if iid == iids.iid(row)? { continue; }", "if iid != iids.iid(row)? { continue; }"),
            (moves, "iid, system_from, valid_time,\n            operation: StoredOperation::Delete,",
             "iid, system_from, valid_time: Interval::ALL,\n            operation: StoredOperation::Delete,"),
            ("an update that may move a column-placed row takes the row-by-row path",
             "            return Ok(ArgumentTable::Unsupported);\n        }\n\n        let memory",
             "        }\n\n        let memory"),
            ("an update's put keeps the iid each row was read at",
             "put_columns(input, true, returning.as_ref())", "put_columns(input, false, returning.as_ref())"),
            ("an update's put keeps the iid each row was read at",
             "rows(table, input, RowKind::Put { read_at }, returning.map", "rows(table, input, RowKind::Put { read_at: None }, returning.map"),
            ("an update's put keeps the iid each row was read at",
             "field.name == name && is_write_column(field, returning)).map(Field::expression)",
             "field.name == name).map(Field::expression)"),
            ("an update's put keeps the iid each row was read at",
             "expressions.extend(returned_expressions(returning));\n    Ok((Arc::new(input.project(expressions)?), read_at))",
             "expressions.splice(..0, returned_expressions(returning));\n    Ok((Arc::new(input.project(expressions)?), read_at))"),
            ("the batched path is told whether the put is an update's",
             "                        read_at.is_some(),", "                        false,"),
            ("an update's put stages its moves at the column of the field its rows were read at",
             "mutation, read_at, memory)?", "mutation, None, memory)?"),
            ("an update's put stages its moves at the column of the field its rows were read at",
             "(0..at).collect::<Vec<_>>()", "(0..at).rev().collect::<Vec<_>>()"),
        ):
            self.check_rejected_replacements(shell, law, original, (replacement,))

    def test_a_frame_payload_opens_only_at_its_version_line_address(self):
        shell = "frame-address"
        for law, original, replacement in (
            ("a frame's address is its stream, its version and its ordinal, never its log position",
             "let version = self.version(at).map_err(|_| malformed())?;", "let version = Version(at.0);"),
            ("the unit name is the database and the address in fixed-width fields",
             '"log-records/{}/{stream:08x}/{:016x}/{ordinal:08x}"', '"log-records/{}/{:016x}/{ordinal:08x}"'),
            ("the unit name is the database and the address in fixed-width fields",
             '"log-records/{}/{stream:08x}/{:016x}/{ordinal:08x}"', '"log-records/{}/{stream:08x}/{:016x}"'),
            ("opening names the header's address at the frame's log position",
             "self.keys.open(opening.header.address(at)?,", "self.keys.open(FrameAddress::birth(at),"),
        ):
            self.check_rejected_replacements(shell, law, original, (replacement,))

    def test_every_genesis_is_sealed_at_offset_zero(self):
        shell = "frame-address"
        law = "every genesis (created, forked or empty-loss) is sealed at offset 0, the birth address its filter is staged at"
        for original, replacement in (
            ("            || !at_birth\n", "            || (!at_birth && fork.is_none())\n"),
            ("            || !at_birth\n", "            || (!at_birth && !is_empty_loss)\n"),
            ("let at_birth = coordinates.version(lsn)?.0 == lsn.0;", "let at_birth = coordinates.version(lsn)?.0 <= lsn.0;"),
        ):
            self.check_rejected_replacements(shell, law, original, (replacement,))

    def test_merge_readmission_keeps_producer_relative_erase_checks_sound(self):
        shell = "merge-readmission"
        readmitted = ("re-admission inserts each giver file live as this catalog's own, admitted at 0 where the giver's erase "
                      "taints it and at the merge otherwise, first unchanged")
        for law, original, replacement in (
            (readmitted, "first: life.first, producer: own,", "first: life.first, producer: giver_id,"),
            (readmitted, "admitted: if erased { Version(0) } else { at },", "admitted: at,"),
            ("the merged last erase is the later of the two",
             "next.last_erase = self.last_erase.max(giver.last_erase);",
             "next.last_erase = self.last_erase;"),
            ("re-admission refuses a retired table, an empty giver, a replay and a known name",
             "if given.iter().all(|&(file, _)| readmitted(file))", "if given.iter().all(|&(file, _)| readmitted(file) && false)"),
        ):
            self.check_rejected_replacements(shell, law, original, (replacement,))

    def test_a_merge_readmits_the_giver_s_files_before_it_disposes_of_the_giver(self):
        own = ("the own merge re-admits the giver's files, durably in home's catalog, before it ends the giver or disposes of its "
               "database (SHARD-v2 §2)")
        remote = ("the remote merge re-admits the giver's files unless home holds them, before it drops the giver's root, ends its "
                  "stream or disposes of its database (SHARD-v2 §2)")
        shell = "merge-readmit-order"
        for law, original, replacement in (
            (own, "home_writer.readmit_merged(handoff.place, at, giver.head()).await?;\n    let ended = retire(giver, home_writer)?;",
             "let ended = retire(giver, home_writer)?;\n    home_writer.readmit_merged(handoff.place, at, giver.head()).await?;"),
            (remote, "if !home_writer.readmitted(handoff.place) {", "if !home_writer.readmitted(handoff.place) && false {"),
            (remote, "            let giver_head = heads.durable_head(giver)",
             "            databases.dispose(database).await?;\n            let giver_head = heads.durable_head(giver)"),
        ):
            self.check_rejected_replacements(shell, law, original, (replacement,))

    def test_a_place_folds_into_the_placement_map(self):
        shell = "shard-placement"
        ranges = "each range of a Place is skipped for home, refused as Home for another shard or empty, carved out and given to the shard"
        for law, original, replacement in (
            (ranges, "            carve(&mut next, start, end);\n", ""),
            ("place refuses a version at or below the map's and a lower epoch before it changes anything",
             "self.epochs.get(&shard.0).is_some_and(|current| epoch < *current)", "self.epochs.get(&shard.0).is_some_and(|_| false)"),
        ):
            self.check_rejected_replacements(shell, law, original, (replacement,))
        guard = "        if let Record::Shard(record) = &entry.record\n            && !matches!(record, ShardRecord::Place { .. } | ShardRecord::Adopted { .. })\n            && !(self.sharded"
        self.check_rejected_replacements(
            "shard-records", "replay refuses a shard record one stream never appends before its witness folds", guard,
            ("        self.witnessed = entry.witnessed.last().map(|folded| folded.witness.clone());\n" + guard,))

    def test_anchored_receipts_are_read_where_they_are_written(self):
        shell = "anchored-receipts"
        for law, original, replacement in (
            ("TableIids::at is of at Home and placed at a place",
             "Place::At(place) => self.placed(place, id),", "Place::At(_) => self.of(id),"),
            ("a receipt row is staged at its anchor's iid of its id",
             "let iid = buffer.iids(&table).at(self.anchor, &self.id());", "let iid = buffer.iids(&table).of(&self.id());"),
            ("from_cells recovers the anchor from _id alone",
             "Some(Value::Binary(id)) => receipt_anchor(&EntityId::Binary(id.clone()), namespace, &key),",
             "Some(Value::Binary(_)) => Some(Place::Home),"),
            ("a home request's canonical bytes are its encoding and an anchored one's are the tag, its place and its encoding",
             "Place::At(place) => [ANCHOR_CANONICAL, place.as_slice(), payload.as_slice()].concat(),",
             "Place::At(_) => payload,"),
            ("the anchor tag begins with a byte no protobuf key takes",
             'b"\\xffrtdb.place.anchor.v1\\0"', 'b"\\x0artdb.place.anchor.v1\\0"'),
            ("the request's key is its message's first field",
             "message GuardedWrite {\n  optional bytes key = 1;", "message GuardedWrite {\n  optional bytes key = 9;"),
            ("an admission reads the request's key by its field number alone",
             "message RequestKey {\n  optional bytes key = 1;", "message RequestKey {\n  optional bytes key = 2;"),
            ("an admitted record's receipt key is its canonical request's key",
             "if key != self.receipt.key || !time_matches {", "if !time_matches {"),
        ):
            self.check_rejected_replacements(shell, law, original, (replacement,))

    def test_a_fork_child_birth_segment_starts_one_past_its_birth_edge(self):
        self.check_rejected_replacements(
            "reverse-birth",
            "a fork child's birth segment starts one past its birth edge",
            "edge.through.0.checked_add(1) == Some(segment.genesis.base.0)",
            ("Some(edge.through.0) == Some(segment.genesis.base.0)",),
        )

    def test_staged_publication_folds_a_bound_manifest_and_judges_all_parts(self):
        shell = "staged-publication"
        for law, original, replacement in (
            ("a stage folds only on its publication and predecessor manifest",
             "publication != self.id || predecessor != self.manifest()", "publication != self.id"),
            ("the staged byte charge replaces the replaced part's charge",
             "(self.charged_bytes - prior).checked_add(part.bytes)", "self.charged_bytes.checked_add(part.bytes)"),
            ("publish binds the exact manifest before assembling the joint decision",
             "if self.manifest() != manifest { return Err(PublicationError::ManifestMoved); }", ""),
            ("every part contributes guards, mutations and conditional effects to one decision",
             "condition.append(&alternative.condition)?;", ""),
        ):
            self.check_rejected_replacements(shell, law, original, (replacement,))

    def test_saturating_adds_read_the_right_state_and_record_every_result(self):
        shell = "saturating-adds"
        select = "a bounded add's headroom and refusal read the evolving state"
        record = "every selected bounded add records its result, including a zero delta, before its write"
        for law, original, replacement in (
            ("the effective delta is saturatingDelta computed in 128 bits",
             "requested.min((i128::from(max) - current).max(0))",
             "requested.min(i128::from(max.wrapping_sub(current as i64)).max(0))"),
            (select, "let current = overlay.row(&add.table, &row_key(&add.place, &add.id))?;\n                let expires",
             "let current = view.row(&add.table, &row_key(&add.place, &add.id))?.cloned();\n                let expires"),
            (select, "Overflow::Clamp => effective_delta(before, add.delta, add.min, add.max),",
             "Overflow::Clamp => effective_delta(0, add.delta, add.min, add.max),"),
            (record, "                adds.push(AddResult { mutation_ordinal: ordinal, effective_delta: delta });",
             "                if delta != 0 { adds.push(AddResult { mutation_ordinal: ordinal, effective_delta: delta }); }"),
            ("inverted bounds are refused",
             "    if add.min > add.max { return Err(Refusal::CounterBound { mutation }); }\n    if add.expires",
             "    if add.expires"),
            ("inverted bounds are refused",
             "checked_add(&def, add, mutation)?;\n                let current = overlay",
             "let current = overlay"),
            ("a decoded frame keeps ordered results",
             "\n                    || adds.windows(2).any(|adds| adds[0].mutation_ordinal >= adds[1].mutation_ordinal)", ""),
            ("replay returns the committed frame's recorded results",
             "adds: adds.clone(), row_deadlines: row_deadlines.clone(),",
             "adds: Vec::new(), row_deadlines: row_deadlines.clone(),"),
            ("replay returns the committed frame's recorded results",
             "condition_adds: condition_adds.clone(),", "condition_adds: Vec::new(),"),
            ("the selected successful condition records every delta by group ordinal",
             "Ok(AddResult { mutation_ordinal, effective_delta: add.delta })",
             "Ok(AddResult { mutation_ordinal, effective_delta: 0 })"),
            ("only the primary branch runs the add condition",
             "(Branch::Primary, Some(Condition::Adds(group))) => group.adds(),",
             "(_, Some(Condition::Adds(group))) => group.adds(),"),
            ("recorded condition deltas agree with every member of the authenticated condition",
             "condition_adds.len() != condition.len()", "condition_adds.len() > condition.len()"),
            ("recorded condition deltas agree with every member of the authenticated condition",
             "result.effective_delta != spec.delta", "result.effective_delta > spec.delta"),
            ("a counter created from zero starts with its supplied erasure units",
             "units: add.units_on_create.clone(),", "units: Default::default(),"),
            ("counter creation units are included in unit closure prefetch for either arm and the condition",
             "writes.chain(self.all_adds().flat_map(|add| add.units_on_create.iter().cloned())).collect()",
             "writes.collect()"),
            ("condition bounds read the predecessor and the resulting writes compose within each row",
             "let row = added_row(accumulated.or(live), add, next, expires);",
             "let row = added_row(live, add, next, expires);"),
        ):
            self.check_rejected_replacements(shell, law, original, (replacement,))

    def test_an_expired_row_is_absent_to_every_read_and_decision_and_no_write_lands_one(self):
        shell = "row-expiry"
        for law, original, replacement in (
            ("a retract chooses only the overlapping live slices at the assigned time and checks their visibility",
             "judged.require_label(overlay.label_column(table), row)?;", ""),
            ("a retract chooses only the overlapping live slices at the assigned time and checks their visibility",
             "intervals.insert(overlap);", "intervals.insert(valid);"),
            ("a retract chooses only the overlapping live slices at the assigned time and checks their visibility",
             ".filter(|row| row.live_at(identity.time.0))", ".filter(|_| true)"),
            ("an arm with no writes or results validates at the predecessor",
             "&& writes.is_empty() && adds.is_empty() && row_deadlines.is_empty() && cancelled.is_empty() && erasures.is_empty()",
             "&& writes.is_empty()"),
            ("an interval delete ends a deadline only if it covers the commit instant",
             "Write::Delete { valid, .. } if !valid.at(self.commit_time).contains(self.commit_time) => {}",
             ""),
            ("replay compares a bounded delete with the selected arm at its assigned time",
             ".is_some_and(|requested| requested.intersection(*valid) == Some(*valid))",
             ".is_some_and(|requested| requested.overlaps(valid))"),
            ("a row is live strictly before its expiry and always without one, by one rule",
             "expires.is_none_or(|expires| expires > at)", "expires.is_none_or(|expires| expires >= at)"),
            ("a row is live strictly before its expiry and always without one, by one rule",
             "expires.is_none_or(|expires| expires > at)", "expires.is_some_and(|expires| expires > at)"),
            ("a row's liveness is the one expiry rule",
             "pub fn live_at(&self, at: i64) -> bool { expiry_live_at(self.expires, at) }",
             "pub fn live_at(&self, at: i64) -> bool { expiry_live_at(None, at) }"),
            ("the judge reads the predecessor's rows only live at the commit's time",
             "self.view.row(table, key)?.filter(|row| row.live_at(self.time))", "self.view.row(table, key)?"),
            ("the judge reads the predecessor's rows only live at the commit's time",
             ".filter(|row| row.live_at(self.time)).collect();", ".collect();"),
            ("the judge's view is at the batch's assigned time",
             "let judged = AtCommit { view, visibility, time: time.0 };", "let judged = AtCommit { view, visibility, time: observed.0 };"),
            ("the batch's overlay answers a row only live at the commit's time",
             "self.stored(table, key)?.filter(|row| row.live_at(self.view.time))", "self.stored(table, key)?"),
            ("an unchanged guard conflicts at the head with a matching row expired since its basis",
             "\n                .chain(view.expired_since(changes, predicate)?.then_some(predecessor))", ""),
            ("a row the predicate matches that has expired by the commit went absent since the basis",
             "changes.expiring.iter().filter(|row| !row.live_at(self.time))", "changes.expiring.iter().filter(|row| row.live_at(self.time))"),
            ("an add's expiry only rises: a created row takes the add's, a live row the later of both",
             "Some(requested.map_or(*stored, |requested| (*stored).max(requested)))", "requested.or(Some(*stored))"),
            ("an add's expiry only rises: a created row takes the add's, a live row the later of both",
             "Some(Row { expires: None, .. }) => None,", "Some(Row { expires: None, .. }) => requested,"),
            ("an add writes its row expiring at its resulting expiry", "    row.expires = expires;\n", ""),
            ("an add's expiry is admitted only in a table with a lifetime",
             "if add.expires.is_some() && !def.expires { return Err(Refusal::InvalidMutation { mutation }); }", ""),
            ("a condition whose add would write a row expired at the commit is false",
             "if !expiry_live_at(expires, view.time) { return Ok(None); }", ""),
            ("a put already expired at the commit refuses Expired",
             "if !row.live_at(identity.time.0) { return Err(Refusal::Expired { mutation }); }", ""),
            ("an add whose row would be expired at the commit refuses Expired",
             "if !expiry_live_at(expires, identity.time.0) { return Err(Refusal::Expired { mutation }); }", ""),
            ("an unchanged guard's changes carry the rows live with an expiry at its basis",
             "changes.expiring = expiring_rows(view, defined, predicate, after, after)?;", ""),
            ("an unchanged guard's changes carry the rows live with an expiry at its basis",
             "row.expires.is_some() && row.live_at(live_at.0)", "row.expires.is_some()"),
            ("an unchanged guard's changes carry the rows live with an expiry at its basis",
             "event.system_from <= basis).collect();", "event.system_from <= live_at).collect();"),
            ("a typed change read drops a row expired at its batch's time",
             "if visible && after.live_at(at) && selection.matches(after) {", "if visible && selection.matches(after) {"),
            ("the hosted change projection takes its batch time from the touch position",
             "change.clone().select(selection, touch.visible, time.0)", "change.clone().select(selection, touch.visible, 0)"),
            ("a before image must also be live at the batch's time",
             "self.before.retain(|row| row.live_at(at) && selection.matches(row));",
             "self.before.retain(|row| selection.matches(row));"),
            ("a typed read answers only rows live at its evaluation time", "if row.live_at(live_at.0) {", "if true {"),
        ):
            self.check_rejected_replacements(shell, law, original, (replacement,))

    def test_no_deadline_is_armed_on_an_absent_row(self):
        shell = "row-lifetime"
        for law, original, replacement in (
            ("a deadline is armed only on a row live at the commit in the batch's own overlay",
             "if !present { return Err(Refusal::RowAbsent { mutation: edit.mutation_ordinal as usize }); }", ""),
            ("a deadline is armed only on a row live at the commit in the batch's own overlay",
             "Some(table) => overlay.row(&table, &key.bytes)?.is_some(),", "Some(table) => overlay.stored(&table, &key.bytes)?.is_some(),"),
            ("a deadline is armed only on a row live at the commit in the batch's own overlay",
             "            None => false,\n        };\n        if !present", "            None => true,\n        };\n        if !present"),
            ("the batch's overlay answers a row only live at the commit's time",
             "self.stored(table, key)?.filter(|row| row.live_at(self.view.time))", "self.stored(table, key)?"),
            ("an absent row is refused on the wire as RowAbsent naming the edit",
             "tx::Refusal::RowAbsent { mutation } => Reason::RowAbsent(refusal::RowAbsent { mutation_index: index(mutation) }),",
             "tx::Refusal::RowAbsent { .. } => Reason::InvalidRequest(Empty {}),"),
        ):
            self.check_rejected_replacements(shell, law, original, (replacement,))

    def test_a_shard_seat_feeds_the_nodes_capacity_estimator(self):
        shell = "shard-capacity"
        law = "a shard's own-log seat feeds the node's capacity estimator, so the node's published capacity covers the shards it seats (SHARD-v2 R16)"
        for original, replacement in (
            (".with_append_capacity(append_capacity)", ""),
            ("let append_capacity = log.append_capacity().cloned();", "let append_capacity = None;"),
        ):
            self.check_rejected_replacements(shell, law, original, (replacement,))

    def test_a_shard_settles_row_deadlines_atomically_with_the_append_that_removes_their_row(self):
        shell = "row-settle"
        settles = ("a shard's append settles the deadline edits of its frames through the shared deadline writer, which reserves each "
                   "keeper append's roots over the earlier ones' and settles them in order once acknowledged (SHARD-v2 R12, R16)")
        joined = "every frame joins the one ordered append in arrival order, whatever it edits: a frame that edits row deadlines is no group of its own (SHARD-v2 R16)"
        for law, original, replacement in (
            (settles, "DeadlineBatch::from_frames(edited)", "None::<DeadlineBatch>"),
            (settles, "writer.append(&batch, &records, AppendKind::Other)", "writer.append(&batch, &records[..1], AppendKind::Other)"),
            (settles, "DeadlineEdits::of_frame(&frame.record, &frame.sections)?", "None"),
            (joined, "            at = next(at)?;\n        }\n        if at == first",
             "            at = next(at)?;\n            if edited.last().is_some_and(Option::is_some) { break; }\n        }\n        if at == first"),
            ("a reservation an earlier seat left on the head is decided before a new one is made (SHARD-v2 R12)",
             "settle_deadlines(&seat.log).await?;", ""),
            ("a memory log settles the deadline edits of the frames it appends in the same append, in frame order (SHARD-v2 R12)",
             "let ended = self.deadlines.settle(&edits);", "let ended = Vec::new();"),
            ("a participant's copy and a coordinator's Xact settle the share they carry, which holds the rows their shard owns alone (SHARD-v2 R12)",
             "rtdb_tx::log_entry::share_transaction(share)?;", "rtdb_tx::log_entry::share_transaction(&[])?;"),
            ("a removal ends every slot on its rows before the record's own edits arm theirs (SHARD-v2 R12)",
             "index.removed(roots, &self.removals)", "index.removed(roots, &Default::default())"),
            ("an in-memory ledger ends the slots a removal names, then applies the frame's own edits (SHARD-v2 R12)",
             "let removed = edits.removals.removes(&RowAddress { table: table.clone(), row_key: row_key.clone() });",
             "let removed = false;"),
            ("the folded deadline table is read on every shard, since each shard folds the markers of the rows it owns (SHARD-v2 R12)",
             "if *table == deadlines => every.iter().copied().collect(),", "if *table == deadlines => vec![own],"),
            ("a shard database settles into the deadline sink its owner gave it (SHARD-v2 R12)",
             "segment = segment.with_deadlines(deadlines.clone());", "drop(deadlines);"),
            ("home's own log settles the deadlines its frames edit (SHARD-v2 R12)",
             "segment = segment.with_deadlines(deadlines);", "drop(deadlines);"),
        ):
            self.check_rejected_replacements(shell, law, original, (replacement,))

    def test_a_shards_row_deadline_is_homes_and_resolved_to_its_owner_when_it_fires(self):
        shell = "shard-due-route"
        for law, original, replacement in (
            ("a deadline-only submit names the deadline row's table for owner routing",
             "Mutation::RowDeadline(edit) => tables.extend(edit.address.key.typed_table()),", "Mutation::RowDeadline(_) => {},"),
            ("a shard's frame settles through a writer that reports under home's database, never under its own (SHARD-v2 R4, R12)",
             "seat, rtdb_store::register::Db(self.db_log.database), sink.home,", "seat, rtdb_store::register::Db(self.db_log.database), rtdb_store::register::Db(self.db_log.database),"),
            ("a shard's frame names its shard as the hint of the deadlines it arms (SHARD-v2 R4)",
             ".map(|edits| edits.by_shard(shard))", ".map(|edits| edits)"),
            ("the pool arms and ends a deadline under the database the writer reports under, not the one whose head holds the roots (SHARD-v2 R4)",
             "reporter.arm_row_deadline(self.reported.0, timer).await", "reporter.arm_row_deadline(db.0, timer).await"),
            ("the pool arms and ends a deadline under the database the writer reports under, not the one whose head holds the roots (SHARD-v2 R4)",
             "reporter.row_deadlines_ended(self.reported.0, &self.ended).await", "reporter.row_deadlines_ended(self.db.0, &self.ended).await"),
            ("a deadline arms with the hint of the shard whose frame decided it (SHARD-v2 R4)",
             "let timer = |armed: Armed| RowDeadlineDue {\n                target,", "let timer = |armed: Armed| RowDeadlineDue {\n                target: DueTarget::Unsharded,"),
            ("home's deadline sink names home's database, whose id the pool knows (SHARD-v2 R4)",
             "rtdb_store::register::Db(self.db_log.database),\n        ))", "rtdb_store::register::Db(uuid::Uuid::nil()),\n        ))"),
            ("a due's target is typed: unsharded, or a shard of a database of shards, never a shard number (SHARD-v2 R4)",
             "    Shard(ShardId),\n}", "    Shard(u32),\n}"),
            ("a due's target is typed: unsharded, or a shard of a database of shards, never a shard number (SHARD-v2 R4)",
             "    #[default]\n    Unsharded,", "    Unsharded,"),
            ("a timer of a database of one shard encodes without a target, so its bytes are today's (SHARD-v2 R4)",
             "#[serde(default, skip_serializing_if = \"DueTarget::is_unsharded\")]\n    pub target: DueTarget,\n}\n\n/// The folded",
             "pub target: DueTarget,\n}\n\n/// The folded"),
            ("a due of a database of one shard encodes without a target, so its bytes are today's (SHARD-v2 R4)",
             "#[serde(default, skip_serializing_if = \"DueTarget::is_unsharded\")]\n    pub target: DueTarget,",
             "pub target: DueTarget,"),
            ("a due's slot is resolved when it fires, by home's writer, and the hint names no database (SHARD-v2 R4)",
             "DueTarget::Shard(_) => self.work.deadline_holder(db, row).await?,", "DueTarget::Shard(_) => DeadlineHolder::at(db),"),
            ("home's writer resolves the owner of the row's place from its placement at its head, through owner_at (SHARD-v2 R4)",
             "self.owner_at(place, Version(self.placement.version()))?", "self.owner_at(place, Version(0))?"),
            ("the node resolves a shard's deadline through the writer that holds home, and wakes it where none is held (SHARD-v2 R4)",
             "reads.deadline_owner(home.0, &row.table, &row.row_key)?", "reads.deadline_owner(home.0, &row.table, &[])?"),
            ("a due is fired against the database that holds its slot, and recorded under home (SHARD-v2 R4)",
             "&memory, pool, holder.database);\n    let row = RowAddress", "&memory, pool, db);\n    let row = RowAddress"),
        ):
            self.check_rejected_replacements(shell, law, original, (replacement,))
        for original, replacement in (
            ("pub mod fired_dues;\n", "pub mod fired_dues;\npub mod shard_homes;\n"),
            ("    async fn classify_head(&self, db: Db) -> Result<HeadFireState> {",
             "    async fn owning(&self, db: Db) -> Result<Db> { Ok(db) }\n    async fn classify_head(&self, db: Db) -> Result<HeadFireState> {"),
            ("    pub(crate) fn timer_notices(&self)", "    pub fn shard_homes(&self) {}\n    pub(crate) fn timer_notices(&self)"),
        ):
            self.check_forbidden_replacements(
                shell, "the shard-home register and the owning resolver are gone: a headless database's due is superseded (SHARD-v2 R4)",
                original, (replacement,),
            )

    def test_a_fired_deadline_page_filters_before_it_merges_and_a_held_copy_follows_its_place(self):
        shell = "shard-holder-reads"
        gate = "if !admits.admits(&due).await? { continue; }"
        for law, original, mutants in (
            ("a fired-deadline page applies the caller's authority to an entry before it is counted or named by a position (SHARD-v2 R30)",
             gate, ("", "examined += 1;\n                " + gate, "if false && !admits.admits(&due).await? { continue; }")),
            ("a fired-deadline page applies the caller's authority to an entry before it is counted or named by a position (SHARD-v2 R30)",
             "after = scan.clone();", ("after = FiredDuePosition::from_name(entry.name.clone());", "")),
            ("a fired-deadline page walks the index by its own scan position, so a refused entry is passed without naming it in a token (SHARD-v2 R30)",
             "fired.row_page(&pool, selection, scan.as_ref(), want)", ("fired.row_page(&pool, selection, after.as_ref(), want)",)),
            ("a held copy is retained where its source place lies, as a router row is retained where its generation's place lies (SHARD-v2 R33)",
             "router_place(effect).or_else(|| hold_place(effect))", ("router_place(effect)",)),
            ("a held copy is retained where its source place lies, as a router row is retained where its generation's place lies (SHARD-v2 R33)",
             "retained.effects.retain(|effect| logical(effect).is_none());", ("retained.effects.retain(|effect| router_place(effect).is_none());",)),
            ("only a copy in sys.held names a hold place (SHARD-v2 R33)",
             "if *table != held_table().table.table_ref() {\n        return None;\n    }", ("",)),
            ("a held copy's place is its source_place column (SHARD-v2 R33)",
             "Some(Value::Binary(place)) => Some((source, place.clone())),", ("Some(Value::Binary(_)) => Some((source, Vec::new())),",)),
            ("a kept-total carry is retained where its row's logical place lies, as a router row is (SHARD-v2 ix-guard, R28)",
             ".or_else(|| carry_place(effect));", (";",)),
            ("only an erase that kept a count names a carry place (SHARD-v2 ix-guard, R28)",
             "if kept_counts.is_empty() {\n        return None;\n    }", ("",)),
            ("a carry's place is the place of its row's key (SHARD-v2 ix-guard, R28)",
             "split_key(key).map(|(place, _)| (table.clone(), place.to_vec()))", ("Some((table.clone(), Vec::new()))",)),
        ):
            self.check_rejected_replacements(shell, law, original, mutants)
        self.check_forbidden_replacements(
            shell, "a fired-deadline page never filters by the caller's authority after it has verified an entry at its holder (SHARD-v2 R30)",
            "                dues.push(due);\n                if dues.len() >= limit {",
            ("                if !admits.admits(&FiredDue { db: due.db, timer: due.timer() }).await? { continue; }\n"
             "                dues.push(due);\n                if dues.len() >= limit {",),
        )

    def test_each_owner_publishes_its_label_epochs_and_a_read_sums_the_admitted_ones_across_owners_under_one_cap(self):
        shell = "shard-text-epochs"
        r36 = "SHARD-v2 ix-stats, R36"
        placed = "meta.shard_placement().is_absent()"
        for law, original, mutants in (
            (f"each owner publishes the label epochs of the places it holds in its own head on apply, placed or not ({r36})",
             "let epoch_eligible = !defined.def.valid_time;",
             (f"let epoch_eligible = !defined.def.valid_time && {placed};", "let epoch_eligible = false;")),
            (f"a placed owner republishes an erased place's epochs only where it holds the place ({r36})",
             "if !meta.shard_placement().is_absent() && rows.is_empty() && !held.contains(&(table, place.clone())) { continue; }",
             ("", "if false { continue; }", "if !meta.shard_placement().is_absent() && rows.is_empty() { continue; }")),
            (f"a place's statistics are read from the owner the cut routed it to, at the cut's version ({r36})",
             "self.cut.part(*shard).map(PinnedShard::head)",
             ("self.cut.part(ShardId::HOME).map(PinnedShard::head)",)),
            (f"an owner's partitions are admitted and summed by the one function a single database's read uses ({r36})",
             "head, &erasures, key, place, terms, access, self.cut.version(), self.time, limit,",
             ("head, &erasures, key, place, terms, RowAccess::All, self.cut.version(), head.cut().system_time, limit,",
              "head, &erasures, key, place, terms, access, self.cut.version(), head.cut().system_time, usize::MAX,",
              "head, &erasures, key, place, terms, access, Version(u64::MAX), self.time, limit,")),
            (f"one partition budget spans every owner of the read ({r36})",
             "let mut budget = PartitionBudget::new(access, places.len())?;",
             ("let mut budget = PartitionBudget::new(access, 1)?;",
              "let mut budget = PartitionBudget { remaining: 64 };")),
            (f"one partition budget spans every owner of the read ({r36})",
             "self.text_statistics(key, place, terms, access, budget.remaining())?",
             ("self.text_statistics(key, place, terms, access, 64)?",)),
            (f"each place charges the epochs it admitted to the read's budget ({r36})",
             "budget.spend(&local.epochs);", ("",)),
            (f"a pinned read judges expiry and visibility at the cut's system time, never an owner head's ({r36})",
             "let time = cut.time(source).await?;",
             ("let time = cut.parts().next().map_or(Timestamp::MIN, |part| part.head().cut().system_time);", "let time = Timestamp::MIN;")),
            (f"a sealed witness records each owner part's label-epoch observation (SHARD-v2 ix-guard, R26; R36)",
             "published.iter().map(OwnerStatistics::observation).collect()",
             ("published.iter().take(1).map(OwnerStatistics::observation).collect()",)),
            (f"a reader whose admitted labels exceed the cap over the read's places reads the exact summary ({r36})",
             "if per_place.saturating_mul(places) > remaining { return Err(PartitionLimit); }",
             ("if per_place > remaining { return Err(PartitionLimit); }", "")),
            (f"a place's admitted epochs are charged against the whole read's cap ({r36})",
             "self.remaining = self.remaining.saturating_sub(epochs.len());",
             ("self.remaining = self.remaining.saturating_sub(0);", "")),
            (f"a head's published statistics are the admitted label partitions at the cut, within the read's remaining cap ({r36})",
             "epochs.select(at, clock.0, allowed, &terms, limit)",
             ("epochs.select(at, clock.0, None::<[Option<[u8; 32]>; 0]>, &terms, limit)",
              "epochs.select(at, clock.0, allowed, &terms, usize::MAX)",
              "epochs.select(at, system_time.0, allowed, &terms, limit)")),
            (f"a single database's read sums through the same function as an owner of a pinned cut ({r36})",
             "head, erasures, key, place, terms, access, cut.basis.version(), cut.system_time, limit,",
             ("head, erasures, key, place, terms, RowAccess::All, cut.basis.version(), cut.system_time, limit,",
              "head, erasures, key, place, terms, access, cut.basis.version(), cut.system_time, usize::MAX,")),
        ):
            self.check_rejected_replacements(shell, law, original, mutants)
        for law, original, mutants in (
            (f"text epoch publication is never gated on the database being unplaced ({r36})",
             "let epoch_eligible = !defined.def.valid_time;",
             (f"let epoch_eligible = !defined.def.valid_time && {placed};",)),
            (f"an erase republishes the replacement epochs on a placed owner too ({r36})",
             "if places.is_empty() { return Ok(()); }",
             (f"if places.is_empty() || !{placed} {{ return Ok(()); }}",)),
            (f"an owner's prefetch reads the history its epochs bootstrap from, placed or not ({r36})",
             "        let registry = cells::definitions();\n        let mut definitions = derive::registry_definitions(",
             (f"        if !self.head.{placed} {{ return Ok(BTreeSet::new()); }}\n"
              "        let registry = cells::definitions();\n        let mut definitions = derive::registry_definitions(",)),
            (f"an owner's prefetch reads the definitions an erase's republish needs, placed or not ({r36})",
             "let erase_statistics = tx.effects.iter()",
             (f"let erase_statistics = self.head.{placed}\n            && tx.effects.iter()",)),
            (f"no owner head's own time reaches a pinned read's statistics ({r36})",
             "self.cut.version(), self.time, limit,",
             ("self.cut.version(), head.cut().system_time, limit,",)),
            (f"the shard layer never reads a label or sums epochs itself ({r36})",
             "let erasures = rtdb_fold_persisted::read::masks(head);",
             ("let erasures = rtdb_fold_persisted::read::masks(head);\n        let _ = head.snapshot().lineage_keys().text_statistics_label(&[]);",
              "let erasures = rtdb_fold_persisted::read::masks(head);\n        let _ = head.meta.text_epochs(key, place).map(|epochs| epochs.select(self.cut.version(), 0, None::<[Option<[u8; 32]>; 0]>, &[], limit));")),
        ):
            self.check_forbidden_replacements(shell, law, original, mutants)

    def test_a_hold_is_ordered_by_the_owner_of_its_source_place_and_never_mixed_into_a_global_record_of_another(self):
        shell = "shard-holder-reads"
        check = ("crate::typed::hold_places::require_owned_holds(\n"
                 "                &decided.effects, view.meta().shard_placement(), Version(position),\n"
                 "                &crate::typed::placer::Locator::new(view.head, typed_places), rtdb_format::log_record::shard::ShardId::HOME,\n"
                 "            )?;")
        for law, original, mutants in (
            ("a hold is ordered by the decision of the owner of its source place, which for an erase, a global record, is home (SHARD-v2 R33)",
             check, ("", check.replace("Version(position)", "Version(0)"), check.replace("&decided.effects", "&[]"),
                     check.replace("rtdb_format::log_record::shard::ShardId::HOME", "rtdb_format::log_record::shard::ShardId(1)"))),
            ("a hold whose source place another shard than the deciding one owns at the grant is refused as a global mixed with placed writes (SHARD-v2 R33, §5)",
             "if hold_owners(effects, placement, grant, places)?.iter().any(|owner| *owner != deciding) {",
             ("if false {", "if hold_owners(effects, placement, grant, places)?.iter().any(|owner| *owner == deciding) {",
              "if hold_owners(effects, placement, grant, places)?.is_empty() {")),
            ("the owners of the held copies are the owners of their source places at the grant (SHARD-v2 R33)",
             "placement.owner_at(places.place(&table, &place), grant.0)?.shard",
             ("placement.owner(places.place(&table, &place)).shard", "placement.owner_at(places.place(&table, &place), 0)?.shard",
              "placement.owner_at(Place::Home, grant.0)?.shard")),
        ):
            self.check_rejected_replacements(shell, law, original, mutants)

    def test_the_shard_layer_never_orders_ranked_results_and_applies_a_total_s_overflow_policy_once(self):
        shell = "shard-ranked-merge"
        fused = "Self::Fused => other.score.cmp(&score)"
        for law, original, mutants in (
            ("the Fuse order is descending score, then ascending place, row id and valid-time start (SHARD-v2 ix-stats, R34)",
             ".then_with(|| (place, id).cmp(&(other_place, other_id))),",
             (".then_with(|| (id, place).cmp(&(other_id, other_place))),",
              ".then_with(|| (place, id).cmp(&(other_place, other_id))).reverse(),")),
            ("the Fuse order is descending score, then ascending place, row id and valid-time start (SHARD-v2 ix-stats, R34)",
             fused, ("Self::Fused => score.cmp(&other.score)",)),
            ("the Fuse order ends at the effective valid-time start (SHARD-v2 ix-stats, R34)",
             "Self::Fused => valid_from.cmp(&other.valid_from),",
             ("Self::Fused => other.valid_from.cmp(&valid_from),", "Self::Fused => Ordering::Equal,")),
            ("a ranked cursor binds both component ranks (SHARD-v2 ix-stats, R34)",
             "if after.is_some_and(|cursor| cursor.ranking != ranking) {", ("if false {",)),
            ("a single owner's answer is the partial finished once (SHARD-v2 ix-stats, R35)",
             "finish(partial(read, ranges, valid, now, sums), overflow)",
             ("finish(partial(read, ranges, valid, now, sums), Overflow::Clamp)",)),
        ):
            self.check_rejected_replacements(shell, law, original, mutants)
        for law, original, mutants in (
            ("the shard layer never orders or merges ranked results itself; it hands out sources and the typed engine is the only comparator (SHARD-v2 ix-stats, R34)",
             "self.parts.iter().flat_map(|(shard, part)| {",
             ("std::collections::BinaryHeap::<u8>::new();\n        self.parts.iter().flat_map(|(shard, part)| {",
              "Vec::<u8>::new().sort();\n        self.parts.iter().flat_map(|(shard, part)| {")),
            ("the shard layer holds no second Total path: a total is the typed engine's partial/combine/finish over SectionSource::owner_sections (SHARD-v2 R35)",
             "    pub fn published_statistics(",
             ("    pub fn total_partials(", "    pub fn total<R>(")),
            ("a wide partial applies no overflow policy; only the final boundary does (SHARD-v2 ix-stats, R35)",
             "    let window = valid.section_window();\n    ranges.iter().fold(WideSummary::zero(sums), |total, range| {",
             ("    let window = valid.section_window();\n    let _ = i256::ZERO.to_i128();\n    ranges.iter().fold(WideSummary::zero(sums), |total, range| {",
              "    let window = valid.section_window();\n    let _ = Overflow::Clamp;\n    ranges.iter().fold(WideSummary::zero(sums), |total, range| {")),
        ):
            self.check_forbidden_replacements(shell, law, original, mutants)

    def test_a_kept_total_carry_moves_with_its_place_from_the_givers_head_and_is_durable_before_adopted(self):
        shell = "shard-kept-totals"
        durable = "    // The giver is the only copy of the carries until home's root holds them: it is disposed of only once they are durable.\n    if !carries_durable {\n"
        stats = "SHARD-v2 ix-stats, R27"
        for law, original, mutants in (
            (f"a handoff reads the giver's text epoch sets of the moved places from its head, whole ({stats})",
             "let epochs = giver.meta.moved_text_epochs(|table, at| moved.holds_carry(table, at));", ("let epochs = Vec::new();",)),
            (f"the receiver's epoch sets of the moved places become exactly the giver's ({stats})",
             "let meta = head.meta.with_handed_text_epochs(|table, at| moved.holds_carry(table, at), &epochs);",
             ("let meta = head.meta.as_ref().clone();",)),
            (f"an epoch handoff is keyed by the Place and writes nothing before the receiver's Place is durable ({stats})",
             "fn carry_text_epochs(&mut self, giver: &HeadState, place: Version, places: &[PlaceRange]) -> Result<bool> {\n        if self.adopted(place) {\n            return Ok(false);\n        }\n        self.require_placed()?;",
             ("fn carry_text_epochs(&mut self, giver: &HeadState, place: Version, places: &[PlaceRange]) -> Result<bool> {\n        if self.adopted(place) {\n            return Ok(false);\n        }",
              "fn carry_text_epochs(&mut self, giver: &HeadState, place: Version, places: &[PlaceRange]) -> Result<bool> {\n        self.require_placed()?;")),
            (f"a handoff counts as carrying when it moved a kept count or an epoch set, so the same flush covers both ({stats})",
             "Ok(counts || epochs)", ("Ok(counts)", "Ok(epochs)")),
            (f"a head's epoch sets of some places are those it holds at them, each whole ({stats})",
             ".filter(|((key, place), _)| keep(&key.table, place))\n            .map(|((key, place), epochs)| (key.clone(), place.clone(), Arc::clone(epochs))).collect()",
             (".map(|((key, place), epochs)| (key.clone(), place.clone(), Arc::clone(epochs))).collect()",)),
            (f"a handed epoch set replaces the receiver's stale sets at the moved places and only those ({stats})",
             "next.retain_text_epochs(|key, place| !keep(&key.table, place));", ("next.retain_text_epochs(|_, place| true);",)),
            (f"a handed epoch set is installed only at a moved place ({stats})",
             "if keep(&key.table, place) {\n                map.insert(", ("if true {\n                map.insert(",)),
            (f"an adoption publishes the receiver's carries and epoch sets before it appends its Adopted, whoever calls it ({stats})",
             "    receiver.publish_carries(flush, carried).await?;\n    receiver.append_adopted",
             ("    receiver.append_adopted", "    let _ = (flush, carried);\n    receiver.append_adopted")),
        ):
            self.check_rejected_replacements(shell, law, original, mutants)
        for law, original, mutants in (
            ("a handoff reads the giver's carries of the moved places from its head, root and tail alike, never the replayed tail alone (SHARD-v2 ix-guard, R28, V8)",
             "let carries = giver.meta.moved_carries(|table, at| moved.holds_carry(table, at));", ("let carries = Default::default();",)),
            ("the receiver's carries of the moved places become exactly the giver's, so none of its stale copy survives (SHARD-v2 ix-guard, R28, V8)",
             "let meta = head.meta.with_handed_carries(|table, at| moved.holds_carry(table, at), &carries)?;",
             ("let meta = head.meta.as_ref().clone();",)),
            ("a carry handoff is keyed by the Place and writes nothing before the receiver's Place is durable (SHARD-v2 ix-guard, R28, V8)",
             "self.require_placed()?;\n        let moved = MovedPlaces::new(places, Locator::new(self.pipeline.durable().head(), self.typed_places));\n        let carries",
             ("let moved = MovedPlaces::new(places, Locator::new(self.pipeline.durable().head(), self.typed_places));\n        let carries",)),
            ("a repeated carry handoff finds the same counts and changes none (SHARD-v2 ix-guard, R28, V8)",
             "if head.meta.moved_carries(|table, at| moved.holds_carry(table, at)) == carries {\n            return Ok(carried);\n        }",
             ("",)),
            ("carries are made durable by flushing the writer, only when the handoff carried some (SHARD-v2 ix-guard, R28, V8)",
             "flush.flush(self, through).await?;", ("let _ = through;",)),
            ("carries are made durable by flushing the writer, only when the handoff carried some (SHARD-v2 ix-guard, R28, V8)",
             "let Some(flush) = flush.filter(|_| due) else { return Ok(true) };",
             ("let Some(flush) = flush else { return Ok(true) };", "let Some(flush) = flush.filter(|_| false) else { return Ok(true) };")),
            ("a head's carries of some places are its kept counts at those places (SHARD-v2 ix-guard, R28, V8)",
             ".filter(|((section, place, _), _)| keep(&section.table, place))\n            .map(|(key, rows)| (key.clone(), *rows)).collect()",
             (".map(|(key, rows)| (key.clone(), *rows)).collect()",)),
            ("a handed carry replaces the receiver's stale counts at the moved places and only those (SHARD-v2 ix-guard, R28, V8)",
             "for key in stale {\n            kept.remove(&key);\n        }", ("for key in stale {\n            drop(key);\n        }",)),
            ("a handed carry replaces the receiver's stale counts at the moved places and only those (SHARD-v2 ix-guard, R28, V8)",
             "if keep(&key.0.table, &key.1) && *rows != 0 {", ("if *rows != 0 {",)),
            ("a split's receiver carries the moved places' kept totals from the giver's head before its Adopted (SHARD-v2 ix-guard, R28, V8)",
             "    let carried = receiver.carry_kept_totals(giver_head, handoff.place, &handoff.places)?;\n", ("    let carried = false;\n",)),
            ("a merge into home publishes the carries it folded before it appends its Adopted (SHARD-v2 ix-guard, R28, V8)",
             "        carries_durable = home_writer.publish_carries(flush, carried).await?;\n", ("",)),
            ("a merge into home publishes the carries it folded before it appends its Adopted (SHARD-v2 ix-guard, R28, V8)",
             "        carries_durable = home_writer.publish_carries(flush, carried).await?;\n        let root = giver_root.as_ref().map(|root| root.root.digest);\n        home_writer.append_adopted(handoff.place, shard, root, tail).await?\n",
             ("        let root = giver_root.as_ref().map(|root| root.root.digest);\n        let adopted = home_writer.append_adopted(handoff.place, shard, root, tail).await?;\n        carries_durable = home_writer.publish_carries(flush, carried).await?;\n        adopted\n",)),
            ("a merged giver is disposed of only once the carries are durable, beside its re-admission (SHARD-v2 ix-guard, R28, V8)",
             durable, ("    {\n",)),
            ("a merge driven from home publishes the carries it folded from the followed head before it appends its Adopted (SHARD-v2 ix-guard, R28, V8)",
             "            carries_durable = home_writer.publish_carries(flush, carried).await?;\n", ("",)),
            ("a merge driven from home disposes of the giver only once the carries are durable (SHARD-v2 ix-guard, R28, V8)",
             "    if !carries_durable {\n", ("    if false {\n",)),
            ("a receiver on another node carries from the giver's head it is handed (SHARD-v2 ix-guard, R28, V8)",
             "adopt_tail(complete, home_log, giver_log, giver_head, handoff, receiver, frontier, unpublished, flush)",
             ("adopt_tail(complete, home_log, giver_log, &HeadState::default(), handoff, receiver, frontier, unpublished, flush)",)),
            ("a split's giver hands its head, not its log tail, to the receiver's adoption (SHARD-v2 ix-guard, R28, V8)",
             "&giver_head, &handoff, &mut writer", ("&base, &handoff, &mut writer",)),
            ("a split's receiver root, listed in the root of roots, holds the carries before its Adopted is appended (SHARD-v2 ix-guard, R28, V8)",
             "            self.flush_shard(receiver).await?;\n            self.publish().await?;\n        }\n", ("        }\n",)),
            ("a split's receiver root, listed in the root of roots, holds the carries before its Adopted is appended (SHARD-v2 ix-guard, R28, V8)",
             "            self.publish().await?;\n        }\n        let writer", ("            self.flush_shard(receiver).await?;\n        }\n        let writer",)),
            ("a split's receiver root, listed in the root of roots, holds the carries before its Adopted is appended (SHARD-v2 ix-guard, R28, V8)",
             "        if carried {\n", ("        if false {\n",)),
            ("a merge into home flushes through the catalog flush before it appends its Adopted (SHARD-v2 ix-guard, R28, V8)",
             "root, unpublished, Some(&self.flush))", ("root, unpublished, None)",)),
            ("a merge driven from home flushes through the catalog flush before it appends its Adopted (SHARD-v2 ix-guard, R28, V8)",
             "unpublished, Some(&sharded.flush))", ("unpublished, None)",)),
        ):
            self.check_rejected_replacements(shell, law, original, mutants)
        self.check_forbidden_replacements(
            shell, "a split appends Adopted only through the staged path that publishes the carries first, never adopt_own (SHARD-v2 ix-guard, R28, V8)",
            "        let (tail, carried) = stage_adoption(", ("        let (tail, carried) = adopt_own(",))

    def test_a_row_deadline_slot_moves_with_its_place_and_a_missing_one_is_a_fault(self):
        shell = "shard-slots-move"
        for law, original, replacement in (
            ("a split's receiver carries the moved places' deadline slots into its own database before its Adopted (SHARD-v2 R12, SHARD-v1 V8)",
             "receiver.carry_slots(giver_log, &handoff.places).await?;", ""),
            ("a merge into home carries the giver's deadline slots before home's Adopted (SHARD-v2 R12, V8)",
             "home_writer.carry_slots(port.log().as_ref(), &handoff.places).await?;", ""),
            ("a receiver's port holds the moved slots in the database it appends to (SHARD-v2 R12, V8)",
             "self.log().adopt_slots(moved, slots).await", "Ok(())"),
            ("a merge driven from home carries the giver's slots, read from its taken-over database, before home's Adopted (SHARD-v2 R12, V8)",
             "home_writer.carry_slots(log.as_ref(), &handoff.places).await?;", ""),
            ("home's port holds the slots of a merge in home's own database (SHARD-v2 R12, V8)",
             "self.log.adopt_slots(moved, slots).await", "Ok(())"),
            ("a handoff reads the giver's slots of the moved places and gives them to the receiver's port (SHARD-v2 R12, V8)",
             "giver.moved_slots(&moved).await?", "Default::default()"),
            ("a handoff reads the giver's slots of the moved places and gives them to the receiver's port (SHARD-v2 R12, V8)",
             "self.port.adopt_slots(&moved, slots).await", "Ok(())"),
            ("the receiver's slots of the moved places become exactly the giver's, so none of its stale copy survives (SHARD-v2 R12, V8)",
             ".into_keys().filter(|row| moved(row)).map(|row| (row, Slots::default())).collect();",
             ".into_keys().filter(|row| false).map(|row| (row, Slots::default())).collect();"),
            ("the receiver's slots of the moved places become exactly the giver's, so none of its stale copy survives (SHARD-v2 R12, V8)",
             "changes.extend(incoming);", "drop(incoming);"),
            ("a handoff carries only the slots of the rows the moved places hold (SHARD-v2 R12, V8)",
             "slots.retain(|row, _| moved(row));", "slots.retain(|_, _| true);"),
            ("a receiver publishes the carried slots by one head CAS over the roots it holds, once per Place (SHARD-v2 R12, V8)",
             "index.stage_handed(roots, slots.clone(), &|row| moved.holds(row)).await?;",
             "index.stage_handed(roots, slots.clone(), &|_| false).await?;"),
            ("a receiver publishes the carried slots by one head CAS over the roots it holds, once per Place (SHARD-v2 R12, V8)",
             "match seat.log.compare_row_deadline_roots(observed, next).await {",
             "match seat.log.compare_row_deadline_roots(observed, roots).await {"),
            ("a memory log makes the slots of the moved places exactly the giver's (SHARD-v2 R12, V8)",
             "slots.retain(|(table, row_key, _), _| !moved.holds(&RowAddress { table: table.clone(), row_key: row_key.clone() }));",
             "slots.retain(|_, _| true);"),
            ("a fire whose slot moved with its place and is missing is a fault, never a quiet end (SHARD-v2 R12)",
             "if holder.moved && index.slots(roots, &row).await?.is_empty() {",
             "if false && index.slots(roots, &row).await?.is_empty() {"),
            ("a fire whose slot moved with its place and is missing is a fault, never a quiet end (SHARD-v2 R12)",
             "                return Err(error);\n            }\n            return Ok(true);",
             "                return Ok(true);\n            }\n            return Ok(true);"),
            ("a missing slot raises a declared fault code (SHARD-v2 R12)",
             "crate::errors::ROW_DEADLINE_SLOT_MISSING, format!(", "crate::errors::ROW_DEADLINE_PAYLOAD, format!("),
            ("a due is known moved when its owner now is not the shard that armed it (SHARD-v2 R12)",
             "if armed_by != owner.shard)", "if armed_by == owner.shard)"),
            ("the missing slot's code is a Fault, an incident (SHARD-v2 R12)",
             'Code = Code::new("rtdb.cell/row-deadline-slot-missing", Kind::Fault(FaultKind::Internal));',
             'Code = Code::new("rtdb.cell/row-deadline-slot-missing", Kind::Unavailable(UnavailableKind::Unavailable));'),
            ("a pending-dues page reads home's database and every owning shard database (SHARD-v2 R12)",
             ".chain(shards.iter().map(|held| (held.shard, held.db, held.roots)))", ".chain(std::iter::empty())"),
            ("a fired slot is listed only from the database of the shard that owns its row's place now, never from a giver's stale copy (SHARD-v2 R12)",
             "if owner_of(&head, database, &row.row).0 != shard { continue; }", ""),
            ("a pending-dues cursor binds every owning database's roots (SHARD-v2 R12)",
             "pending_cursor_root(read.roots, &shard_roots, suspended)", "pending_cursor_root(read.roots, &[], suspended)"),
            ("a row's pending slot is read at the database of the shard that owns its place now (SHARD-v2 R12)",
             "let (owner, db) = owner_of(&head, database, &row);", "let (owner, db) = (ShardId::HOME, Db(database));"),
            ("every shard that owns a place, and no merged one, has its database read (SHARD-v2 R12)",
             ".filter(|(shard, _)| !placement.ranges_of(*shard).is_empty())", ".filter(|(_, _)| true)"),
            ("the pool's fired-index check resolves the row's slot through the placement owner, and reads that owner's database (SHARD-v2 R12)",
             "owners.deadline_database(due.db, &due.timer.table, &due.timer.row_key).await?", "owners.deadline_database(due.db, &due.timer.table, &[]).await?"),
            ("the pool's fired-index check resolves the row's slot through the placement owner, and reads that owner's database (SHARD-v2 R12)",
             "self.standing_at(pool, due, holder).await?;", "self.standing_at(pool, due, due.db).await?;"),
            ("a slot whose owner cannot be resolved here is never judged spurious (SHARD-v2 R12)",
             "FiredStanding::Spurious if !resolved => FiredStanding::Undecided,", "FiredStanding::Spurious if false => FiredStanding::Undecided,"),
            ("the fired-index check reads the slots of the database it resolved, not the due's (SHARD-v2 R12)",
             "&memory, pool, holder);", "&memory, pool, due.db);"),
            ("the pool's owner resolver is the one a fire reads: home's writer names the owner of the row's place (SHARD-v2 R4, R12)",
             "reads.deadline_owner(home.0, table, row_key)?.database", "reads.deadline_owner(home.0, table, &[])?.database"),
            ("the node installs its placement-owner resolver into the pool's head access (SHARD-v2 R12)",
             "settings.heads.access().install_deadline_owners(agent.deadline_owners());", ""),
        ):
            self.check_rejected_replacements(shell, law, original, (replacement,))

    def test_a_router_generation_is_its_place_s_and_its_owner_orders_it_and_every_holder_retires_its_copy(self):
        shell = "shard-routers"
        for law, original, replacements in (
            ("only the place's current owner, at its own epoch, orders a router change (SHARD-v2 ix-routers I3)",
             "owner.shard == self.shard && owner.epoch.is_none_or(|epoch| epoch == self.epoch)",
             ("true && owner.epoch.is_none_or(|epoch| epoch == self.epoch)", "owner.shard == self.shard && true")),
            ("a retirement of a held copy is the one router change a shard that is not the owner orders (SHARD-v2 ix-routers I3)",
             "matches!(request.change, RouterChange::Retire { .. })", ("matches!(request.change, RouterChange::Stage { .. })",)),
            ("the owner is judged before the grant is asked (SHARD-v2 ix-routers I3)",
             "        self.require_router_authority(kernel)?;\n", ("",)),
            ("a change planned before a newer erase ledger entry is refused and planned again (SHARD-v2 ix-routers I3)",
             "if self.family.overtaken(planned) {", ("if false {",)),
            ("a change is decided under the grant of this shard's epoch and seat (SHARD-v2 ix-routers I3)",
             "self.check_grant(&grant)?;", ("",)),
            ("a shard retires the copy it holds in its own stream, planned against the ledgers it read (SHARD-v2 ix-routers I3)",
             "self.commit_router(planned.clone(), request).await?.basis.position()", ("erased_at.0 + 1",)),
            ("a shard that holds no copy reports only after it applied the erase (SHARD-v2 ix-routers I3)",
             "if applied <= erased_at {", ("if false {",)),
            ("a tail a receiver adopts keeps a router generation where its logical place lies (SHARD-v2 ix-routers I3)",
             "tx.retaining_places_and_routers(&head, owns, self.typed_places)?", ("tx.retaining_places(&head, owns)?",)),
            ("a copied tail folds a router generation by its logical place (SHARD-v2 ix-routers I3)",
             "placement.owner(place).shard == own, self.typed_places)?;", ("placement.owner(place).shard == own, |_, _, _| Place::Home)?;",)),
            ("a router lifecycle row is kept where its scope's place lies, never at home (SHARD-v2 ix-routers I3)",
             "logical(effect).is_some_and(|(table, place)| owns(places(head, &table, &place)))", ("logical(effect).is_some_and(|_| owns(Place::Home))",)),
            ("the router rows the home-class retention kept are replaced by those the logical place retains (SHARD-v2 ix-routers I3)",
             "retained.effects.retain(|effect| logical(effect).is_none());", ("retained.effects.retain(|_| true);",)),
            ("a router change goes to the shard that owns its place at home's placement map (SHARD-v2 ix-routers I3)",
             "let owner = self.home.placement().owner(located).shard;", ("let owner = ShardId::HOME;",)),
            ("a router change locates its place as the shard writers locate typed places (SHARD-v2 ix-routers I3)",
             ".typed_place(&table, &place);", (".typed_place(&table, &[]);",)),
            ("every shard that owns a range, and home, retires the copy it holds (SHARD-v2 ix-routers I3)",
             ".filter(|shard| !placement.ranges_of(*shard).is_empty()).collect();",
             (".filter(|_| false).collect();",)),
            ("every shard that owns a range, and home, retires the copy it holds (SHARD-v2 ix-routers I3)",
             "shards.insert(ShardId::HOME);", ("",)),
            ("each shard retires in its own stream (SHARD-v2 ix-routers I3)",
             "let retired = writer.retire_routers(erased_at, models).await?;",
             ("let retired: BTreeMap<rtdb_value::id::Iid, Version> = BTreeMap::new();",)),
            ("a database's witness is the version its last shard retired the model at (SHARD-v2 ix-routers I3)",
             "*held = (*held).max(at)", ("*held = (*held).min(at)",)),
            ("a member no shard runs on any more is witnessed at home's version (SHARD-v2 ix-routers I3)",
             "if !databases.contains_key(member) && !remote.contains(member) {", ("if false {", "if !databases.contains_key(member) {")),
            ("a shard another node runs is neither retired from here nor witnessed for (SHARD-v2 ix-routers I3)",
             "if shard != ShardId::HOME && self.runs_elsewhere(&placement, shard) {", ("if false {",)),
            ("a shard another node runs is neither retired from here nor witnessed for (SHARD-v2 ix-routers I3)",
             "remote.insert(database);\n                continue;", ("continue;",)),
            ("a shard reports its own witness under the database its stream lives in (SHARD-v2 ix-routers I3)",
             "RouterRetirement { database: *database.as_bytes(), model, retired_at }",
             ("RouterRetirement { database: [0; 16], model, retired_at }",)),
            ("the erase job stays pending until every member, a shard another node runs included, has a witness (SHARD-v2 ix-routers I3)",
             "model_ids.iter().copied()).is_none() {\n                return Err(router_retirement_pending());",
             ("model_ids.iter().copied()).is_none() {\n                continue;",)),
            ("a node that runs a shard retires its models in the shard's own stream (SHARD-v2 ix-routers I3)",
             "shard.router_witnesses(database, rtdb_value::coord::Version(position), models).await?",
             ("std::collections::BTreeSet::new()",)),
            ("a node that runs a shard records its witness among the erase's progress records, which the erase job reads (SHARD-v2 ix-routers I3)",
             "progress.write(issuer.0, position, &EraseProgress::RouterRetired(witness)).await?",
             ("drop(witness)",)),
            ("report_shard_routers has a caller: the owed pass of a node that runs a shard (SHARD-v2 ix-routers I3)",
             "if let Err(error) = report_shard_routers(opener, shard, database, issuer, position, &models).await {",
             ("if let Err(error) = Ok::<(), Anomaly>(()) {",)),
            ("a node that runs a shard reports every witness it still owes, read from the ledger and the progress records, so a restart loses none (SHARD-v2 ix-routers I3)",
             "if evidence.retired_routers(&own, rtdb_value::coord::Version(position), models.iter().copied()).is_some() { continue; }",
             ("if true { continue; }",)),
            ("a node that runs a shard reports every witness it still owes, read from the ledger and the progress records, so a restart loses none (SHARD-v2 ix-routers I3)",
             "|| !entry.shards().contains(&database) { continue; }",
             ("{ continue; }",)),
            ("a router change on a database of shards is ordered by the shard that owns the place (SHARD-v2 ix-routers I3)",
             "return self.database.sharded_or_refuse()?.commit_router(planned.clone(), request).await;", ("return Err(no_writer());",)),
            ("a database of shards retires its routers through its shards (SHARD-v2 ix-routers I3)",
             "return self.retire_sharded_routers(erased_at, &members, &models).await;", ("return Err(no_writer());",)),
            ("a model is retired only once the erase purged its stored copy (SHARD-v2 ix-routers I3)",
             "self.require_router_purge(erased_at, *model).await?;", ("",)),
            ("a shard database retires its models only once its punctures are logged (SHARD-v2 ix-routers I3)",
             "if unlogged.contains(&erased_at.0) {", ("if false {",)),
            ("the router surface waits for every member's retirement of every model (SHARD-v2 ix-routers I3)",
             "flat_map(|model| members.iter().map(move |member| (*member, model)))",
             ("flat_map(|model| members.iter().take(1).map(move |member| (*member, model)))",)),
            ("a retirement counts only from the member that holds the model (SHARD-v2 ix-routers I3)",
             "retirement.database == member &&", ("true &&",)),
            ("a retirement counts only after the erase (SHARD-v2 ix-routers I3)",
             "retirement.retired_at > erased_at", ("retirement.retired_at >= Version(0)",)),
            ("the erase job retires for the issuer and every shard database the ledger entry names (SHARD-v2 ix-routers I3)",
             "std::iter::once(db.0).chain(entry.shards())", ("std::iter::once(db.0)",)),
            ("the erase job waits until every member is covered (SHARD-v2 ix-routers I3)",
             "members.iter().any(|member| !evidence.covered.contains_key(member))", ("false",)),
            ("the erase job asks the writer to retire for every member (SHARD-v2 ix-routers I3)",
             "retire_erased_routers(at, members, models.into_keys().collect())",
             ("retire_erased_routers(at, std::iter::once(db.0).collect(), models.into_keys().collect())",)),
            ("the purge status waits for the retirement of every shard database the erase reached (SHARD-v2 ix-routers I3)",
             "std::iter::once(*issuer.as_bytes()).chain(entry.shards.iter().copied())", ("std::iter::once(*issuer.as_bytes())",)),
            ("a ranked read routes each place to the shard that owned it at the read's cut (SHARD-v2 ix-routers I4)",
             "self.owner_at(locate(&key.table, name), at)?.shard", ("self.owner_at(locate(&key.table, name), Version(u64::MAX))?.shard",)),
            ("a ranked read pins every owning shard under one cut (SHARD-v2 ix-routers I4)",
             "self.pin_cut(&routed.keys().copied().collect(), at)", ("self.pin_cut(&BTreeSet::from([ShardId::HOME]), at)",)),
            ("the ranked read holds its cut until it is dropped (SHARD-v2 ix-routers I4)",
             "Ok(RankedCut { cut, time, parts })", ("Ok(RankedCut { cut: self.pin_cut(&BTreeSet::new(), at).await?, time, parts })",)),
            ("both phases count the row versions the reader admitted (SHARD-v2 ix-routers I4)",
             ".with_admitted_versions(admitted.get(shard))", (".with_admitted_versions(None)",)),
        ):
            self.check_rejected_replacements(shell, law, original, replacements)

    def test_a_sql_stage_is_published_as_global_metadata_on_the_decision_basis(self):
        shell = "sql-stage-shares"
        v = "SHARD-v2 ix-stage"
        for law, original, mutants in (
            (f"a validated SQL stage-only record is the one refusal a cross decision still turns into shares ({v})",
             "let stage = refused && tx.is_sql_stage(&head.meta)?;",
             ("let stage = false;", "let stage = refused;")),
            (f"a validated SQL stage-only record is the one refusal a cross decision still turns into shares ({v})",
             "if refused && !stage {", ("if refused {", "if false {")),
            (f"a stage is a share of every shard, though it writes no row ({v})",
             "let writes = stage || share.effects()", ("let writes = share.effects()", "let writes = true || share.effects()")),
            (f"a stage record is public only as the validation that constrains it to hidden strictly additive declarations ({v})",
             "{ validate_stage(self, head) }", ("{ Ok(true) }", "{ Ok(false) }")),
            (f"a stage is staged across owners and a declaration already staged is not staged again ({v})",
             "if current.is_some_and(|definition| definition.staged_side_indexes.contains_key(&declaration.name)) {",
             ("if view.reads.across().is_some() || current.is_some_and(|definition| definition.staged_side_indexes.contains_key(&declaration.name)) {", "if false {")),
            (f"a refused record carries metadata or effects only as a validated stage ({v})",
             "&& !sql_stage", ("&& true", "&& sql_stage")),
        ):
            self.check_rejected_replacements(shell, law, original, mutants)

    def test_sql_vector_maintenance_uses_the_same_place_to_train_and_calibrate(self):
        for law, original, mutants in (
            ("a trained SQL router uses the numeric section entry's place as its scope",
             "Ok(Some(place)) => Some(Ok((place, entry.version))),",
             ("Ok(Some(place)) => Some(Ok((Vec::new(), entry.version))),",)),
            ("the activation sample reads the same place as its committed router",
             "let range = VectorCandidates::flat_range(&id.scope.place);",
             ('let range = VectorCandidates::flat_range(b"");',)),
        ):
            self.check_rejected_replacements("shard-calibration", law, original, mutants)

    def test_sql_epoch_publication_and_erasure_use_the_signed_place(self):
        for law, original, mutants in (
            ("SQL epochs use the signed locality for deadline deltas, term identities and checkpoint publication",
             "let labels = partitions.entry(place).or_default();",
             ("let labels = partitions.entry(Vec::new()).or_default();",)),
            ("SQL publishes epochs under the same place that keys the term counts",
             "meta.install_text_epochs(target.key.clone(), place, next);",
             ("meta.install_text_epochs(target.key.clone(), Vec::new(), next);",)),
            ("a named SQL erase clears the epochs under the erased put's canonical locality",
             "let place = sql::put_place(table, class, cells)?;",
             ("let place = Vec::new();",)),
        ):
            self.check_rejected_replacements("text-statistics-epoch", law, original, mutants)

    def test_placed_sql_activation_uses_all_owner_coverage(self):
        law = "SQL activation waits for complete coverage at the decision basis (wave 46 I5/I9)"
        for original, mutants in (
            ("Ok((key, coverage.complete()))", ("Ok((key, true))", "Ok((key, coverage.held > 0))")),
            ("if targets.iter().all(|target| coverage[&target.key])", ("if targets.iter().any(|target| coverage[&target.key])",)),
            ("if !incomplete { return Ok(Activation::Ready); }", ("return Ok(Activation::Ready);",)),
        ):
            self.check_rejected_replacements("sql-stage-shares", law, original, mutants)
        self.check_forbidden_replacements(
            "sql-stage-shares", "covered placed SQL declarations activate through the same decision as home (wave 46 I5/I9)",
            "if !incomplete { return Ok(Activation::Ready); }",
            ("if placed_activation { return Ok(Activation::Pending); }\n    if !incomplete { return Ok(Activation::Ready); }",),
        )

    def test_a_placed_sql_scan_reads_every_owner_under_one_pinned_capture(self):
        shell = "sql-pinned-capture"
        v = "SHARD-v2 ix-cut"
        for law, original, mutants in (
            (f"every partition of a read across shards holds its owner's pin at the one cut, or is marked missing ({v})",
             "let pin = pins.map_or(PartitionPin::Missing(shard), |pins| pins.of(shard));",
             ("let pin = PartitionPin::Whole;", "let pin = pins.map_or(PartitionPin::Whole, |pins| pins.of(shard));")),
            (f"a capture of a read across shards carries the pins it was admitted with ({v})",
             "reads, storage, self.pins.as_ref())", ("reads, storage, None)",)),
            (f"only a home table may be read from a partition with no pin ({v})",
             "PartitionPin::Missing(_) if self.read.snapshot().placement(table).is_home() => Ok(()),",
             ("PartitionPin::Missing(_) => Ok(()),", "PartitionPin::Missing(_) if true => Ok(()),")),
            (f"a placed table's partition with no pin refuses ({v})",
             "PartitionPin::Missing(shard) => Err(Anomaly::from_code(crate::errors::PIN_MISSING,",
             ("PartitionPin::Missing(shard) => Ok(()).map_err(|_: Anomaly| Anomaly::from_code(crate::errors::PIN_MISSING,",)),
            (f"an owner's pin must be held, or the read refuses ({v})",
             "owner.held.require_held()", ("Ok(())",)),
            (f"an owner part never reads above the cut its pin holds ({v})",
             "if self.read.cut().basis.position() > owner.cut.basis.position() {", ("if false {",)),
            (f"a SQL system-time cap keeps the partition's owner pin ({v})",
             "pin: self.pin,", ("pin: PartitionPin::Whole,",)),
            (f"a side-index scan of a partition requires the partition's owner pin before it reads sections ({v})",
             "partition.require_pinned(&scan.table.name.table)?;", ("", "partition.require_pinned(&scan.table.name.table).ok();")),
            ("an owner partition is judged at the pinned cut and its one time, never its head's (SHARD-v2 ix-cut)",
             'PartitionPin::Owner(owner) => owner.cut,', ('PartitionPin::Owner(_) => self.read.cut(),',)),
            ("an owner's declarations are those of its pinned head at the cut's time (SHARD-v2 ix-cut)",
             'declarations_at(&self.read.head().meta, self.cut_time())', ('declarations_at(&self.read.head().meta, Timestamp::MAX)', 'declarations_at(&self.read.head().meta, self.read.cut().system_time)')),
            ("an owner validates the table incarnation at the pin before resolving its declaration",
             "self.read.head().meta.definition_at(table, self.cut_time())",
             ("self.read.definition(table)", "self.read.head().meta.definition_at(table, self.read.cut().system_time)")),
            ('a side-index scan resolves its declaration from the pinned owner at the cut (SHARD-v2 ix-cut)',
             'partition.declaration(&scan.table.name.table, &claim.declaration_name)', ('partition.read().definition(&scan.table.name.table).and_then(|definition| definition.side_indexes.get(&claim.declaration_name)).cloned()',)),
            ("a placed text column's statistics are summed over every owner's places under one partition budget (SHARD-v2 ix-cut)",
             'let mut budget = epochs::PartitionBudget::new(access, place_count)', ('let mut budget = epochs::PartitionBudget::new(access, 0)',)),
            ("a placed text column's statistics are read from each pinned owner at the cut's version and time (SHARD-v2 ix-cut)",
             'cut.basis.version(), cut.system_time, valid_at, budget.remaining(),', ('read.cut().basis.version(), read.cut().system_time, valid_at, budget.remaining(),', 'cut.basis.version(), cut.system_time, valid_at, usize::MAX,')),
            ("a placed text column's statistics require every owner's pin (SHARD-v2 ix-cut)",
             'owner.require_pinned(table)?;\n        let read = owner.read();', ('let read = owner.read();',)),
            ("an inadmissible place discards the published corpus and uses the exact pinned sections",
             'else { return Ok(None); };\n            budget.spend(&published.epochs);',
             ('else { continue; };\n            budget.spend(&published.epochs);',)),
            ("an inadmissible place discards the published corpus and uses the exact pinned sections",
             'Ok(None) | Err(epochs::PartitionLimit) => {\n            for source in &sources {',
             ('Ok(None) | Err(epochs::PartitionLimit) => {\n            for source in sources.iter().take(1) {',)),
            ("an inadmissible place discards the published corpus and uses the exact pinned sections",
             'accumulate(&mut totals, exact);', ('drop(exact);',)),
            ("the SQL exact corpus uses the owner's system window at the admitted cut and expands placed patterns exactly",
             "let system_limit = database.partition_system_limit(owner, table);",
             ("let system_limit = Some(owner.read().head().cut().system_time);",)),
            ("the SQL exact corpus uses the owner's system window at the admitted cut and expands placed patterns exactly",
             "&& first.snapshot().placement(table).is_home()", ("",)),
            ("a placed router read takes the routers of the pinned owner at the cut's time (SHARD-v2 ix-cut)",
             'system_time: context.partition.cut_time() };', ('system_time: read.cut().system_time };',)),
            ("a vector read judges its calibration against the pinned cut's time (SHARD-v2 ix-cut)",
             'partition.bounds.system_time.lower() == partition.partition.cut_time()', ('partition.bounds.system_time.lower() == read.cut().system_time',)),
            ("a search read judges expiry at the pinned cut's time (SHARD-v2 ix-cut)",
             'let now = partition.partition.cut_time().0;', ('let now = partition.partition.read().cut().system_time.0;',)),
            ("a session write's read across shards carries the pins its basis took (SHARD-v2 ix-cut)",
             'DatabaseRead::sharded(self.cut, placement, parts, self.capture_pins())', ('DatabaseRead::sharded(self.cut, placement, parts, None)',)),
            ("a follower's cut is held by a read lease at the cut's version over every owner it reads (SHARD-v2 ix-cut)",
             'ReadLease::take(std::sync::Arc::clone(home), shards, at)', ('ReadLease::take(std::sync::Arc::clone(home), shards, rtdb_value::coord::Version(0))',)),
            ("a follower owner's pin is held while its read lease is (SHARD-v2 ix-cut)",
             'fn require_held(&self) -> Result<()> { self.lease.require_held() }', ('fn require_held(&self) -> Result<()> { Ok(()) }',)),
            ("a read across shards hands its pins to a session write's base (SHARD-v2 ix-cut)",
             'pins: parts.pins.clone() })', ('pins: None })',)),
            ('a read across shards opens its capture under the pins it holds (SHARD-v2 ix-cut)',
             'reads, files, pins.as_ref())', ('reads, files, None)',)),
            ("a transaction's reads across shards open every partition under the pins of its base (SHARD-v2 ix-cut)",
             'reads, storage, shards.pins.as_ref())?', ('reads, storage, None)?',)),
            ("a follower's read across shards takes its lease at home before it is admitted (SHARD-v2 ix-cut)",
             'Some(home) => cuts.leased(&home).await,', ('Some(_) => cuts,',)),
            (f"an owner's pin is held only while the cut's lease and the part's both are ({v})",
             "self.cut.require_held()?;", ("",)),
            (f"a read across shards pins every owner it touches at the version it answers at ({v})",
             "cuts.pinned = reads.pin_cut(shards,", ("cuts.pinned = None; drop(reads.pin_cut(shards,",)),
            ('a followed pool handle takes its port to home when it is opened (SHARD-v2 ix-interface 2)',
             'attach_home_port(followed, db_id, home).await', ('Ok(followed)',)),
            ('a database whose placement places no shard gets no port to home (SHARD-v2 ix-interface 2)',
             'if !head.shard_placement().has_placed_owners() { return false; }', ('',)),
            ('a follower of a database with placed shards holds the port to home of its database (SHARD-v2 ix-interface 2)',
             'followed.attach_home_port(home.port_of(db_id))', ('false',)),
            ("a follower's port to home is set at most once, so an attach that races another is a no-op (SHARD-v2 ix-interface 2)",
             'followed.home.set(port).is_ok()', ('{ let _ = followed.home.set(port); true }', '{ followed.home.get_or_init(|| port); true }')),
            ('a handle that holds its port to home asks for no second (SHARD-v2 ix-interface 2)',
             'if !followed.follows() || followed.home_port().is_some() { return false; }', ('if !followed.follows() { return false; }',)),
            ('a read of a followed handle attaches its port to home once placement places a shard, without reopening it (SHARD-v2 ix-interface 2)',
             'ensure_home_port(&handle, db_id, self.home.get());', ('',)),
            ("a seated follower's handle attaches its port to home once placement places a shard, without reopening it (SHARD-v2 ix-interface 2)",
             'ensure_home_port(&handle, db_id, self.home.as_ref());', ('',)),
            ("a node's pool reads are given their route to home (SHARD-v2 ix-interface 2)",
             'agent.residency().reads().attach_home(home);', ('drop(home);',)),
            ("a node's seated followers are given their route to home (SHARD-v2 ix-interface 2)",
             'follower_home.clone(),', ('None,',)),
            ('a read follower process hands its pool reads the port to home (SHARD-v2 ix-interface 2)',
             'max_followed, home: Some(home),', ('max_followed, home: None,',)),
            ('a follower dials home as a follower, naming no shard, through the peer front (SHARD-v2 ix-interface 2)',
             'PeerDial::new(self.dialer.clone(), addr, self.db_id, None).dial().await', ('PeerDial::new(self.dialer.clone(), addr, self.db_id, Some(ShardId(1))).dial().await',)),
        ):
            self.check_rejected_replacements(shell, law, original, mutants)

    def test_sql_sections_admit_canonical_places_and_keep_the_ranked_budget(self):
        for law, original, mutants in (
            ("captured SQL place enumeration admits only the canonical places its partition serves",
             "if owns_sql_place(partition, table, &place) {", ("if true {",)),
            ("captured SQL place enumeration admits only the canonical places its partition serves",
             "lo.0[..4] <= prefix[..] && prefix[..] <= hi.0[..4]", ("true", "lo.0[..4] <= prefix[..]")),
            ("repair rechecks the owner pin after opening the held SQL section",
             "partition.require_pinned(&key.table)?;\n        Ok(vec![sections])", ("Ok(vec![sections])",)),
            ("SQL opens the projection through the owner section source and filters signed entries before returning it",
             "sections.retaining_places(|place| Ok(owns_sql_place(partition, &key.table, place)))?",
             ("sections", "sections.retaining_places(|_| Ok(true))?")),
            ("SQL opens the projection through the owner section source and filters signed entries before returning it",
             "if partition.owner().is_some() && !class.is_home() {", ("if false {",)),
            ("every partition uses its owner's prefix shares at the pinned version",
             "PartitionShare::shares_at(shard, placement, cut.basis.position())?",
             ("PartitionShare::shares_at(shard, placement, placement.version())?",)),
            ("a captured prefix range comes from the same historical map as point ownership",
             "let ranges = self.step_at(at)?.map_or(&self.ranges, |step| &step.ranges);", ("let ranges = &self.ranges;",)),
            ("a placed SQL scan uses the pinned time and keeps the statement cap",
             "let cut = partition.cut_time();\n            return Some(self.system_time_cap.map_or(cut, |cap| cap.min(cut)));",
             ("let cut = partition.read().cut().system_time;\n            return Some(cut);", "return Some(partition.cut_time());")),
            ("the SQL planner reads claims from the captured declarations",
             "self.partitions().iter().flat_map(Partition::index_declarations)",
             ("self.partitions().iter().flat_map(|partition| partition.snapshot().index_declarations().cloned())",)),
        ):
            self.check_rejected_replacements("sql-pinned-capture", law, original, mutants)

    def test_a_row_iid_and_a_sql_place_key_share_one_locality_derivation(self):
        shell = "placed-row-keys"
        for law, original, mutants in (
            ("row_iid keys a home row by TableIids::of and a placed row at the place of its locality value (via locality_value)",
             "Some(locality) => keys.table(table).at(keys.place_of(class, &locality), id),",
             ("Some(locality) => keys.table(table).of(id),", "Some(_) => keys.table(table).at(Place::Home, id),")),
            ("locality_value is none at Home, the id where placed by _id, else the put's locality column value",
             'if column == "_id" { return Ok(Some(id.clone())); }', ('if column == "_id" { return Ok(None); }', "")),
        ):
            self.check_rejected_replacements(shell, law, original, mutants)

    def test_a_typed_table_is_placed_by_one_declaration_one_placer_and_never_changes_its_placement(self):
        shell = "typed-place"
        v = "SHARD-v2 typed place_by"
        for law, original, mutants in (
            (f"a table's placement is part of its definition and never changes: a define that adds, changes or drops it is refused ({v})",
             'if self.place_by != current.place_by { return Err(format!("Table {table} cannot change how it is placed")); }',
             ("", 'if false { return Err(format!("Table {table} cannot change how it is placed")); }')),
            (f"a typed table's placement names no column: it is placed by its key's own place and the marker carries nothing else (SHARD-v2 typed place_by, data.v1 PlaceBy presence-only)",
             "pub struct PlaceBy {}", ("pub struct PlaceBy { pub column: String }",)),
            (f"a placed table declares the one catalog placement SQL PLACE BY declares, for itself and each index table ahead of their storage ({v})",
             "if def.place_by.is_some() || placed(&table) {", ("if placed(&table) {", "if def.place_by.is_some() && false {")),
            (f"a delete of a row of a placed table names its key's place as its locality value ({v})",
             "Some((place, _)) if is_placed => RowEffect::DeletePlaced { table: table.table_ref(), rows: vec![located(key, place)], valid },",
             ("Some((place, _)) if false => RowEffect::DeletePlaced { table: table.table_ref(), rows: vec![located(key, place)], valid },",)),
            (f"an index entry of a placed table carries the place cell its locality is read from ({v})",
             "if placed { cells.insert(typed::PLACE.to_owned(), Value::Binary(place)); }", ("", "if false { cells.insert(typed::PLACE.to_owned(), Value::Binary(place)); }")),
            (f"an erase of an index entry of a placed table names its row's place ({v})",
             "index::Entry::Erase { index, key, place } if placed => {", ("index::Entry::Erase { index, key, place } if false => {",)),
            (f"a record declares only the placements its frame's defines declare ({v})",
             "|| tx.declared_placements().iter().any(|(table, class)| declared.get(table) != Some(class))", ("", "|| false")),
            (f"a decision prefetches a typed row at the iid of the place its key carries ({v})",
             "let typed_point = |table: &TableRef, key: &[u8]| typed_point(lineage_keys, &class(table), table, key);",
             ("let typed_point = |table: &TableRef, key: &[u8]| point(lineage_keys, table, &entity_id(key));",)),
            (f"the one placer locates a logical place by the placement class of its table, as the lineage places a SQL locality value ({v})",
             "keys.place_of(class, &EntityId::Binary(name.to_vec()))", ("Place::Home", "keys.place_of(&PlacementClass::Home, &EntityId::Binary(name.to_vec()))")),
            (f"the declared placement of a table is read from the head's catalog ({v})",
             "place_in(snapshot.lineage_keys(), snapshot.placement(table), name)",
             ("place_in(snapshot.lineage_keys(), &PlacementClass::Home, name)",)),
            ("a SQL row's place key is empty at Home and otherwise the typed handle of the locality value its iid is keyed by (SHARD-v2 one SQL place key)",
             "locality_value(table, class, id, document)?.map_or_else(Vec::new, |locality| locality.handle_bytes())",
             ("locality_value(table, class, id, document)?.map_or_else(Vec::new, |_| Vec::new())",
              "locality_value(table, class, id, document)?.map_or_else(|| vec![0], |locality| locality.handle_bytes())")),
            ("a SQL place key is located by the lineage as the row's iid is placed (SHARD-v2 one SQL place key)",
             "Ok(locality) if !key.is_empty() => keys.place_of(class, &locality),",
             ("Ok(locality) if !key.is_empty() => Place::Home,", "Ok(locality) if !key.is_empty() => keys.place_of(class, &EntityId::Binary(key.to_vec())),")),
            ("SQL signed row images take their place only from the canonical SQL place key (wave 46 I1/I9)",
             "sql_place_key(table, class, &id, Some(cells))", ("Ok(Vec::new())", "Ok(id.handle_bytes())")),
            ("SQL signed row images take their place only from the canonical SQL place key (wave 46 I1/I9)",
             "fn place(&self) -> &[u8] { &self.place }", ("fn place(&self) -> &[u8] { &[] }",)),
            ("the declared placer locates a typed table's names as bytes and every other table's as SQL place keys (SHARD-v2 one SQL place key)",
             "if rtdb_typed::model::typed_table(&table.schema, &table.table) {", ("if true {", "if false {")),
            ("a row's iid is keyed by the one locality derivation a SQL place key shares (SHARD-v2 one SQL place key)",
             "Ok(match locality_value(table, class, id, document)? {", ("Ok(match None::<EntityId> {",)),
            ("a global record (a definition, a drop, an erase by unit) anchors at home and is refused where it writes a place another shard owns (SHARD-v2 §5)",
             "if self.gating {", ("if false {",)),
            ("a global record (a definition, a drop, an erase by unit) anchors at home and is refused where it writes a place another shard owns (SHARD-v2 §5)",
             "self.places.iter().all(|place| placement.owner(*place).shard == ShardId::HOME).then_some(Place::Home)",
             ("self.places.iter().any(|place| placement.owner(*place).shard == ShardId::HOME).then_some(Place::Home)", "Some(Place::Home)")),
            ("a submission is anchored at the least place it writes that is not Home, so its owner coordinates it (SHARD-v2 §4)",
             "self.places.iter().copied().find(|place| !place.is_home())", ("self.places.iter().copied().next()", "self.places.iter().copied().last()")),
            ("a definition, a drop and an erase by unit are the global records (V6') of a typed submission (SHARD-v2 §5)",
             "Mutation::Define(_) | Mutation::DefineGoverned { .. } | Mutation::DropTable { .. } | Mutation::Erase(_)));",
             ("Mutation::Define(_) | Mutation::DefineGoverned { .. } | Mutation::DropTable { .. }));",
              "Mutation::Define(_) | Mutation::DefineGoverned { .. } | Mutation::Erase(_)));")),
            ("a submission reaches beyond a shard by any read of an owner it does not name while another shard holds a range (SHARD-v2 §4)",
             "|| (self.open && placement.shards()", ("|| (false && placement.shards()",)),
            ("a typed submission is coordinated by the owner of its anchor, and a global that writes another shard's place is refused (SHARD-v2 §4, §5)",
             "if owner != self.shard {\n                    return Err(misrouted(placement.version(), owner));", ("if false {\n                    return Err(misrouted(placement.version(), owner));",)),
            ("a typed submission is coordinated by the owner of its anchor, and a global that writes another shard's place is refused (SHARD-v2 §4, §5)",
             "let anchor = reach.anchor(placement).ok_or_else(typed_global_mixed)?;", ("let anchor = reach.anchor(placement).unwrap_or(Place::Home);",)),
            ("a shard writer with no peers refuses a typed submission that reaches another shard (SHARD-v2 §4)",
             "if self.peers.is_none() && reach.reaches_beyond(placement, self.shard) {", ("if false {", "if self.peers.is_none() {")),
            (f"a typed submission's rows lie at the places it reaches ({v})",
             "places.extend(rtdb_tx::typed::spread::reach(head.snapshot(), submit).places().iter().copied());", ("",)),
            ("an admitted typed submission is anchored at the place its reach names, and a global that writes another shard's place is refused (SHARD-v2 §4, §5)",
             "transact.anchor = reach.anchor(head.meta.shard_placement()).ok_or_else(super::writer::typed_global_mixed)?;",
             ("transact.anchor = reach.anchor(head.meta.shard_placement()).unwrap_or(Place::Home);",)),
            ("an expiry sweep alone is its owner's, and every other typed submission is row work at the places it names (SHARD-v2 §4)",
             "if ready.transact.adapter_submit().is_some_and(|(_, submit)| submit.sweep_entries().is_some()) {\n            return None;\n        }", ("",
              "if ready.transact.adapter_submit().is_some() {\n            return None;\n        }")),
            ("a typed global record that writes another shard's place is refused at admission, and no other typed submission is refused for spanning owners (SHARD-v2 §4, §5)",
             "reach.anchor(placement).ok_or_else(super::typed_global_mixed)?;", ("reach.anchor(placement);",)),
            ("a participant of a cross-shard share arms only the deadlines of the rows it owns (SHARD-v2 R12, §4)",
             "let foreign = foreign_deadlines(&tx, head, own)?;", ("let foreign = Default::default();",)),
            ("a row's deadline is foreign to the shard the placement map of its table gives the row's place to another (SHARD-v2 R12, §4)",
             "placement.owner(place).shard != own", ("placement.owner(place).shard == own", "false")),
            ("staging a share skips the deadlines of rows another shard owns (SHARD-v2 R12, §4)",
             "if foreign_deadlines.contains(&row) {\n                continue;\n            }", ("",)),
            (f"a point read or scan of a placed table reads each owner at one pinned cut and keeps the places that owner owned at it ({v})",
             "if let Some(place) = place && self.owner_of(&table, &place)? != *owner { continue; }",
             ("if let Some(place) = place && false { continue; }",)),
            (f"a read of a placed table's index sections that is not ranked reads each owner's, never home's head alone (SHARD-v2 typed place_by, R30)",
             "let parts = self.placed_sections(key, range, budget).await?;", ("let parts = Vec::new();",)),
        ):
            self.check_rejected_replacements(shell, law, original, mutants)
        self.check_forbidden_replacements(
            shell, f"a typed definition declares no catalog placement of its own: the one declaration is lowered in the adapter's lower ({v})",
            "use rtdb_keys::lineage::{LineageKeys, RowIids};\n",
            ("use rtdb_keys::lineage::{LineageKeys, RowIids};\nfn declares() { let _ = Declaration::Place(PlacementClass::Home); }\n",),
        )
        self.check_forbidden_replacements(
            shell, f"no placer locates a typed place by its bytes alone: every locator names the table ({v})",
            "pub(super) fn typed_global_mixed() -> Anomaly {",
            ("fn home_place(_: &[u8]) -> Place { Place::Home }\npub(super) fn typed_global_mixed() -> Anomaly {",
             "static PLACES: fn(&[u8]) -> Place = |_| Place::Home;\npub(super) fn typed_global_mixed() -> Anomaly {"),
        )
        self.check_forbidden_replacements(
            shell, "no typed write is refused SHARD_CROSS_SHARD: a submission across owners is a cross-shard transaction (SHARD-v2 §4)",
            "use std::collections::BTreeSet;\n\nuse rtdb_format::log_record::shard::ShardId;\nuse rtdb_fold_persisted::{history::ShardPlacement, snapshot::Snapshot};",
            ("use std::collections::BTreeSet;\n\nuse rtdb_format::log_record::shard::ShardId;\nuse rtdb_fold_persisted::{history::ShardPlacement, snapshot::Snapshot};\n"
             "fn refused() { let _ = SHARD_CROSS_SHARD; }",),
        )
        self.check_forbidden_replacements(
            shell, "no typed submission is refused for spanning owners: the refusal of a global mixed with placed writes is the only one (SHARD-v2 §4, §5)",
            "pub(super) fn typed_global_mixed() -> Anomaly {",
            ("pub(super) fn typed_cross_shard() -> Anomaly { typed_global_mixed() }\npub(super) fn typed_global_mixed() -> Anomaly {",),
        )

    def test_a_placed_typed_read_orders_nothing_in_the_shard_layer_applies_a_total_s_policy_once_and_merges_the_feed_by_version(self):
        shell = "placed-typed-reads"
        for law, original, mutants in (
            ("an owner's sections are kept to the places it owned at the cut before any merge (SHARD-v2 typed reads, R30)",
             'parts.push(kept);',
             ('parts.push(sections);', '')),
            ("an owner's section entry names its place and is kept only where that owner owned it at the cut (SHARD-v2 typed reads, R30)",
             "sections.retaining_places(|place| Ok(self.owner_of(&key.table, place)? == *owner))?",
             ("sections.retaining_places(|_| Ok(true))?", "sections.retaining_places(|place| Ok(self.owner_of(&key.table, place)? != *owner))?")),
            ("owner authority decodes the place from the signed key and propagates errors",
             "match owns(&place) {", ("match Ok(true) {",)),
            ("owner authority decodes the place from the signed key and propagates errors",
             "failure.map_or(Ok(sections), Err)", ("Ok(sections)",)),
            ("a placed read judges expiry and visibility at the pinned cut's own time, the same for every owner (SHARD-v2 typed reads, R36)",
             'self.cut.system_time = cut.time(&source).await?;',
             ('', 'self.cut.system_time = self.head.cut().system_time;')),
            ("a placed read's cursor binds the state of every owner it read (SHARD-v2 typed reads)",
             'erasures = source.bound_erasures(erasures);',
             ('', 'erasures = erasures;')),
            ('the kept residue of a placed place lies in the head of its owner at the cut (SHARD-v2 typed reads)',
             'let owner = self.owner_of(&key.table, place)?;\n            let head = placed.heads.get(&owner).ok_or_else(missing_rank_owner)?;',
             ('let head = placed.heads.values().next().ok_or_else(missing_rank_owner)?;',)),
            ("a total reads each owner's sections apart and takes each one's wide partial (SHARD-v2 typed reads, R35)",
             'let partials: Vec<_> = reads.into_iter().map(|read| {',
             ('let partials: Vec<_> = reads.into_iter().take(1).map(|read| {',)),
            ("a total's overflow policy is applied once, to the combination of the owners' partials (SHARD-v2 typed reads, R35)",
             'let total = crate::total::combine(&partials, sums.len());\n    let summary = SummaryWitness::total(&total, *overflow);\n    let mut answer = crate::total::finish(total, *overflow)?;',
             ('let total = partials[0].clone();\n    let summary = SummaryWitness::total(&total, *overflow);\n    let mut answer = crate::total::finish(total, *overflow)?;',
              'let total = crate::total::combine(&partials, sums.len());\n    let summary = SummaryWitness::total(&total, *overflow);\n    let mut answer = crate::total::finish(total, Overflow::Clamp)?;')),
            ("the typed feed of a placed table merges its owners' touches by version, each in its own position (SHARD-v2 typed reads)",
             '    touches.sort_by_key(|touch| touch.at);\n    let mut unique',
             ('    let mut unique', '    touches.sort_by_key(|touch| std::cmp::Reverse(touch.at));\n    let mut unique')),
            ("a stream's touch is kept only where that stream owned its key's place at the touch's version (SHARD-v2 typed reads)",
             'if owns(owner.shard, &touch)? { touches.push(touch); }',
             ('touches.push(touch);', 'if !owns(owner.shard, &touch)? { touches.push(touch); }')),
            ("each version's touch is emitted once, whichever streams hold it (SHARD-v2 typed reads)",
             '.any(|held| *held == touch)',
             ('.any(|held| false)',)),
            ("the window's ends and every touch's time are the version line's, not a stream's (SHARD-v2 typed reads, R36)",
             'let through_time = line_time(&source, owners, line, through).await?;',
             ('let through_time = home.cut().system_time;',)),
            ('the placement changes of the window come with the page (SHARD-v2 typed reads)',
             'placements: placements(after, through),',
             ('placements: Vec::new(),',)),
            ("a touch belongs to the owner of its place at the touch's version (SHARD-v2 typed reads)",
             'Ok(reads.owner_at(place, rtdb_value::coord::Version(touch.at))?.shard == shard)',
             ('Ok(true)', 'Ok(reads.owner(place).shard == shard)')),
            ("the feed passes no version above the one every shard is complete through, home's Mark (V5', SHARD-v2 typed reads)",
             '&home_head, &owners, scoped.then_some(&line as &dyn crate::feeds::LineClock), &self.storage, request, through_all.version.0, owns,',
             ('&home_head, &owners, scoped.then_some(&line as &dyn crate::feeds::LineClock), &self.storage, request, u64::MAX, owns,',)),
        ):
            self.check_rejected_replacements(shell, law, original, mutants)
        for law, original, mutants in (
            ('the shard layer orders nothing in a placed read: the sections of the owners are only concatenated and the typed read merges them in the index order (SHARD-v2 typed reads, R34)',
             'let tables = BTreeSet::from([key.table.clone()]);\n        let mut parts = Vec::with_capacity(placed.heads.len());',
             ('let tables = BTreeSet::from([key.table.clone()]);\n        Vec::<u8>::new().sort();\n        let mut parts = Vec::with_capacity(placed.heads.len());', 'let tables = BTreeSet::from([key.table.clone()]);\n        let _ = std::collections::BinaryHeap::<u8>::new();\n        let mut parts = Vec::with_capacity(placed.heads.len());')),
            ("a total never finishes an owner's partial itself: only the combination meets the overflow policy (SHARD-v2 typed reads, R35)",
             'let mut answer = crate::total::finish(total, *overflow)?;',
             ('let mut answer = crate::total::answer(&reads[0].with_admitted_versions(admitted.as_ref()), &ranges, predicate.valid, cut.system_time.0, sums.len(), *overflow)?;',)),
        ):
            self.check_forbidden_replacements(shell, law, original, mutants)


    def test_a_shard_sweeps_only_the_places_it_owns_and_arms_its_own_next_expiry(self):
        shell = "shard-sweep"
        for law, original, replacement in (
            ("a shard's pass skips a place another shard owns at its cut, whole (SHARD-v2 R11)",
             "if !owns(&typed.table_ref(), &place) {", "if false {"),
            ("a shard's arming ends with the head and with the placement map it was found at, so a split or a merge inspects again (SHARD-v2 R11)",
             "if basis == checked && placement == seen => next_expiry,", "if basis == checked => next_expiry,"),
            ("a shard owns a typed place when its placement map at the cut names the shard its owner (SHARD-v2 R11)",
             "is_ok_and(|owner| owner.shard == shard)", "is_ok_and(|_| true)"),
            ("a page is decided as an ordinary write at the grant the shard takes, never at a clock (SHARD-v2 R11, §6)",
             "self.run(&[ShardRequest::Plain(write)]).await.remove(0)?", "Default::default()"),
            ("a page is anchored at the place of its entries, so the shard that owns it runs it (SHARD-v2 R11)",
             "write.anchor = anchor;", ""),
            ("a shard arms the earliest future expiry among its own places, found by a complete pass at the head and placement it holds (SHARD-v2 R11)",
             "Work::Armed { basis, placement, next_expiry: scan.next_expiry }", "Work::Armed { basis, placement: 0, next_expiry: scan.next_expiry }"),
            ("an adapter submission is home's alone unless it is an expiry sweep or a typed submission anchored at its owner's place (SHARD-v2 R11)",
             "submit.sweep_entries().is_none() && request.anchor.is_home())", "true)"),
            ("an adapter submission is home's alone unless it is an expiry sweep or a typed submission anchored at its owner's place (SHARD-v2 R11)",
             "submit.sweep_entries().is_none() && request.anchor.is_home())", "submit.sweep_entries().is_none())"),
            ("an adapter submission is home's alone unless it is an expiry sweep or a typed submission anchored at its owner's place (SHARD-v2 R11)",
             "submit.sweep_entries().is_none() && request.anchor.is_home())", "request.anchor.is_home())"),
            ("each shard's lane runs its own sweep when its own next expiry is due (SHARD-v2 R11)",
             "match writer.sweep_expiry_page().await {", "match Ok::<bool, Anomaly>(false) {"),
        ):
            self.check_rejected_replacements(shell, law, original, (replacement,))

    def test_a_shard_decides_a_typed_write_at_its_granted_time_and_refuses_an_expired_one_everywhere(self):
        shell = "shard-expiry"
        judged = ("a typed submission is judged at the time its grant assigned, so an expired row is absent at the granted time "
                  "and never at a caller's clock (SHARD-v2 §6)")
        answered = ("a judge refusal, an Expired among them, is an answer that writes nothing, so a cross-shard decision "
                    "refuses it (SHARD-v2 X3)")
        refused = ("a cross-shard decision that answers or errors, a refusal Expired among them, writes no share, so its Xact "
                   "is a Refuse every participant copies (SHARD-v2 X3)")
        for law, original, replacement in (
            (judged, "Some(Ok(granted)) => Ok(granted),", "Some(Ok(_)) => Ok(now),"),
            (judged, "SubmitJudge::judge_at(&predecessor, visibility, *principal, submit, now, crate::adapter::fingerprint, assign);",
             "SubmitJudge::judge_at(&predecessor, visibility, *principal, submit, now, crate::adapter::fingerprint, |_| Ok(now));"),
            (answered,
             "Err(refusal) => return Ok(Decision::Answer(answer(request, view.cut, Evidence::Unrecorded(refusal)))),",
             "Err(refusal) => return Err(refusal.into()),"),
            (refused,
             "Ok(Decision::Answer(receipt)) => return Ok(Decided::Answered(Ok(receipt))),",
             "Ok(Decision::Answer(_)) => return Ok(Decided::Missed(BTreeSet::new())),"),
            (refused, "Err(error) => return Ok(Decided::Answered(Err(error))),", "Err(error) => return Err(error),"),
            (refused,
             "Ok(Decision::NotYet { retry_after }) => {\n                return Ok(Decided::Answered(Err(rtdb_tx::decide::window_pending(retry_after))));\n            }",
             "Ok(Decision::NotYet { .. }) => {\n                return Ok(Decided::Missed(BTreeSet::new()));\n            }"),
        ):
            self.check_rejected_replacements(shell, law, original, (replacement,))

    def test_a_cut_across_owners_carries_a_certificate_that_checks_the_mark_and_every_owner_s_seal(self):
        shell = "cut-certificate"
        for law, original, mutants in (
            ("a certificate's Mark reaches the cut it certifies (SHARD-v2 R58, V5')",
             "if self.mark.w < self.version {", ("if false {", "if self.mark.w > self.version {")),
            ("a certificate holds exactly one seal for each owner the read touched (SHARD-v2 R58)",
             "if sealed.len() != self.seals.len() || sealed != *owners {", ("if sealed != *owners {", "if sealed.len() != self.seals.len() {")),
            ("an owner's seal reaches what the Mark says the owner owes at the cut, min(last grant, version) (SHARD-v2 R58, V5')",
             "map_or(Version(0), |last| (*last).min(self.version));", ("map_or(Version(0), |last| *last);", "map_or(Version(0), |_| Version(0));")),
            ("an owner's seal reaches what the Mark says the owner owes at the cut, min(last grant, version) (SHARD-v2 R58, V5')",
             "if seal.frontier < owed {", ("if seal.frontier > owed {",)),
            ("an owner's seal authenticates under its own segment's genesis at the log position it names (SHARD-v2 R58)",
             "if !authentic(seal) {", ("if false {",)),
            ("an owner's seal authenticates under its own segment's genesis at the log position it names (SHARD-v2 R58)",
             "WriterSeal::authenticates_exact(&seal.head.seal, seal.head.database, seal.head.lsn)",
             ("WriterSeal::authenticates_exact(&seal.head.seal, seal.head.database, 1)", "WriterSeal::authenticates_exact(&seal.head.seal, [0; 16], seal.head.lsn)")),
            ("the Mark a certificate carries is a durable Mark at or above the cut, never one below it (SHARD-v2 R58, §3)",
             "if mark.w < version {", ("if false {",)),
            ("an owner's frontier is read before its head is sealed, so the seal covers at least it (SHARD-v2 R58)",
             "let scanned_through = reader.applied();\n        let epoch = reader.epoch();\n        let head = match &self.sealer {",
             ("let epoch = reader.epoch();\n        let head = match &self.sealer {",)),
            ("a cut's certificate seals every owner it holds, and refuses Busy where one cannot be sealed (SHARD-v2 R58)",
             "for shard in cut.shards() {", ("for shard in std::iter::once(ShardId::HOME) {",)),
            ("a log's tip seal is the writer's committed seal at the log head, signed now under its segment's key (SHARD-v2 R58)",
             "let seal = seat.writer.committed_seal(head).await", ("let seal = seat.writer.committed_seal(genesis.base).await",)),
            ("a read across owners certifies the pinned cut it read at, never another (SHARD-v2 R58)",
             "reads.certificate(&placed._cut).await.ok().flatten()", ("None",)),
            ("a read reply that asked for cut evidence carries the cut's certificate (SHARD-v2 R58)",
             "certified_cut_evidence(read.frame_digest, seal, read.certificate.as_ref())", ("certified_cut_evidence(read.frame_digest, seal, None)",)),
        ):
            self.check_rejected_replacements(shell, law, original, mutants)

    def test_an_ordered_index_may_order_by_the_version_filled_at_commit(self):
        shell = "version-ordinal-index"
        for law, original, mutants in (
            ("an ordered index may order by the version filled at commit as well as by declared columns, and no other kind may (SHARD-v2 R60)",
             "column == WRITTEN_COLUMN || fits(column, &ColumnType::ordered))", ("fits(column, &ColumnType::ordered))", "column == WRITTEN_COLUMN)")),
            ("a row names no column it does not declare, but the version filled at commit is read back, never written (SHARD-v2 R60)",
             "name.as_str() != WRITTEN_COLUMN && def.column(name).is_none()", ("def.column(name).is_none()", "true")),
            ("the version filled at commit reads as an Int64 only where an index of the table orders by it (SHARD-v2 R60)",
             "None if name == WRITTEN_COLUMN && self.reads_written() => Some(&WRITTEN_TYPE),", ("None if name == WRITTEN_COLUMN => Some(&WRITTEN_TYPE),", "None => None,")),
            ("a table reads its version when an index it has or stages orders by it (SHARD-v2 R60)",
             "self.def.reads_written() || self.staged.iter().any(|stage| stage.index.reads_written())", ("self.def.reads_written()",)),
            ("an order or a filter may name the version filled at commit where the table reads it (SHARD-v2 R60)",
             "Self::Field(name) => def.readable_type(name).map(Some)", ("Self::Field(name) => def.column(name).map(|column| Some(&column.ty))",)),
            ("a stored row reads the version filled at commit from its written basis, the commit's place on the one version line (SHARD-v2 R60)",
             "if defined.reads_written() && let Some(written)", ("if false && let Some(written)", "if let Some(written)")),
            ("the version filled at commit is never stored as a column (SHARD-v2 R60)",
             "if !value.is_null() && name != rtdb_typed::model::WRITTEN_COLUMN {", ("if !value.is_null() {",)),
            ("the memory store reads the version of an event as the commit it was written at (SHARD-v2 R60)",
             "if def.reads_written() && let Ok(written) = i64::try_from(self.at) {", ("if false && let Ok(written) = i64::try_from(self.at) {",)),
        ):
            self.check_rejected_replacements(shell, law, original, mutants)

    def test_a_shard_holds_its_share_of_the_database_quota_and_refuses_alone(self):
        shell = "shard-quota"
        shares = "the shares of the owners sum to at most the database's U: each holds U divided by the owners, and one owner holds U (SHARD-v2 R60)"
        bound = "an owner's bound is the least of U and its share, so a shard refuses on its own while the database total holds (SHARD-v2 R60)"
        used = "admission and every growth of it are judged against the owner's bound, never U alone (SHARD-v2 R60)"
        within = "admit_within sets the owner's share from the count of owners before it admits (SHARD-v2 R60)"
        for law, original, mutants in (
            (shares, "{ u / u64::from(owners.max(1)) }", ("{ u }", "{ u / u64::from(owners.max(1)) + 1 }")),
            (bound, "self.limits.unpublished_bytes.min(self.share.load(Ordering::Acquire))", ("self.limits.unpublished_bytes", "self.share.load(Ordering::Acquire)")),
            (used, "&Limits { unpublished_bytes: self.bound(), ..self.limits }", ("&self.limits",)),
            (used, "total > self.bound())", ("total > self.limits.unpublished_bytes)",)),
            (used, "budget.bound().saturating_sub(budget.unpublished())", ("budget.limits.unpublished_bytes.saturating_sub(budget.unpublished())",)),
            (within, "self.share.store(Self::share_of(self.limits.unpublished_bytes, owners), Ordering::Release);\n        self.admit(batch, max_l0)",
             ("self.admit(batch, max_l0)",)),
            ("a shard admits a request within its share of U, the owners counted in the placement it holds (SHARD-v2 R60)",
             "self.unpublished.admit_within(request.admission_bytes()?, max_l0, head.meta.shard_placement().owner_count())",
             ("self.unpublished.admit(request.admission_bytes()?, max_l0)", "self.unpublished.admit_within(request.admission_bytes()?, max_l0, 1)")),
            ("the owners are home and every shard that owns a range: a shard that gave every range back holds no share (SHARD-v2 R60)",
             "!self.ranges_of(*shard).is_empty()).count();", ("true).count();",)),
        ):
            self.check_rejected_replacements(shell, law, original, mutants)

    def test_a_feed_or_read_over_places_waits_only_on_those_places_owners(self):
        shell = "owner-scoped-reads"
        for law, original, mutants in (
            ("a feed or read over places waits on the owners of those places over its window, and over no places on every shard (SHARD-v2 R58)",
             "owners.extend(self.placement.owners_between(*place, after.0, through.0)?);",
             ("owners.extend([self.placement.owner(*place).shard]);", "owners.extend(self.placement.owners_between(*place, through.0, through.0)?);")),
            ("a feed or read over places waits on the owners of those places over its window, and over no places on every shard (SHARD-v2 R58)",
             "else { return Ok(self.every_shard()) };", ("else { return Ok(BTreeSet::new()) };",)),
            ("the owners of a place over a window are its owner at the window's start and at every Place inside it (SHARD-v2 R58)",
             "start < step.version && step.version <= through", ("start < step.version && step.version < through", "false")),
            ("the owners of a place over a window are its owner at the window's start and at every Place inside it (SHARD-v2 R58)",
             "std::collections::BTreeSet::from([self.owner_at(place, start)?.shard]);", ("std::collections::BTreeSet::new();",)),
            ("a typed feed over explicit places is bounded by those places' owners, and waits on no other shard (SHARD-v2 R58)",
             "let through_all = reads.fresh(&scope, basis).await?;", ("let through_all = reads.fresh(&reads.every_shard(), basis).await?;",)),
            ("a typed feed over explicit places is bounded by those places' owners, and waits on no other shard (SHARD-v2 R58)",
             "let scope = reads.owners_of_places(selected.as_ref(), after, window_end)?;", ("let scope = reads.every_shard();",)),
            ("the places a feed selects are the places its key ranges name whole, and any other range follows every shard (SHARD-v2 R58)",
             "rtdb_value::place::places_of_ranges(&request.ranges)", ("None::<std::collections::BTreeSet<Vec<u8>>>",)),
            ("a placed typed read pins and waits on the owners of the places its queries name, never every shard unless a query follows every place (SHARD-v2 R58)",
             "let cut = reads.pin_cut(&owners, self.cut.basis.version()).await?;", ("let cut = reads.pin_cut(&reads.every_shard(), self.cut.basis.version()).await?;",)),
            ("a query of a placed table that follows every place or a family makes the read wait on every shard (SHARD-v2 R58)",
             "if query.predicate.every_place() || !query.predicate.families.is_empty() { return None; }",
             ("if !query.predicate.families.is_empty() { return None; }", "if query.predicate.every_place() { return None; }")),
            ("a range selects a place only where it is exactly that place's key range (SHARD-v2 R58)",
             "if !id.is_empty() || place_key_range(place)?.1 != *end { return None; }", ("if !id.is_empty() { return None; }", "")),
        ):
            self.check_rejected_replacements(shell, law, original, mutants)

    def test_a_recovered_erase_re_drives_key_publication_and_its_masking_mark(self):
        law = "a recovered erase writes any missing entry and always re-drives key publication and its masking mark"
        for original, replacement in (
            ("if !written.contains(&position) {\n            self.write_ledger_entry(&ledger, position).await?;\n        }",
             "if written.contains(&position) { return Ok(()); }"),
            ("        self.arm_family_resolution(position).await?;\n        ledger.publish_and_mark(position).await?;",
             "        self.arm_family_resolution(position).await?;"),
            ("        self.arm_family_resolution(position).await?;\n        ledger.publish_and_mark(position).await?;",
             "        ledger.publish_and_mark(position).await?;"),
        ):
            self.check_rejected_replacements("placed-erase-receipt", law, original, (replacement,))

    def test_scoped_birth_proof_survives_archive_collection(self):
        retired = "manifest.packs[..manifest.seek(floor)].iter()"
        for law, original, replacement in (
            ("closing the first fork edge leaves the separate reverse reference",
             "edit(store, parent, |lineage| Ok(lineage.edges.remove(&child).is_some())).await",
             "release_birth_root(store, parent, child_id).await"),
            ("the archive encoder accepts a birth only in the first singleton batch",
             "if birth && (first != genesis.base || first_batch.last != first) { return Err(malformed()); }", ""),
            ("the rolled segment archives evidence before its per-record punctures",
             "writes.keep_segment_evidence(writer_epoch, log, head, &segment, end).await.map_err(DropCoveredError::Evidence)?;", ""),
            ("the rolled segment archives evidence before its per-record punctures",
             "writes.puncture_segment_records(log, &segment, end, checkpoint).await.map_err(DropCoveredError::Evidence)?;",
             ""),
            ("archive retirement applies to birth packs", retired,
             f"{retired}.filter(|pack| !pack.birth)"),
            ("disposal sweeps the archive under the tombstone", "for key in listed {\n            family.refresh(db_id).await?;",
             'for key in listed {\n            if ledger_kept && key.as_str().contains("/packs/") { continue; }\n            family.refresh(db_id).await?;'),
            ("orphan collection uses the committed archive floor or disposal", "expired.contains(*key) || family.disposed ||",
             "family.disposed ||"),
            ("orphan collection uses the committed archive floor or disposal",
             "let evidence = if expired.contains(key) { &expired_claims } else { &claims };", "let evidence = &claims;"),
            ("the scoped birth proof is installed independently of the archive",
             "BirthEvidence { birth: &evidence, ..prior }", "prior"),
        ):
            self.check_rejected_replacements("reverse-birth", law, original, (replacement,))

    def test_absence_cannot_ignore_existing_roots_or_a_loss_release(self):
        guard = "rooted || records.has_final_retirement(db_id).await?"
        self.check_rejected_replacements(
            "disposal-tombstone", "absence checks the tombstone root listing and loss release",
            guard, ("rooted", "records.has_final_retirement(db_id).await?"),
        )

    def test_the_writer_s_grant_asks_carry_no_explicit_time_and_no_lead(self):
        shell = "funded-clock-range"
        law = "the writer's grant asks carry no explicit time and no lead"
        for original, replacement in (
            ("        TimeReq::Hint { hint, .. } => TimeReq::Hint { hint, observed: floor },\n",
             "        TimeReq::Hint { hint, .. } => TimeReq::Hint { hint, observed: floor },\n"
             "        TimeReq::Explicit { requested, .. } => TimeReq::Explicit { requested, observed: floor },\n"),
            ("    pub(super) time: TimeReq,\n", "    pub(super) time: TimeReq,\n    pub(super) lead: Option<u64>,\n"),
            ("    pub time: TimeReq,\n", "    pub time: TimeReq,\n    pub lead: Option<u64>,\n"),
        ):
            self.check_forbidden_replacements(shell, law, original, (replacement,))
        self.check_rejected_replacements(
            shell, "a grant's observation is replaced by its batch's floor",
            "TimeReq::Hint { hint, .. } => TimeReq::Hint { hint, observed: floor },",
            ("TimeReq::Hint { hint, observed } => TimeReq::Hint { hint, observed },",),
        )
        self.check_rejected_replacements(
            shell, "the sequencer grants time after the database-wide predecessor at its batch's maximum floor",
            "system_time::assign(None, previous", ("system_time::assign(Some(0), previous",),
        )
        self.check_rejected_replacements(
            shell, "every production ask takes the observed time at its floor with no lead",
            "time: TimeReq::Observed(floor.0), window: TimeWindow::OPEN, slots: Slots::of(terminal) }",
            ("time: TimeReq::Hint { hint: floor.0, observed: floor.0 }, window: TimeWindow::OPEN, slots: Slots::of(terminal) }",),
        )

    def test_a_session_write_s_joined_read_across_shards_seals_its_claim_at_the_read(self):
        shell = "funded-clock-range"
        fresh = "driver.query().write_read(cancellation).await?"
        for law, original, replacement in (
            ("the attachment seals its recorded reads at the original linearizable cut",
             "let batch = batch_at(database, read, now, options, visibility.clone())?;",
             f"let batch = batch_at(database, {fresh}, now, options, visibility.clone())?;"),
            ("a session write resolves at a linearizable read with every table resident, across shards every part at one version",
             "let at = ReadSelector::linearizable();\n                if let Some(reads)",
             "let at = ReadSelector::latest();\n                if let Some(reads)"),
            ("a session write resolves at a linearizable read with every table resident, across shards every part at one version",
             "let cuts = sharded_read::select(&reads, &reads.every_shard(), self.placed.files(), at).await?;",
             "let cuts = sharded_read::select(&reads, &BTreeSet::from([ShardId::HOME]), &self.storage, at).await?;"),
            ("an across batch's base is home's part re-cut at the read's version",
             "let base = part_at(home, shards.cut)?;", "let base = home.clone();"),
            ("part_at re-cuts a part only at or above its own cut, in its own database",
             " || cut.basis.position() < part.cut.basis.position()", ""),
            ("materialization looks an entity up in the base and every other part holding its table, keeping the first found",
             "peers(shards.as_ref(), &table)", "peers(None, &table)"),
            ("a write is anchored at its first place, at home when home owns it",
             "let anchor = if shard == ShardId::HOME { Place::Home } else { place };", "let anchor = Place::Home;"),
            ("the anchor chooses only the request's place and the claim is sealed from the evidence alone",
             ".map_or(Place::Home, |route| route.anchor)", ".map_or(Place::Home, |_| Place::Home)"),
        ):
            self.check_rejected_replacements(shell, law, original, (replacement,))

    def test_a_session_write_is_sent_under_its_one_key_with_its_not_after_and_claim(self):
        shell = "funded-clock-range"
        for law, original, replacement in (
            ("each session attempt guards its resolved operations with its claim",
             "guarded(key.clone(), submitting.not_after(), resolved.claim,",
             "guarded(Vec::new(), submitting.not_after(), resolved.claim,"),
            ("each session attempt guards its resolved operations with its claim",
             "submitting.not_after(), resolved.claim, fingerprint, memory)?",
             "Timestamp::MAX, resolved.claim, fingerprint, memory)?"),
            ("each session attempt guards its resolved operations with its claim",
             "match submit(writer, submitting, request, clocks, cancellation).await?",
             "match submit(writer, &mut Submitting::new(SubmissionKey::for_commit(None, Timestamp::MIN, None), Timestamp::MIN, None), request, clocks, cancellation).await?"),
            ("the cell guards the supplied resolved effects with the admitted claim",
             "window: Window { not_after: Some(not_after), ..Window::default() },",
             "window: Window::default(),"),
        ):
            self.check_rejected_replacements(shell, law, original, (replacement,))

    def test_a_placed_claim_cannot_skip_exact_validation(self):
        check = "Self::Unchanged(claim) => claim_unchanged(rows, &claims.verify(claim)?, time, visibility),"
        self.check_rejected_replacements(
            "funded-clock-range", "the placed writer validates a session read at its exact claim",
            check, ("Self::Unchanged(_) => Ok(true),",),
        )

    def test_unchanged_index_range_keeps_half_open_bounds(self):
        self.check_rejected_replacements(
            "funded-clock-range", "an unchanged index range checks its half open bounds and refuses changes",
            "upper.as_deref().is_none_or(|upper| key < upper))",
            ("upper.as_deref().is_none_or(|upper| key <= upper))",),
        )

    def test_placed_claim_checks_point_erasure_valid_boundaries_and_compound_ranges(self):
        for law, original, replacement in (
            ("the placed claim uses the retained time of its exact cut",
             "Some(recorded) => recorded,\n        None if position == 0 => Timestamp::MIN,",
             "Some(_) => head.system_time,\n        None if position == 0 => Timestamp::MIN,"),
            ("the placed claim uses the retained time of its exact cut",
             "None if position == 0 => Timestamp::MIN,", "None => Timestamp::MIN,"),
            ("a claimed point checks its erase and current generation before accepting",
             "rows.reads().erased_after(table, *iid, cut.system_time)?", "false"),
            ("a placed claim rejects a recorded change or a crossed valid time boundary",
             "cut.system_time < at && at <= now", "cut.system_time < at && at < now"),
            ("a placed claim rejects a recorded change or a crossed valid time boundary",
             " || crossed(version.valid.upper())", ""),
            ("a compound index claim checks the whole table",
             "(!column.is_compound()).then(|| (column.column.clone(), lower.clone(), upper.clone()))",
             "Some((column.column.clone(), lower.clone(), upper.clone()))"),
            # claim_cut skips check_not_undone
            ("a claim cut refuses undone bases, foreign databases and versions above v - 1, and uses the retained cut time",
             "    if basis.database_id() == head.basis.database_id() {\n        meta.check_not_undone(basis.position())?;\n    }\n",
             ""),
            # accepts a basis from an unrelated shard
            ("a claim cut refuses undone bases, foreign databases and versions above v - 1, and uses the retained cut time",
             "let Some(below) = reads.across().filter(|_| basis.database_id() == head.basis.database_id()) else {",
             "let Some(below) = reads.across() else {"),
            # accepts a position above v-1
            ("a claim cut refuses undone bases, foreign databases and versions above v - 1, and uses the retained cut time",
             "if basis.position() > below {",
             "if false {"),
            ("a claim cut refuses undone bases, foreign databases and versions above v - 1, and uses the retained cut time",
             "if basis.position() > below {",
             "if basis.position() > below + 1 {"),
            ("a claim cut refuses undone bases, foreign databases and versions above v - 1, and uses the retained cut time",
             "Some(system_time) => Ok(Cut { basis, system_time }),",
             "Some(_) => Ok(Cut { basis, system_time: head.system_time }),"),
            ("a claim cut refuses undone bases, foreign databases and versions above v - 1, and uses the retained cut time",
             "None if basis.position() == 0 => Ok(Cut { basis, system_time: Timestamp::MIN }),",
             "None => Ok(Cut { basis, system_time: Timestamp::MIN }),"),
        ):
            self.check_rejected_replacements("funded-clock-range", law, original, (replacement,))

    def test_erasure_rejects_stale_or_misdirected_page_edits(self):
        leaf = "Some(patch) => (patch.patch.clone(), patch.page),"
        compare = "keyring.successors(leaf).filter(|held| *held != successor).eq(over.iter())"
        for law, original, replacements in (
            ("the patch writes only the resolved leaf and reuses an existing edit to that leaf",
             leaf, ("Some(_) => (site.original.clone(), page),",)),
            ("the keyring compares the prior set without the idempotent successor",
             compare, ("true", "keyring.successors(leaf).eq(over.iter())")),
            ("the expected leaf links are fresh and exclude links visible in the selected view",
             "if over.iter().any(|successor| follows.contains(&successor.scope)) {", ("if false {",)),
            ("the collector and audit resolve a fresh view", "read: KeyringRead::Fresh,", ("read: KeyringRead::Leased,",)),
        ):
            self.check_rejected_replacements("page-successors", law, original, replacements)

    def test_erasure_follows_each_page_and_protects_shared_objects(self):
        follow = "Some(next) => at = patch_page(&next)?,"
        puncture = "(!outside.contains(&leaf.object)).then(|| LeafPuncture::page(leaf.page))"
        for law, original, changed in (
            ("the view follows every page through its last applicable successor", follow, "Some(_) => break,"),
            ("data leaf punctures share the successor edit and respect outside reach",
             puncture, "Some(LeafPuncture::page(leaf.page))"),
            ("none cannot cancel the accumulated puncture",
             "(None, other) | (other, None) => other,",
             "(None, _) | (_, None) => None,"),
            ("lost reached pages are refused unless the view already overlays them",
             ".filter(|page| reached_pages.contains(page) && !overlay.contains_key(page))",
             ".filter(|page| !reached_pages.contains(page) && !overlay.contains_key(page))"),
            ("collection traverses fresh page patches and replacement metadata", "PatchKind::Pages => pending.push(patch),",
             "PatchKind::Pages => (),"),
        ):
            self.check_rejected_replacements("page-successors", law, original, (changed,))

    def test_erasure_metadata_covers_only_the_patched_blocks_and_dropped_objects(self):
        patched = "let digests = blocks.iter().map(|(block, (_, digest))| (*block, *digest));"
        sketches = "let (bytes, index) = file.write_run_index(&directory, Vec::new())?;"
        drops = "file.artefacts.iter().filter(|artefact| artefact.metadata.as_ref().map_or(OwnerView::Stored, |record| record.typed_owner_view()) == replaced_view)"
        for law, original, replacements in (
            ("metadata adopts the patched block digests without reusing sketches",
             patched, ("let digests = std::iter::empty();",)),
            ("metadata adopts the patched block digests without reusing sketches",
             sketches, (sketches.replace("Vec::new()", "old_sketches"),)),
            ("the patch rebuilds metadata over the same blocks and stores only the replacing file",
             "Replacement { file: replacement }", ("Replacement { file: unfollowed }",)),
            ("a view replaces metadata and run index from each metadata patch without a dropped list",
             "replaced.run_index = patch.file.run_index;", ("replaced.artefacts.clear();",)),
            ("a view replaces metadata and run index from each metadata patch without a dropped list",
             "replaced.sections = patch.file.sections;", ("", "replaced.sections.clear();")),
            ("the fresh metadata audit walks every link and checks catalog derived objects over the replaced view",
             drops, ("std::iter::empty()", "file.artefacts.iter()")),
            ("the fresh metadata audit walks every link and checks catalog derived objects over the replaced view",
             "let Some((by, _position)) = condemned_by(&successor.patch) && by == issuer", ("true",)),
            ("the fresh metadata audit walks every link and checks catalog derived objects over the replaced view",
             "pending.extend(sealed_object(patch.file.metadata.as_ref())?.map(|(key, seal, _)| (key, seal)));", ("",)),
        ):
            self.check_rejected_replacements("page-successors", law, original, replacements)

    def test_old_artefacts_cannot_escape_the_mark_or_the_union_of_subtree_views(self):
        final_check = "if self.database.ledger_overtaken(ancestors, &planned).await? {"
        for law, original, replacements in (
            ("one confirmed head supplies the builder view and its planned ledger mark",
             "Ok((database.head(), database.erasure_reader.mark()))",
             ("Ok((database.head(), mark_after_build))",)),
            ("the final check reads the whole lineage including declared loss links",
             "let chain = self.chain_of(ancestors).await?;\n        rtdb_fold_persisted::ledger::erase_ledger::overtaken",
             ("let chain = [self.options.database];\n        rtdb_fold_persisted::ledger::erase_ledger::overtaken",)),
            ("the domain's lineage chain is the maintenance chain over the domain store",
             "rtdb_maintenance::jobs::lineage_chain(self.options.domain_objects.as_ref(), self.options.database, ancestors).await",
             ("Ok(vec![self.options.database])", "rtdb_maintenance::jobs::lineage_chain(self.store.as_ref(), self.options.database, ancestors).await")),
            ("a lineage chain follows every declared loss link",
             "rtdb_unit_store::crypt::lineage::through_losses(db_id, ancestors, &lost)",
             ("ancestors.into_iter()",)),
            ("a lineage chain follows every declared loss link",
             "loss_links(store, std::iter::once(db_id).chain(ancestors.iter().copied()))",
             ("loss_links(store, std::iter::once(db_id))",)),
            ("the writer stamps every job and checks every ledger as its last pre-append await",
             final_check, (final_check.replace(".await? {", ".await? && later.await? {"),)),
            ("a clean read can skip only without a held derived object",
             "if data.is_none() && !routed && erased.held(descriptor, &reached)?.is_empty()",
             ("if data.is_none() && !routed", "if data.is_none() && erased.held(descriptor, &reached)?.is_empty()", "if true")),
            ("the audit fails when the overlaid view still carries a stale derived artefact",
             "held.extend(erased.held_artefacts(table, descriptor).await?);", ("",)),
            ("the writer overrides every artefact mark and missing marks count as old",
             "artefact.planned = Some(planned.clone());", ("artefact.planned.get_or_insert(planned.clone());",)),
            ("the writer overrides every artefact mark and missing marks count as old",
             "let Some(planned) = &self.planned else { return true };", ("let Some(planned) = &self.planned else { return false };",)),
            ("the shared view patch carries the union of artefacts from all subtree members",
             "let carried = self.carried(&reading, &tables).await?;", ("let carried = self.carried(&reading[..1], &tables).await?;",)),
        ):
            self.check_rejected_replacements("page-successors", law, original, replacements)

    def test_a_failed_erase_pages_when_in_margin_or_unreadable_without_changing_its_error(self):
        for original, replacements in (
            ("Err(error) if !error.is(&Kind::Fault(FaultKind::ErasureIncident)) => error,", ("Err(error) => error,",)),
            ("let owed = owed.unwrap_or_else(|| still_owed(&[], &positions));",
             ("let owed = owed.unwrap_or_default();",)),
            ("Some(erase_by) => within_margin(&self.time, erase_by).await,\n                None => true,",
             ("Some(_) => true,\n                None => true,", "Some(erase_by) => within_margin(&self.time, erase_by).await,\n                None => false,")),
            ("incident.raise(self.storage.incidents());\n            }\n        }\n        Err(error)", ("incident.raise(self.storage.incidents());\n            }\n        }\n        Ok(BTreeMap::new())",)),
        ):
            self.check_rejected_replacements(
                "page-successors", "the incident path checks only owed deadlines and returns the original error",
                original, replacements,
            )

    def test_a_failed_erase_retains_prior_unresolved_current_and_later_positions(self):
        for original, replacements in (
            ("let settled = [failed.as_slice(), unfinished.as_slice(), behind.as_slice()].concat();",
             ("let settled = failed.clone();", "let settled = [failed.as_slice(), unfinished.as_slice()].concat();")),
            ("*owed = Some(still_owed(&settled, &positions[index..]));",
             ("*owed = Some(still_owed(&settled, &positions[index + 1..]));",)),
            ("[settled, vec![(position, entry.erase_by)]].concat(), &positions[index + 1..]",
             ("settled, &positions[index + 1..]", "[settled, vec![(position, entry.erase_by)]].concat(), &[]")),
        ):
            self.check_rejected_replacements(
                "page-successors", "a failing pass retains previous unresolved erases and every unprocessed position",
                original, replacements,
            )

    def test_an_erase_whose_recovery_copies_lag_stays_owed(self):
        for original, replacements in (
            ("behind.push((position, entry.erase_by));", ("let _ = (position, entry.erase_by);",)),
            ("if !self.settle_recovery(marking.as_ref(), &domain, issuer, position).await? {",
             ("if false && !self.settle_recovery(marking.as_ref(), &domain, issuer, position).await? {",)),
            ("*owed = Some(still_owed(&[failed.as_slice(), unfinished.as_slice(), behind.as_slice()].concat(), &[]));",
             ("*owed = Some(still_owed(&[failed.as_slice(), unfinished.as_slice()].concat(), &[]));",)),
        ):
            self.check_rejected_replacements(
                "page-successors", "the final owed set retains exactly failed and unfinished audits and erases whose recovery copies lag",
                original, replacements,
            )

    def test_an_erase_is_settled_only_once_every_recorded_keyring_settles_in_both_regions(self):
        for original, replacements in (
            ("KeyringRegions::Behind => return Ok(false),", ("KeyringRegions::Behind => {}",)),
            ("KeyringRegions::Live | KeyringRegions::Retired => {}",
             ("KeyringRegions::Live | KeyringRegions::Retired => return Ok(true),",)),
            ("KeyringRegions::Absent => return Err(", ("KeyringRegions::Absent => return Ok(true), _ if false => return Err(",)),
            ("if evidence.recovery_settled() {\n            return Ok(true);\n        }\n        for ring in &evidence.keyrings {",
             ("if evidence.recovery_settled() {\n            return Ok(true);\n        }\n        for ring in evidence.keyrings.iter().take(1) {",)),
        ):
            self.check_rejected_replacements(
                "page-successors", "an erase settles in every region only once every recorded keyring settles live or retired",
                original, replacements,
            )

    def test_a_keyring_retired_only_in_the_serving_region_fails_the_collection_pass(self):
        for original, replacements in (
            ("require_regional_collection(ring, collection, keys.settle(ring).await?)?;",
             ("require_regional_collection(ring, collection, KeyringRegions::Retired)?;",)),
            ("(_, KeyringRegions::Behind) => Err(StorageError::Remote {",
             ("(_, KeyringRegions::Behind) => Ok(()), _ if false => Err(StorageError::Remote {",)),
            ("(KeyringCollection::UploadClaim, KeyringRegions::Absent)",
             ("(_, KeyringRegions::Absent)",)),
            ("require_regional_collection(ring, KeyringCollection::PuncturedObjects, keys.settle(ring).await?)?;",
             ("require_regional_collection(ring, KeyringCollection::PuncturedObjects, KeyringRegions::Live)?;",)),
        ):
            self.check_rejected_replacements(
                "reverse-birth", "a keyring the serving region holds retired is destroying until settle finds its tombstone in both regions",
                original, replacements,
            )
        self.check_rejected_replacements(
            "reverse-birth", "puncture_retired aborts on unreadable keyring or head evidence before retiring a keyring",
            "require_regional_collection(ring, collection, keys.settle(ring).await?)?;",
            ("require_regional_collection(ring, collection, KeyringRegions::Retired)?;",),
        )

    def test_a_swap_cannot_puncture_a_keyring_it_did_not_record(self):
        record = "intent.record(by_ring.iter().filter(|(_, edits)| edits.iter().any(ObjectErasure::punctures)).map(|(ring, _)| *ring)).await?;"
        self.check_rejected_replacements(
            "terminal-disposal", "successor publication and puncture land in a keyring swap, after the punctured keyrings are recorded",
            record, ("", record.replace(".await?;", ";")),
        )

    def test_logkeeper_cannot_ignore_nearest_scope_order_on_a_page(self):
        if self.logkeeper_root is None:
            self.skipTest("Pass --logkeeper-root to exercise the pinned dependency")
        order = "lineage.iter().find_map(|database| successors(keyring, leaf).find(|successor| successor.scope == *database))"
        self.check_rejected_replacements(
            "logkeeper-page-successors", "the keyring takes the first matching scope from the reader's lineage",
            order, (order.replace(".iter().find_map", ".iter().rev().find_map"),),
            source_root=self.logkeeper_root, manifest=LOGKEEPER_PAGE_SUCCESSORS,
        )

    def test_a_suspended_submit_decides_on_the_suspended_kind(self):
        decision = "Err(error) if error.is(&rtdb_value::error::Kind::Conflict(rtdb_value::error::ConflictKind::Suspended)) && writer_epoch.is_none() => {"
        self.check_rejected_replacements(
            "suspension", "a suspended submit exchange wakes for erasure only on an erase-only first submit", decision,
            (decision.replace("ConflictKind::Suspended", "ConflictKind::HeadMoved"),),
        )

    def test_cell_refusals_raise_their_owner_declared_codes(self):
        for shell, law, original, replacement in (
            ("disposal-tombstone", "an ended head refuses an ID claim",
             "Head::End { .. } => Anomaly::from_code(crate::errors::PLANNED_ENDED,",
             "Head::End { .. } => Anomaly::from_code(crate::errors::CLAIMED_ID_TAKEN,"),
            ("fork-filter-opening", "cell admission bounds the entry count",
             'return Err(Anomaly::from_code(crate::errors::FORK_RANGE, format!("A fork filter admits',
             'return Err(Anomaly::from_code(crate::errors::FORK_EVIDENCE, format!("A fork filter admits'),
            ("inherited-restore", "public restore retry returns the retained proof and marker",
             'Anomaly::from_code(crate::errors::RESTORE_SCOPE, "The recorded restore has no cut evidence")',
             'Anomaly::from_code(crate::errors::RESTORE_EPOCH, "The recorded restore has no cut evidence")'),
            ("predicate-erasure", "delivery judges the recorded deadline on a fresh keeper lower bound",
             'Anomaly::from_code(rtdb_log::errors::UNWITNESSED, "no seat")',
             'Anomaly::from_code(rtdb_log::errors::LOG_UNKNOWN, "no seat")'),
            ("predicate-erasure", "delivery judges the recorded deadline on a fresh keeper lower bound",
             "Err(error) => Err(Anomaly::from_code(rtdb_fold_core::errors::ERASED_SINCE_BASIS,",
             "Err(error) => Err(Anomaly::from_code(rtdb_store::errors::CONTENDED,"),
            ("suspension", "the cold restore checks suspension against the head it will replace",
             'Anomaly::from_code(rtdb_writer::errors::SUSPENDED, format!("{db} is suspended; it restores nothing',
             'Anomaly::from_code(rtdb_writer::errors::NAME_TAKEN, format!("{db} is suspended; it restores nothing'),
            ("terminal-split", "each split binds every child's fork lineage and signed birth to the selected source and filter",
             "Anomaly::from_code(crate::errors::SPLIT_CHILD_WRONG_CUT,",
             "Anomaly::from_code(crate::errors::SPLIT_CHILD_NOT_RESERVED,"),
            ("terminal-split", "each split binds every child's fork lineage and signed birth to the selected source and filter",
             "Anomaly::from_code(crate::errors::SPLIT_CHILD_WRONG_FILTER,",
             "Anomaly::from_code(crate::errors::SPLIT_CHILD_NOT_RESERVED,"),
            ("terminal-successor", "a local writer is parked before routing and an ended local head uses recovery",
             "Some((_, Place::Writer(_))) => Err(Anomaly::from_code(rtdb_database::errors::DATABASE_NOT_HELD,",
             "Some((_, Place::Writer(_))) => Err(Anomaly::from_code(crate::errors::WRITER_MOVING,"),
            ("terminal-successor", "an unrecorded fork refuses retryably",
             "Anomaly::from_code(crate::errors::TERMINAL_SUCCESSOR_UNRECORDED, format!(",
             "Anomaly::from_code(crate::errors::TERMINAL_EVIDENCE_UNSETTLED, format!("),
        ):
            with self.subTest(shell=shell, law=law, original=original):
                self.check_rejected_replacements(shell, law, original, (replacement,))

    def test_loss_witness_refuses_every_head_but_a_checked_loss_as_a_caller_error(self):
        law = "the loss witness requires a checked loss naming a successor"
        refusal = "_ => Err(Anomaly::from_code(crate::errors::MULTI_NOT_LOST,"
        self.check_rejected_replacements("lost-roots", law, refusal, (
            "_ => Err(Anomaly::from_code(crate::errors::LOG_UNAVAILABLE,",
            "_ => Err(Anomaly::from_code(crate::errors::NOT_LOST,",
        ))
        kind = 'Code::new("rtdb.multi/not-lost", Kind::Incorrect(IncorrectKind::Invalid));'
        self.check_rejected_replacements("lost-roots", "the loss witness refusal is an Incorrect caller error", kind, (
            kind.replace("Kind::Incorrect(IncorrectKind::Invalid)", "Kind::Unavailable(UnavailableKind::Unavailable)"),
            kind.replace("Kind::Incorrect(IncorrectKind::Invalid)", "Kind::Conflict(ConflictKind::Conflict)"),
        ))

    def test_loss_release_cannot_bypass_a_witness_or_disposal_guard(self):
        rooted = "let rooted = SuccessorRooted::read(store, self.storage.domain_name(), lost).await?;"
        self.check_rejected_replacements(
            "lost-roots", "the release refuses an unrooted successor before any release edit",
            rooted, ("let rooted = SuccessorRooted { lost: db_id };",),
        )
        self.check_rejected_replacements(
            "lost-roots", "the unrooted successor refusal comes strictly from reclaim disposal_verdict",
            "let successor_rooted_or_ended = CollectionRecords::new(store).has_registered_root(lost.successor()).await?;",
            ("let successor_rooted_or_ended = true;",),
        )
        self.check_rejected_replacements(
            "lost-roots", "the unrooted successor refusal comes strictly from reclaim disposal_verdict",
            "DisposalVerdict::Await(reason @ AwaitReason::SuccessorUnrooted { .. }) => {\n                return Err(map_await(reason));\n            }",
            ("DisposalVerdict::Await(AwaitReason::SuccessorUnrooted { .. }) => {}",),
        )
        self.check_rejected_replacements(
            "lost-roots", "a checked drop releases only the predecessor that names it",
            "if lost.successor() != dropped.db() || collection.has_final_retirement(db_id).await?",
            ("if false || collection.has_final_retirement(db_id).await?",
             "if lost.successor() != dropped.db() || false"),
        )
        self.check_rejected_replacements(
            "lost-roots", "a checked drop releases only the predecessor that names it",
            "Disposal::Absent if !lineage::exists(store, db_id).await? => Ok(()),\n            Disposal::Disposing => Ok(()),",
            ("Disposal::Disposing => Ok(()),",
             "Disposal::Absent if !lineage::exists(store, db_id).await? => Ok(()),\n"
             "            Disposal::Disposing => self.record_loss_release(db_id).await,"),
        )

    def test_loss_release_retry_cannot_collect_before_deregistration(self):
        resume = "collection.delete_root_register(db_id).await?;\n        }\n        Ok(self.collect_after_head(db_id, true, None, None).await?)"
        self.check_rejected_replacements(
            "lost-roots", "an interrupted marked release finishes deregistration before collecting",
            resume, (resume.replace("collection.delete_root_register(db_id).await?;", ""),),
        )

    def test_a_fork_childs_objects_stay_claimed_until_it_publishes_its_own_roots(self):
        law = "a fork child's objects stay claimed until the child publishes its own roots"
        self.check_rejected_replacements(
            "lost-roots", law,
            "ClaimStep::WriterEpoch(0) => has_live_roots && 0 < registered_epoch,",
            (
                "ClaimStep::WriterEpoch(0) => 0 < registered_epoch,",
                "ClaimStep::WriterEpoch(0) => true,",
            ),
        )
        wiring = "orphan collection judges every claim through the kernel over the registered epoch and live roots"
        self.check_rejected_replacements(
            "lost-roots", wiring,
            "let has_live_roots = collection.has_registered_root(db).await?;",
            ("let has_live_roots = true;",),
        )
        self.check_rejected_replacements(
            "lost-roots", wiring,
            "family.root_set.has_live_roots = has_live_roots;",
            ("family.root_set.has_live_roots = true;",),
        )
        self.check_rejected_replacements(
            "lost-roots", law,
            "ClaimStep::WriterEpoch(epoch) => epoch < registered_epoch,",
            ("ClaimStep::WriterEpoch(epoch) => epoch <= registered_epoch,",),
        )
        self.check_rejected_replacements(
            "lost-roots", wiring,
            ".filter(|(_, claims)| claims.iter().all(collectable))",
            (".filter(|(_, claims)| claims.iter().any(collectable))",),
        )
        self.check_rejected_replacements(
            "lost-roots", wiring,
            "Claimant::WriterEpoch(epoch) => ClaimantKind::WriterEpoch(epoch),",
            ("Claimant::WriterEpoch(epoch) => ClaimantKind::WriterEpoch(epoch.saturating_sub(1)),",),
        )
        self.check_rejected_replacements(
            "lost-roots", "unregistered databases report writer epoch zero",
            "self.read_root_register(database).await?.map_or(0, |register| register.epoch)",
            ("self.read_root_register(database).await?.map_or(1, |register| register.epoch)",),
        )

    def test_collection_checks_database_at_decode_and_before_deletion(self):
        self.check_rejected_replacements(
            "collector",
            "an object deleted by collection belongs to the database being collected",
            "if record_database != db {",
            ("if false {",),
        )
        self.check_rejected_replacements(
            "collector",
            "an object deleted by collection belongs to the database being collected",
            "if rtdb_unit_store::reclaim_ledger::exclusive_database(key).is_some_and(|owner| owner != db) {",
            ("if false {",),
        )
        self.check_rejected_replacements(
            "collector",
            "collection key decode refuses keys of another database",
            'if parsed.database() != expected_database {\n            return Err(bad_key(key, "collection key belongs to another database"));\n        }',
            (
                'if false {\n            return Err(bad_key(key, "collection key belongs to another database"));\n        }',
                "",
            ),
        )

    def test_loss_reclamation_waits_for_lineage_and_preserves_a_finished_release(self):
        safety = "if !lineage.has_live_children() && lineage.edges.is_empty() {"
        absent = "Disposal::Absent if !lineage::exists(store, db_id).await? => return Ok(Collected::default()),\n            Disposal::Disposing => return Ok(self.dispose_pass(db_id, None).await?.0),"
        self.check_rejected_replacements(
            "lost-roots", "a released loss enters disposal only after its children and edges leave",
            safety, (safety.replace("&&", "||"),),
        )
        self.check_rejected_replacements(
            "lost-roots", "a collected loss cannot restart the release",
            absent, ("Disposal::Disposing => return Ok(self.dispose_pass(db_id, None).await?.0),",),
        )

    def test_loss_collection_requires_the_marker_under_either_head_observation(self):
        for law, original, replacement in (
            ("a fresh lost head waits on the release marker",
             "CollectionRecords::new(self.storage.store().as_ref()).resume_segment_drops(log, None).await?;",
             ""),
            ("a fresh lost head waits on the release marker",
             "} else if lost {\n            return Ok(Collected::default());\n        }",
             "}"),
            ("a fresh lost head waits on the release marker",
             "return match self.release_lost(lost).await {",
             "return match Ok(Collected::default()) {"),
            ("a fresh lost head waits on the release marker",
             ")) => Ok(Collected { deleted: 0, pending: 1 }),\n                Err(error) => Err(error.into_anomaly(log.database())),",
             ")) => self.collect_after_head(log.database(), false, Some(head), Some(log)).await,\n"
             "                Err(error) => Err(error.into_anomaly(log.database())),"),
            ("the collector locates the declared predecessor and obtains its checked log witness",
             "let Some(ended) = pool.lost_end(lost).await? else { return Ok(collected) };",
             "let Some(ended) = pool.lost_end(db).await? else { return Ok(collected) };"),
            ("the retirement snapshot settles ordinary records before final retirement",
             "self.settle_records(&mut family, db, records, keep_upload_tags).await?",
             "self.settle_records(&mut family, db, collection.retirements(db).await?, keep_upload_tags).await?"),
            ("a checked drop releases only the predecessor that names it",
             "lost.successor() != dropped.db() || ", ""),
        ):
            self.check_rejected_replacements("lost-roots", law, original, (replacement,))

    def test_loss_release_cannot_sweep_a_databases_prefix(self):
        manifest = RULES / "lost-roots.json"
        check = next(check for check in json.loads(manifest.read_text())["checks"] if "forbid" in check)
        relative, = check["paths"]
        source = (ROOT / relative).read_text()
        opening = "async fn release(&self, rooted: SuccessorRooted) -> Result<()> {"
        self.assertEqual(source.count(opening), 1)
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            file = root / relative
            file.parent.mkdir(parents=True)
            trial = root / manifest.name
            trial.write_text(json.dumps({"checks": [{"paths": [relative], "forbid": check["forbid"]}]}))
            file.write_text(source)
            self.assertEqual(check_shell(root, trial), [])
            file.write_text(source.replace(opening, opening + "\n        let _ = store.list(Some(&prefix)).await?;"))
            failures = check_shell(root, trial)
            self.assertEqual(len(failures), 1)
            self.assertIn("forbidden a direct prefix sweep in the release function", failures[0])

    def test_exact_seal_cannot_cover_a_different_cut_or_omit_its_kind(self):
        bound = "Some(seal) if exact => seal.holds(logkeeper_contract::Lsn(covers)),"
        span = "Some(seal) if !seal.span_valid(genesis.base) => false,"
        kind = "sealed.is_some_and(|sealed| sealed.kind() == proto::SealKind::Exact && !sealed.genesis.is_empty())"
        law = "the exact seal's batch holds the requested cut, every seal's span is valid, and the covering seal reaches at least it"
        self.check_rejected_replacements(
            "seal-evidence", law, bound, ("Some(seal) if exact => seal.last.0 >= covers,", "Some(seal) if exact => seal.last.0 == covers,"),
        )
        self.check_rejected_replacements("seal-evidence", law, span, ("",))
        self.check_rejected_replacements(
            "seal-evidence", "an exact request requires an inline genesis with an exact seal",
            kind, (kind.replace("is_some_and", "is_none_or"), kind.replace("proto::SealKind::Exact", "proto::SealKind::Covering")),
        )

    def test_an_inline_custody_seal_must_verify_and_hold_the_cut(self):
        guard = ("let verified = VerifiedSeal::verify(&genesis, &seal).map_err(|_| invalid())?;\n"
                 "    if !verified.holds(Lsn(at)) {")
        self.check_rejected_replacements(
            "seal-evidence", "a custody seal when present is exact and holds the cut", guard,
            ("if !seal.holds(Lsn(at)) {", guard.replace("!verified.holds(Lsn(at))", "false")),
        )

    def test_terminal_recovery_checks_exact_kept_evidence(self):
        checks = (
            ("the terminal seal writes create-only evidence before the End head seal",
             "self.records.terminal_evidence().create(&key, &evidence).await?",
             "Ok::<_, Anomaly>(CasOutcome::Applied(Default::default()))?"),
            ("missing terminal evidence retries through lifecycle routing",
             " | UnavailableKind::TerminalUnsealed)", ")"),
        )
        for law, original, replacement in checks:
            self.check_rejected_replacements("seal-evidence", law, original, (replacement,))

    def test_terminal_fence_is_kept_from_the_parked_register(self):
        self.check_rejected_replacements(
            "seal-evidence", "fence-backed evidence verifies the bound checkpoint under trusted keeper identities",
            "checkpoint.verify_evidence(verifier).ok()?;", ("",),
        )

        law = "fence-backed evidence binds the database, epoch, cut and chain"
        for guard in ("self.writer_epoch == writer_epoch", "checkpoint.db.db == database",
                      "checkpoint.genesis().db == checkpoint.db", "checkpoint.through == through",
                      "checkpoint.chain == chain"):
            self.check_rejected_replacements("seal-evidence", law, guard, ("true",))

    def test_fenced_receipts_bind_the_certified_cut_and_keep_batch_evidence_separate(self):
        for law, original, replacement in (
            ("a terminal fence check uses the receipt database and the decision's epoch cut and chain",
             "cut.database_id == receipt.database_id && cut.position > 0", "true"),
            ("a terminal fence check uses the receipt database and the decision's epoch cut and chain",
             "cut.position, &receipt.fenced_chain", "cut.position, &[]"),
            ("a parked fence check uses the observed scope cut chain and basis",
             "scope.writer_epoch <= head.version", "true"),
            ("a parked fence check uses the observed scope cut chain and basis",
             "basis.checkpoint() != Some(&checkpoint) || !checkpoint.names(&parked.root)", "false"),
            ("parked batch coverage requires Exact evidence",
             "let Some(proto::parked_head::Evidence::Exact(exact)) = &parked.evidence",
             "let Some(proto::parked_head::Evidence::FenceBacked(exact)) = &parked.evidence"),
            ("the terminal receipt returns the verified evidence from its create-only register",
             "if evidence.digest() != expected_digest {", "if false {"),
        ):
            self.check_rejected_replacements("seal-evidence", law, original, (replacement,))

        fork_seal = ("rtdb.data.v1.SealEvidence sealed = 3;\n  rtdb.data.v1.ServingScope scope = 4;\n"
                     "  // The signed birth header carries the salted filter digest for a filtered fork.\n"
                     "  ForkBirthEvidence birth = 7;")
        self.check_rejected_replacements(
            "seal-evidence", "fork receipts carry the writer seal type",
            fork_seal, (fork_seal.replace("SealEvidence", "FenceBacked"),),
        )

    def test_public_terminal_replay_uses_the_retained_database_and_pool(self):
        for original, replacement in (
            ("let LifecycleReadRequest { name, pool, read } = request;\n        if !caller.admits_pool(&pool) {",
             "let LifecycleReadRequest { name, pool, read } = request;\n        if false {"),
            ("if !self.authorizer.admits(caller.principal(), LifecycleTarget::Name(&name), LifecycleVerb::Read).await? {", "if false {"),
        ):
            self.check_rejected_replacements(
                "terminal-split", "terminal replay checks pool scope and dispatches without a receipt",
                original, (replacement,),
            )
        for law, original, replacement in (
            ("terminal replay returns only a standing ended decision with verified evidence",
             "Standing::Live { .. } => Ok(TerminalReplay::NoDecision),",
             "Standing::Live { .. } => Ok(TerminalReplay::Gone),"),
            ("the terminal drop preserves the recorded pool and name by database id",
             "record: dropping, ..current.value", "record: dropping, ..replacement_scope"),
            ("a new terminal order dispatches through LifecycleDesk",
             "if evidence.database != *db {", "if false {"),
        ):
            self.check_rejected_replacements("seal-evidence", law, original, (replacement,))

    def test_receipt_seals_follow_the_original_cut_until_its_pack_retires(self):
        for law, original, replacement in (
            ("exact submit retries use the original receipt position",
             "let seal = self.cut_evidence(self.cut_lsn(receipt.basis.position())?, None).await?;", "let seal = None;"),
            ("the pack lands before the segment key is released",
             "archive.keep(publication.store.as_ref(), range, bytes).await?;", ""),
            ("collection retires packs strictly below the published floor",
             "pack.range.last < position", "pack.range.last <= position"),
            ("submit deduplicates genesis only for covering seals",
             ".filter(|sealed| sealed.kind() == proto::SealKind::Covering)", ""),
            ("a fresh erase faults rather than replying without evidence",
             "if !receipt.replayed && seal.is_none() {", "if false {"),
            ("an erase retries from its kept seal and returns the winning bytes",
             "if (at < state.log_floor || self.database.db_log.seat().is_none())", "if (false || self.database.db_log.seat().is_none())"),
            ("original cut evidence reads the original keeper seal or its pack",
             "Ok(batch) => return batch.take(at).map(Some),", "Ok(_) => {}"),
            ("original cut evidence reads the original keeper seal or its pack",
             "        // A drop can publish the pack while a read of its segment is in flight.\n        if let Some(kept) = self.kept_cut(at).await? {\n            return Ok(Some(kept));\n        }\n", ""),
            ("a park keeps Exact or FenceBacked evidence before dropping the segment",
             "self.keep_parked_exact(db, head.version.0, &exact).await?,", "(),"),
            ("a park keeps Exact or FenceBacked evidence before dropping the segment",
             "keep_parked_fence(&self.registers, &self.cell, &self.log(db), &head, head.version.0).await?,", "(),"),
            ("a parked seal must match the committed checkpoint and hold the cut",
             "seal.holds(at) && seal.last == checkpoint.through && seal.chain == checkpoint.chain",
             "seal.holds(at) && seal.last == checkpoint.through"),
        ):
            self.check_rejected_replacements("seal-evidence", law, original, (replacement,))

    def test_roll_cannot_accept_an_unverified_or_differently_bound_final_seal(self):
        verify = "Some(seal) => VerifiedSeal::verify(prior, seal)?.end(),"
        matches = "if reached != end || final_seal.is_some_and(|seal| seal.last < prior.base) {"
        self.check_rejected_replacements(
            "seal-evidence", "a roll must match the verified predecessor end and its chain digest",
            verify, ("Some(seal) => BatchEnd { segment: prior_id, last: seal.last, chain: seal.chain },",),
        )
        self.check_rejected_replacements(
            "seal-evidence", "a roll must match the verified predecessor end and its chain digest",
            matches, (matches.replace("reached != end", "reached.last != end.last"),),
        )

    def test_roll_and_park_require_their_own_authenticated_continuity_evidence(self):
        quorum = "!= Some((end.last, end.chain, true))"
        held = "if held_end != end || final_seal.is_some_and(|seal| !seal.reseals(held)) {"
        checkpoint = "if !matches!(&checkpoint.evidence, CheckpointEvidence::Sealed { .. })"
        for law, original, replacements in (
            ("a roll must use the named predecessor and its roster", "if members != &prior.members {", ("if false {",)),
            ("a roll requires an authenticated quorum for the same end and chain", quorum,
             (".map(|(last, chain, _)| (last, chain)) != Some((end.last, end.chain))",
              ".map(|(last, _, quorum)| (last, quorum)) != Some((end.last, true))")),
            ("continuity succeeds only after matching the held evidence", held, ("if held_end != end {",)),
            ("checkpoint continuation names the held predecessor header", "checkpoint.genesis() == &prior_header && ", ("",)),
            ("a parked continuation requires verified sealed evidence and its masking mark", checkpoint, ("if false",)),
            ("a parked continuation requires verified sealed evidence and its masking mark",
             "|| checkpoint.verify_evidence(verifier).is_err()\n                {", ("{",)),
        ):
            self.check_rejected_replacements("seal-evidence", law, original, replacements)

    def test_continuity_callers_use_their_own_held_evidence_before_advancing(self):
        tail = "above.genesis.continuation_of(&older.genesis, None, Some(verifier)).is_ok()"
        recovery = "segment.genesis.continuation_of(&older.genesis, None, Some(verifier))"
        history = "genesis.continuation_of(&prior.genesis, Some(before), Some(log.verifier.as_ref())).is_ok()"
        quarantine = "next.genesis.continuation_of(&segment.genesis, Some(&held), Some(self.own.verifier.as_ref())).is_ok()"
        for law, original, replacement in (
            ("recovery checks a certified direct predecessor before walking the tail above a root", tail, "true"),
            ("recovery checks a certified direct predecessor before walking the tail above a root",
             "Err(Refusal::Punctured | Refusal::NotFound)", "Err(_)"),
            ("recovery requires the shared check before following a predecessor without a root", recovery, "Ok(())"),
            ("history links the next batch from the certified predecessor and held seal", history, history.replace("Some(before)", "None")),
            ("quarantine requires a direct roll continuing the exact held batch", quarantine, quarantine.replace("Some(&held)", "None")),
            ("quarantine checks both a fresh roll and an installed successor before acceptance",
             "head.value.segment().filter(continues)", "head.value.segment()"),
            ("a hot watch waits only behind a checked direct roll", "genesis.continuation_of(previous, held, Some(self.log.verifier.as_ref()))",
             "genesis.continuation_of(previous, None, Some(self.log.verifier.as_ref()))"),
            ("a hot watch waits only behind a checked direct roll", "Err(ContinuityRefusal::HeldBehind) => return Ok(false),",
             "Err(ContinuityRefusal::HeldBehind) => return Ok(true),"),
            ("the watch advances only once its cursor reaches the certified end and chain", "if before != (through, chain)",
             "if before.0 != through"),
            ("the adapter passes its authenticated cursor to the cell continuity check",
             "verifier\n        .links_head(previous, last, &observed.head.value, is_lost)\n        .map_err(|_| incomplete())", "Ok(true)"),
            ("the adapter checks continuity before updating the cursor",
             "if !links_head(verifier, &change.db, &state, &observed, is_lost, &head)? {\n                return Ok(Applied::AwaitingPredecessor);\n            }", ""),
        ):
            self.check_rejected_replacements("seal-evidence", law, original, (replacement,))

    def test_signed_paths_require_the_prior_chain_and_full_reseal_identity(self):
        law = "the starting seal links to the exact prior end and later reseals preserve the span"
        reseal = "Some(before) if next.seal.last == before.last => next.seal.reseals(before),"
        self.check_rejected_replacements(
            "seal-evidence", law, reseal, (reseal.replace("next.seal.reseals(before)", "true"),),
        )
        link = "next.seal.previous_last == at.last && next.seal.previous == at.chain && next.seal.last > at.last"
        self.check_rejected_replacements(
            "seal-evidence", law, link, (link.replace(" && next.seal.previous == at.chain", ""),),
        )
        keeper = "if seal.reseals(&before) {"
        self.check_rejected_replacements(
            "seal-evidence", "the keeper path accepts only links and genuine reseals", keeper,
            ("if seal.last == before.last {",),
        )
        self.check_rejected_replacements(
            "seal-evidence", "the keeper path accepts only links and genuine reseals",
            "if seal.links_onto(&before) { return Ok(SealStep::Advance); }",
            ("if seal.previous_last == before.last { return Ok(SealStep::Advance); }",),
        )

    def test_terminal_successor_and_expected_time_keep_their_full_coordinates(self):
        for law, original, changes in (
            ("the terminal successor must match the position and optional time floor",
             "at == expected.position && as_of.is_none_or(|as_of| expected.time_micros.is_none_or(|time| as_of >= time))",
             ("at == expected.position",)),
            ("the terminal successor must match the position and optional time floor",
             "ChildBirth::Unrecorded => SuccessorFork::Unrecorded", ("ChildBirth::Unrecorded => SuccessorFork::At",)),
            ("terminal expected time compares the full options", "-> bool { expected == recorded }",
             ("-> bool { recorded.is_none() || expected == recorded }",)),
            ("only a confirmed fork admits the successor order",
             "decide::successor_fork(birth, &expected)",
             ("SuccessorFork::At",)),
            ("a local writer is parked before routing and an ended local head uses recovery",
             "Ok(self.seats.park(db).await?.version.0)",
             ("Ok(version)",)),
            ("a local writer is parked before routing and an ended local head uses recovery",
             "SealOp::End { expected_version, decision } => {\n                let version = self.parked_version(db, expected_version).await?;",
             ("SealOp::End { expected_version, decision } => {\n                let version = expected_version;",)),
            ("only an absent or refused register begins a new decision",
             "Some(TerminalRecord::Deciding(_)) => Begin::Busy,",
             ("Some(TerminalRecord::Deciding(_)) => Begin::Decide,",)),
            ("the terminal ending passes the requested position to the versioned seal",
             "expected_end: through,\n            memo: TerminalMemo { successor: *successor, capture_digest: *capture_digest }",
             ("expected_end: Lsn(0),\n            memo: TerminalMemo { successor: *successor, capture_digest: *capture_digest }",)),
            ("a cut with no batch time returns absence", "if position == 0 { return Ok(None); }",
             ("if position == 0 { return Err(unretained()); }",)),
            ("the batch predecessor returns absence when no event was found",
             "let Some(event) = found else { return Ok(None); };",
             ("let Some(event) = found else { return Err(unretained()); };",)),
        ):
            self.check_rejected_replacements("terminal-successor", law, original, changes)

    def test_terminal_restore_marker_agrees_with_heads(self):
        for law, original, replacement in (
            ("a restore marker resolves its cap before the batch predecessor",
             "return Ok(rtdb_history::lineage::restore::restore_cap_time_micros(restore.cap.0, restore.scope_change.as_ref()).map(Timestamp));", ""),
            ("the shared restore cap function resolves scoped cut time before awake cap",
             "(cap_micros != i64::MIN).then_some(cap_micros)", "None"),
            ("the shared restore cap function resolves scoped cut time before awake cap",
             "if let Some(scope) = scope_change {\n        scope.cut_time_micros\n    }",
             "if let Some(scope) = scope_change {\n        None\n    }"),
            ("parking resolves and installs the time at the parked root cut",
             "let time = self.database.fork_history().restore_cap_time(through.0).await?;",
             "let time = Some(root.root_publish.t_through);"),
            ("restore exposure retains the staged time option",
             "if base.version.0.checked_add(1) != Some(epoch) || cut != evidence {",
             "if base.version.0.checked_add(1) != Some(epoch) {"),
            ("Heads delivers the cut time from the same head observation",
             "time_micros: observed.cut.time_micros,", "time_micros: None,"),
        ):
            self.check_rejected_replacements("terminal-successor", law, original, (replacement,))

    def test_terminal_adoption_uses_the_moved_cut_time_and_digest(self):
        adoption = "if self.db != next.db || self.through != next.head.recorded() || self.version != next.version"
        atomic = "let next = HeadRecord { annex: adoption.annex.clone(), ..next };"
        encode = "let birth = encode_with_birth(next.version.0, adoption.cut, &next.bytes(), birth, next.version);"
        matching = "a fresh cold adoption uses only the supplied cut at the matching destination and position"
        for law, original, replacement in (
            (matching, adoption, "if self.version != next.version"),
            (matching, atomic, "let next = next;"),
            (matching, encode, encode.replace(", birth,", ", BirthEvidence::default(),")),
            ("adoption verifies the inherited proof for the recorded origin under the empty annex",
             "if !has_floor { return Err(Refusal::InvalidBasis); }", ""),
            ("adoption bounds carried floor evidence by the moved cut",
             "if annex.position > self.through.0 { return Err(Refusal::InvalidBasis); }", ""),
            ("pool adoption checks the raised floor seal before it creates the destination",
             "VerifiedSeal::verify(&witness.genesis, &seal).is_ok()", "true"),
            ("pool adoption checks the raised floor seal before it creates the destination",
             "timers.arm(&adopted, self.node.as_str()).await?;", ""),
            ("a positive moved end keeps its source cut",
             "logkeeper_contract::EndCause::Split { .. } | logkeeper_contract::EndCause::Moved { .. }",
             "logkeeper_contract::EndCause::Split { .. }"),
            ("pool adoption resolves the moved position through the terminal cut time lookup",
             "RecordedCut::adopted(time, old.cut.frame_digest)", "RecordedCut::adopted(time, None)"),
        ):
            self.check_rejected_replacements("terminal-successor", law, original, (replacement,))

    def test_scoped_loss_and_fork_floors_read_the_destination_observation(self):
        for law, original, replacement in (
            ("waking a cold head passes its declared loss birth into seat acquisition",
             "self.seal_hot(db, current.head.version, loss_birth).await", "self.seal_hot(db, current.head.version, None).await"),
            ("hot seal delegates directly to Seat::seal_hot",
             "match rtdb_log::seat::Seat::seal_hot(&log, expected, loss_birth.clone()).await?",
             "match log.seal(expected, next.clone()).await"),
            ("scoped Heads reads the signed fork or loss birth from the same observation",
             "head.fork_birth(&log.db).map_err(log_error)?", "None"),
            ("loss floor reads the signed SucceedsLoss birth for its recorded predecessor",
             "|| lost.0 != predecessor", ""),
            ("scoped rewind reads the fork birth from the observation",
             "        if log.scoped_heads.is_some() {\n            return Err(birth_evidence_missing());\n        }", ""),
            ("a forked head with no birth evidence refuses rather than reporting no birth",
             "let segment = log.segment_holding_from(&observed.head.value, at).await.map_err(log_anomaly)?\n            .ok_or_else(birth_evidence_missing)?;",
             "let Some(segment) = log.segment_holding_from(&observed.head.value, at).await.map_err(log_anomaly)? else { return Ok(None); };"),
            ("a forked head with no birth evidence refuses rather than reporting no birth",
             "if at > self.database.state().head {\n            return Err(birth_evidence_missing());\n        }",
             "if at > self.database.state().head {\n            return Ok(None);\n        }"),
            ("disposal never drops a forked genesis without a durable birth copy",
             "self.require_durable_fork_birth(log, segment).await?;", ""),
            ("disposal never drops a forked genesis without a durable birth copy",
             "if !durable {\n            return Err(super::restore::birth_evidence_missing());\n        }", ""),
            ("disposal never drops a forked genesis without a durable birth copy",
             "self.ensure_durable_fork_birth(epoch, log, segment, through).await", "Ok(())"),
            ("a scoped head encodes birth and restore evidence slots", "let (birth, bytes) = take_evidence(bytes)?;", "let birth = &[];"),
            ("a pool move carries the source's birth slot to the destination head",
             "(register.birth.clone(), register.restores.clone())", "(Bytes::new(), register.restores.clone())"),
            ("a pool move carries the source's birth slot to the destination head",
             "Ok(BirthEvidence { birth: &self.birth, restores: &self.restores })",
             "Ok(BirthEvidence { birth: &[], restores: &self.restores })"),
            ("a pool move carries the source's birth slot to the destination head",
             "let birth = encode_with_birth(next.version.0, adoption.cut, &next.bytes(), birth, next.version);",
             "let birth = encode_with_birth(next.version.0, adoption.cut, &next.bytes(), BirthEvidence::default(), next.version);"),
        ):
            self.check_rejected_replacements("inherited-restore", law, original, (replacement,))
        for original, replacement in (
            ("verify_loss_link(log, lost, start).await?;", ""),
            ("predecessor.check_head(&head).map_err(crate::log_error)?;", ""),
            ("if *pool != log.db.pool || *successor != log.db.db || !matches_start {", "if false {"),
        ):
            self.check_rejected_replacements(
                "terminal-successor", "seat acquisition checks the declared loss end before becoming hot",
                original, (replacement,),
            )

    def test_collection_cannot_delete_before_the_annex_raise_completes(self):
        awake = (
            "let head = self.advance_history_floor(self.database.authority()?).await?;\n"
            "        let reclaim = &self.database.options.reclaim;"
        )
        awake_early = (
            "let raise = self.advance_history_floor(self.database.authority()?);\n"
            "        let head = seat.log.head().await.map_err(rtdb_log::log_error)?;\n"
            "        let reclaim = &self.database.options.reclaim;\n"
            "        reclaim.collect(&seat.log, &head).await?;\n"
            "        raise.await.map(drop)"
        )
        parked = (
            "let raised = log.raise_restorable_floor(observed, candidate).await.map_err(rtdb_log::write_error)?;\n"
            "                return self.collect_confirmed(log, &raised).await;"
        )
        parked_early = (
            "let previous = observed.head.clone();\n"
            "                let raise = log.raise_restorable_floor(observed, candidate);\n"
            "                let collected = self.collect_confirmed(log, &previous).await?;\n"
            "                raise.await.map_err(rtdb_log::write_error)?;\n"
            "                return Ok(collected);"
        )
        self.check_rejected_replacements(
            "restorable-floor", "awake collection waits for the raise and passes its returned head", awake, (awake_early,),
        )
        self.check_rejected_replacements(
            "restorable-floor", "parked collection waits for the raise and passes its returned head", parked, (parked_early,),
        )

    def test_restorable_floor_retains_its_root_and_original_batch(self):
        for law, original, replacement in (
            ("every pack at the inclusive floor stays", "pack.range.last < position", "pack.range.last <= position"),
            ("root retirement excludes the restore basis at the floor",
             "} else if !own_roots_withheld && !replaced && restorable_anchor_index == Some(idx) {", "} else if false {"),
            ("replacing the prior root requires a pruned recovery basis and archived floor seal",
             "&& present_recovery_basis(head, newest)?", "&& true"),
            ("replacing the prior root requires a pruned recovery basis and archived floor seal",
             ".cut(raised.position.min(restorable.position)).await?.is_some()", ".cut(raised.position.min(restorable.position)).await?.is_none()"),
            ("root retirement receives the confirmed head", "self.witnessed_lower(db).await, head,",
             "self.witnessed_lower(db).await, &unconfirmed_head,"),
            ("archive retirement uses only the confirmed annex",
             "let floor = head.map(RestorableFloor::from_head).transpose().map_err(rtdb_log::log_error)?\n            .map_or(0, |floor| floor.position);",
             "let floor = head.map_or(0, |head| head.value.recorded().0);"),
            ("the writer passes the same log and head into reclamation", "self.reclaim.collect(self, log, head).await",
             "self.reclaim.collect(self, log, &log.head().await.map_err(rtdb_log::log_error)?).await"),
            ("the cell collection bridge forwards the same log and head", "self.reach.collect(&self.erasure(opener), log, head).await",
             "self.reach.collect(&self.erasure(opener), log, &log.head().await.map_err(rtdb_log::log_error)?).await"),
            ("the collection seam forwards the same log and head",
             "Reclamation::over(storage, KeeperTime::new(log)).with_retirement_opt(self.retirement.as_ref()).collect_confirmed(log, head)",
             "Reclamation::over(storage, KeeperTime::new(log)).with_retirement_opt(self.retirement.as_ref()).collect_confirmed(log, &log.head().await.map_err(rtdb_log::log_error)?)"),
            ("collection gets its database from the log whose head it used",
             "log.check_head(&head.value).map_err(rtdb_log::log_error)?;",
             ""),
            ("collection gets its database from the log whose head it used",
             "LostEnd::checked(log.database(), &head.value)",
             "LostEnd::checked(Uuid::nil(), &head.value)"),
            ("collection gets its database from the log whose head it used",
             "self.collect_after_head(log.database(), lost, Some(head), Some(log)).await",
             "self.collect_after_head(Uuid::nil(), lost, Some(head), Some(log)).await"),
            ("a retry reads the original receipt position", "self.cut_lsn(receipt.basis.position())?",
             "self.cut_lsn(receipt.basis.position() + 1)?"),
            ("an annex only cas reuses the cut epoch and last seal without an event",
             "let annex = encode_with_birth(*epoch, *cut, &bytes, birth, *last_seal);",
             "let annex = encode_with_birth(next.version.0, *cut, &bytes, birth, *last_seal);"),
            ("writes without events go directly to the per-database register",
             "async fn write_head(&self, key: &str, bytes: Bytes, condition: Condition) -> Result<Tag, RegisterError> {\n        self.store.put(key, bytes, condition).await",
             "async fn write_head(&self, key: &str, bytes: Bytes, condition: Condition) -> Result<Tag, RegisterError> {\n        self.store.put(key, bytes, Condition::Absent).await"),
        ):
            self.check_rejected_replacements("restorable-floor", law, original, (replacement,))

    def test_withdrawn_drop_holds_collection_until_readmitted_and_key_settled(self):
        state = "a refused intent preserves its extent and cannot settle without a new admission"
        resume = "resuming a pending drop requires regional key deletion before it settles"
        for law, original, replacement in (
            (state, "record.state = SegmentRetirementState::Withdrawn;",
             "return self.store.delete_tagged(&key, &tag).await.map(|_| ()).map_err(Into::into);"),
            (state, "SegmentRetirementState::Withdrawn => return Err(malformed_retirement()),",
             "SegmentRetirementState::Withdrawn => {}"),
            (state, "if current.state != SegmentRetirementState::Withdrawn {", "if true {"),
            ("a still-needed refusal withdraws only the intent it started",
             "if started {\n                records.withdraw_segment_drop", "if true {\n                records.withdraw_segment_drop"),
            ("the collection frontier stops before an overlapping withdrawn or unexpired copy",
             "SegmentRetirementState::Pending | SegmentRetirementState::Withdrawn => true,",
             "SegmentRetirementState::Pending => true,\n            SegmentRetirementState::Withdrawn => false,"),
            ("the collection receipt is bounded by the settled segment frontier",
             "candidate = candidate.min(segment_collection_frontier(history.collected_before, now, retirements));", ""),
            ("only settled extents can prepare a whole-log disposal receipt",
             "let SegmentRetirementState::Settled(until) = record.state else { return None };",
             "let until = match record.state { SegmentRetirementState::Settled(until) => until,\n"
             "            _ => rtdb_log::WitnessedDeadline::from_micros(i64::MIN) };"),
            (resume, "SegmentRetirementState::Withdrawn => continue,", "SegmentRetirementState::Withdrawn => {}"),
            (resume, "Err(WriteError::Definite(_)) => false,", "Err(WriteError::Definite(_)) => true,"),
            (resume, "if !key_deletion_acknowledged {\n                        log.settle_admitted_segment_drop(segment).await?;\n                    }", ""),
            ("the key-only drop retries deletion at the regional key home",
             "self.segment_keys.delete(&self.db, logkeeper_contract::SegmentId(segment.as_u128())).await.map_err",
             "Ok(()).map_err"),
        ):
            self.check_rejected_replacements("restorable-floor", law, original, (replacement,))

    def test_inherited_rewind_uses_the_reported_floor_and_persisted_proof(self):
        inherited_floor = "return Ok(RestorableFloor::default());\n        }\n        for restore in head.meta.restores() {"
        for law, original, replacement in (
            ("every successful head reports its floor", "restorable_floor: Some(floor),",
             "restorable_floor: if matches!(&floor.evidence, Some(proto::restorable_floor::Evidence::ForkBirth(_))) "
             "{ None } else { Some(floor) },"),
            ("parking cannot raise the annex from inside the inherited prefix", inherited_floor,
             inherited_floor.replace("return Ok(RestorableFloor::default());",
                                     "position = head.meta.birth_edge().unwrap().through.0.saturating_add(1);")),
            ("rewind retirement is strictly below the observed floor", "if position < floor.position || restores.iter()",
             "if position <= floor.position || restores.iter()"),
            ("loss floor reads the signed SucceedsLoss birth for its recorded predecessor",
             "if point.cut.basis.version.0 > basis {", "if false {"),
            ("the birth proof verifies the childs opening at its singleton batch", "if seal.last != genesis.base || seal.previous_last",
             "if seal.last < genesis.base || seal.previous_last"),
            ("restore replay checks cut proof and lineage before applying the fold",
             "|| !matches_basis || !crate::restore_proof::authenticates_restore(proof, scope.database, position.0, scope.cut_time_micros)", ""),
            ("the saved proof and exact marker are checked before exposure",
             "if self.database.fork_history().recorded_restore(retry).await?.as_ref() != Some(&recorded) {", "if false {"),
        ):
            self.check_rejected_replacements("inherited-restore", law, original, (replacement,))

    def test_inherited_rewind_cannot_reset_the_birth_edge_caps_or_erasure_state(self):
        law = "rewind keeps the existing birth edge caps and erasure state"
        composed = "        let mut next = self.clone();\n        let index = next.index_mut();\n        index.lineage.restore(restore)?;"
        capped = "        self.record_restore(restore);\n        self.caps.push(ForkCap { at, position, system_time: cap });"
        self.check_rejected_replacements(
            "inherited-restore", law, composed,
            (composed.replace("self.clone();", "self.clone();\n        next.index_mut().erasure = Default::default();"),
             composed.replace("self.clone()", "DbHead::genesis(self.index.cut.basis.database_id())")),
        )
        self.check_rejected_replacements(
            "inherited-restore", law, capped,
            ("        self.edge = None;\n" + capped,
             capped.replace("self.caps.push(ForkCap { at, position, system_time: cap });",
                            "self.caps = vec![ForkCap { at, position, system_time: cap }];")),
        )

    def test_frame_reads_check_the_signed_opening_and_do_not_reseal(self):
        for law, original, replacement in (
            ("readback checks the signed opening before decrypting",
             "if commitment::verify_opening(segment, at, record, batch).is_err() { return Err(fault().await); }", ""),
            ("the decrypted salt and payload must recompute the commitment",
             "header.digest() != payload.digest() || header.commitment(&payload.leaf())? != *commit", "false"),
            ("the production open reads a fresh key and verifies the payload",
             "let keys = match self.keys.fresh(&name, seal).await {",
             "let keys = match self.keys.lease(&name, seal).await.map(|(keys, _)| keys) {"),
            ("the production open reads a fresh key and verifies the payload",
             "RecordPayload::open(&keys, &name, bytes, header, commit)",
             "let Some(payload) = RecordPayload::open(&keys, &name, bytes, header, commit)? else { return Ok(None); };\n"
             "        let _ = self.seal(address, &payload).await?;\n        Ok(Some(payload))"),
            ("the staged filter and birth record seal under the same leaf and carry the same salt",
             "RecordPayload::with_salt(&opening.salt, plain)", "RecordPayload::new(plain)?"),
            ("the staged filter and birth record seal under the same leaf and carry the same salt",
             "let sealed = payload.seal(&assigned, seal, &name)?;", "let sealed = self.seal(address, &payload).await?;"),
            ("segment puncture takes each original record with its batch",
             'self.database.db_log.puncture_frame(at, &record, segment, current_batch).await?;', ""),
            ("the patch encodes the redacted batch and hashes only its page bytes",
             "encode_padded_page(schema.as_ref(), &redaction.batch, metadata_length, body_length)?",
             "encode_padded_page(schema.as_ref(), &batch, metadata_length, body_length)?"),
        ):
            self.check_rejected_replacements("frame-commitment", law, original, (replacement,))

    def test_fork_genesis_rejects_an_opening_from_another_filter_or_salt(self):
        self.check_rejected_replacements(
            "frame-commitment", "genesis requires the signed filter opening",
            "(Some(digest), Some(opening)) => opening.verifies(digest)?,",
            ("(Some(_), Some(_)) => true,",),
        )
        self.check_rejected_replacements(
            "frame-commitment", "the decrypted fork filter must open the header commitment",
            "opening.salt == fork_salt()",
            ("true",),
        )

    def test_public_fork_birth_does_not_append_the_selection(self):
        self.check_rejected_replacements(
            "frame-commitment", "a fork header appends only the filter digest",
            "bytes.extend(birth.canonical_bytes());",
            ("bytes.extend(birth.canonical_bytes());\n"
             "        if let Some(filter) = &birth.filter { bytes.extend(filter.split_bytes()?); }",),
        )

    def test_restored_puncture_exemption_requires_decoded_record_kind(self):
        decoded_check = (
            "if opening.header.restore_digest().is_some() {\n"
            "            let commit = opening.commitment()?;\n"
            "            match self.open_payload(at, opening, &commit, sealed).await {\n"
            "                Ok(None) => return Ok(()),\n"
            "                Ok(Some((_, OpenedBody::Sections(sections), _)))\n"
            "                    if sections.section(<rtdb_history::lineage::Restored as Schema>::NAME).is_some() => return Ok(()),\n"
            "                Ok(Some(_)) => {}\n"
            "                Err(error) if error.category() == AnomalyCategory::Unavailable => return Err(error),\n"
            "                Err(_) => {}\n"
            "            }\n"
            "        }"
        )
        self.check_rejected_replacements(
            "frame-commitment", "puncture names the unit at the frame's address",
            decoded_check,
            (
                "if opening.header.restore_digest().is_some() {\n            return Ok(());\n        }",
                decoded_check.replace(
                    "Ok(Some((_, OpenedBody::Sections(sections), _)))\n"
                    "                    if sections.section(<rtdb_history::lineage::Restored as Schema>::NAME).is_some() => return Ok(()),",
                    "Ok(Some(_)) => return Ok(()),",
                ),
            ),
        )
        self.check_rejected_replacements(
            "frame-commitment", "puncture checks the original frame then punctures its ciphertext",
            "protection.puncture(at, &frame.opening, frame.ciphertext).await?;",
            (
                "if frame.opening.header.restore_digest().is_some() { return Ok(()); }\n"
                "        protection.puncture(at, &frame.opening, frame.ciphertext).await?;",
            ),
        )
        self.check_rejected_replacements(
            "frame-commitment", "puncture checks the original frame then punctures its ciphertext",
            "Err(error @ SegmentLogError::Equivocated { .. }) => Some(error),",
            ("Err(error @ SegmentLogError::Equivocated { .. }) => return Err(segment_log_error(error)),",),
        )
        self.check_rejected_replacements(
            "frame-commitment", "segment puncture verifies the covering root at the keeper checkpoint and starts at the segment genesis base",
            "if root.root_publish.through.0 < through.0 {",
            ("if false {",),
        )
        self.check_rejected_replacements(
            "frame-commitment", "segment puncture verifies the covering root at the keeper checkpoint and starts at the segment genesis base",
            "let mut next = segment.genesis.base;",
            ("let mut next = Lsn(segment.genesis.base.0.saturating_sub(1));",),
        )
        self.check_rejected_replacements(
            "frame-commitment", "segment puncture takes each original record with its batch",
            "if !is_restore {",
            ("if !is_restore && record.bytes.is_empty() {",),
        )

    def test_fork_filter_opening_requires_the_original_signed_birth_and_current_authority(self):
        for law, original, replacement in (
            ("the birth digest and leaf share the record salt", "fork_filter_digest(&fork_filter_salt(self.salt()), filter)",
             "fork_filter_digest(&[0; 32], filter)"),
            ("the birth digest and leaf share the record salt", "fork_filter_digest(&fork_filter_salt(self.salt()), filter)",
             "fork_filter_digest(self.salt(), filter)"),
            ("filter opening selects the ciphertext of the original signed position",
             "if frame.opening != birth.frame.opening || record.plain_commit != birth.frame.opening.commitment()? {",
             "if false {"),
            ("the feed grant must cover the childs birth key and database",
             "if !capability.rights_on(target, self.wall.now())?.contains(Right::Read) {", "if false {"),
            ("a filter opening revalidates its authorized pool before delivery",
             "if self.fork_filter_pool(&request.child_database_id, id).await? != pool {", "if false {"),
            ("custody checks the signed birth before opening its filter digest",
             "if !opening.verifies(digest).map_err(|_| SealRefused::Malformed)? {", "if false {"),
            ("the split receipt copies the ordered child digests and explicit source",
             "database_id: wire(source.database),\n            position: source.cut.position,\n            time_micros: source.cut.time_micros,",
             "database_id: wire(source.database),\n            position: 0,\n            time_micros: source.cut.time_micros,"),
            ("the pool feed roundtrips the ordered split digests",
             "filter_digest: Bytes::copy_from_slice(digest),", "filter_digest: Bytes::new(),"),
            ("fork filter enforces sorted disjoint non-adjacent entries and canonical bytes",
             "if pair[0] >= pair[1] {", "if pair[0] > pair[1] {"),
            ("cell admission bounds the entry count",
             "if filter.entries().len() > MAX_FORK_FILTER_ENTRIES {", "if false {"),
            ("hosted fork filter decode bounds the entry count before allocating",
             "if request.filter.len() > rtdb_history::fork_filter::MAX_FORK_FILTER_ENTRIES {", "if false {"),
            ("fork preparation requires cell range admission",
             "rtdb_history::fork_filter::admit_fork_filter(filter)?;", ""),
            ("fork request and receipt validation bind filter entries to the birth filter digest",
             "request.filter.len() <= rtdb_history::fork_filter::MAX_FORK_FILTER_ENTRIES", "true"),
            ("fork request and receipt validation bind filter entries to the birth filter digest",
             "point.filter.is_some() != !request.filter.is_empty()", "false"),
        ):
            self.check_rejected_replacements("fork-filter-opening", law, original, (replacement,))

    def test_keyless_openings_carry_domain_separated_sub_salts(self):
        restore = "restore openings hash a domain-separated sub-salt, never the record salt"
        payload = "keyless payload openings carry the derived sub-salt, never the record salt"
        staged = "a staged fork filter opens under its derived sub-salt"
        filter_domain = "the filter commitment uses the record salt and canonical filter bytes"
        for law, original, replacement in (
            (payload, "restore_open_salt(self.salt())\n", "*self.salt()\n"),
            (payload, "let salt = self.restore_open_salt();", "let salt = *self.salt();"),
            (payload, "fork_filter_salt(self.salt())\n", "*self.salt()\n"),
            (staged, "salt: fork_filter_salt(&staged.salt)", "salt: staged.salt"),
            (restore, 'hash(b"rtdb/restore-open-salt/v1\\0", &[record_salt])',
             'hash(b"rtdb/fork-filter-salt/v1\\0", &[record_salt])'),
            (restore, 'Ok(hash(b"rtdb/restore-open/v1\\0", &[salt_r,', 'Ok(hash(b"rtdb/fork-filter/v3\\0", &[salt_r,'),
            (filter_domain, 'hash(b"rtdb/fork-filter-salt/v1\\0", &[record_salt])',
             'hash(b"rtdb/restore-open-salt/v1\\0", &[record_salt])'),
            (filter_domain, 'Ok(hash(b"rtdb/fork-filter/v3\\0", &[salt_f,', 'Ok(hash(b"rtdb/restore-open/v1\\0", &[salt_f,'),
            (filter_domain, 'Ok(hash(b"rtdb/fork-filter/v3\\0", &[salt_f,', 'Ok(hash(b"rtdb/fork-filter/v1\\0", &[salt_f,'),
        ):
            self.check_rejected_replacements("frame-commitment", law, original, (replacement,))

    def test_restored_records_open_canonically_and_are_never_punctured(self):
        closed = "the canonical restore encoding is closed: valid fields only, no trailing bytes"
        for law, original, replacement in (
            (closed, "        if !cursor.is_empty() {\n            return Err(malformed());\n        }\n", ""),
            (closed, "        if !fields.valid() {\n            return Err(malformed());\n        }\n        Ok(fields)",
             "        Ok(fields)"),
            ("the restore digest of a plaintext decodes it canonically first",
             "    let fields = RestoredControlFields::decode_canonical(plaintext)?;\n    restore_digest(salt_r, &fields)",
             '    Ok(hash(b"rtdb/restore-open/v1\\0", &[salt_r, plaintext]))'),
            ("a restore opening parses canonically and verifies only an untimed continuing header's digest",
             "Ok(header.restore_digest() == Some(self.digest()?))", "Ok(header.restore_digest().is_some())"),
            ("a keyless restore opening matches its signed fields and the committed header digest",
             "if parsed.fields != expected_fields {", "if false {"),
            ("log entry metadata must match the opened record",
             "return Ok(next.restore_digest == Some(restore_digest(&fields)?));", "return Ok(next.restore_digest.is_some());"),
            ("the read adapter releases only plaintext that agrees with the header",
             "|fields| payload.restore_digest(fields),", "|_| Ok([0; 32]),"),
            ("segment puncture takes each original record with its batch",
             "if !is_restore {", "if true {"),
            ("segment puncture takes each original record with its batch",
             "self.database.db_log.decode(at, &opened)?.sections\n                        .section(<rtdb_history::lineage::Restored as Schema>::NAME).is_some()", "false"),
            ("puncture names the unit at the frame's address",
             "Ok(Some((_, OpenedBody::Sections(sections), _)))\n                    if sections.section(<rtdb_history::lineage::Restored as Schema>::NAME).is_some() => return Ok(()),", ""),
            ("puncture names the unit at the frame's address", "Ok(Some(_)) => {}", "Ok(Some(_)) => return Ok(()),"),
            ("restored control fields bind the shared restore cap time",
             "rtdb_history::lineage::restore::restore_cap_time_micros(restored.cap, restored.scope_change.as_ref())", "Some(restored.cap)"),
            ("one restore cap time function", "(cap_micros != i64::MIN).then_some(cap_micros)", "Some(cap_micros)"),
        ):
            self.check_rejected_replacements("frame-commitment", law, original, (replacement,))

    def test_logkeeper_keeps_commits_at_their_positions_across_trim(self):
        if self.logkeeper_root is None:
            self.skipTest("use --logkeeper-root to check the pinned Logkeeper source")
        for law, original, replacement in (
            ("trim moves the original commitment before advancing the base",
             "self.trimmed_commits.push(record.plain_commit);", "self.trimmed_commits.push([0; 32]);"),
            ("trimmed and held commitments resolve at their original positions",
             "at.0.checked_sub(self.genesis.base.0)?", "at.0.checked_sub(self.base.0)?"),
            ("the signed leaf hashes the position and commitment",
             "hash.update(at.0.to_be_bytes());", ""),
            ("keyhome punctures the derivation cover", "keyring.cover.puncture(gone);", ""),
        ):
            self.check_rejected_replacements(
                "logkeeper-frame-commitment", law, original, (replacement,),
                source_root=self.logkeeper_root, manifest=LOGKEEPER_FRAME_COMMITMENT,
            )

    def test_split_children_require_their_reserved_fork_at_the_exact_cut(self):
        for law, original, replacement in (
            ("each split child has an eligible completed fork reservation",
             "rtdb_log::checked_head(&child_log, &head.value)?;", ""),
            ("each split child has an eligible completed fork reservation",
             "if matches!(&head.value, Head::End { cause, .. } if !matches!(cause, EndCause::Moved { .. })) {",
             "if false {"),
            ("a split without an explicit source requires at least two children",
             "let min_children = if self.split_source.is_some() { 1 } else { 2 };", "let min_children = 1;"),
            ("each split binds every child's fork lineage and signed birth to the selected source and filter",
             "rtdb_unit_store::crypt::lineage::child_birth(buffers.object_store().as_ref(), source_db.0, child.0).await?,",
             "rtdb_unit_store::crypt::lineage::child_birth(buffers.object_store().as_ref(), db.0, child.0).await?,"),
            ("each split binds every child's fork lineage and signed birth to the selected source and filter",
             "point.cut.basis.database.0 != source_db.0.into_bytes() || birth.child().0 != child.0.into_bytes()",
             "birth.child().0 != child.0.into_bytes()"),
            ("each split binds every child's fork lineage and signed birth to the selected source and filter",
             "point.cut.basis.version.0 != source_cut.position || point.time_micros() != source_cut.time_micros",
             "point.cut.basis.version.0 != source_cut.position"),
            ("each split binds every child's fork lineage and signed birth to the selected source and filter",
             "if point.filter.map(|digest| digest.0) != Some(*filter_digest) {", "if false {"),
            ("the filtered birth names both the parent and the child",
             "self.parent == parent && birth.owner == child", "self.parent == parent"),
        ):
            self.check_rejected_replacements("terminal-split", law, original, (replacement,))

    def test_split_disposal_and_replay_bind_the_ordered_decision_and_its_evidence(self):
        self.check_rejected_replacements(
            "terminal-disposal", "the register drop agrees on the memo identity and expected position",
            "successors.len() == children.len() && successors.iter().zip(children)",
            ("successors.iter().zip(children)",
             "successors.len() == children.len() && successors.iter().zip(children.iter().rev())"),
        )
        self.check_rejected_replacements(
            "terminal-disposal", "the register drop agrees on the memo identity and expected position",
            "held_digest == asked_digest", ("true",),
        )
        for law, original, replacement in (
            ("a split receipt preserves the asked cause and verifies its parent Exact seal",
             "sealed.cause != asked.cause.as_ref().map(proto::terminal_sealed::Cause::from)", "false"),
            ("a dropped terminal database replays through its retained decision",
             "read: LifecycleRead::ReplayTerminal { db },",
             "read: LifecycleRead::Head { db },"),
        ):
            self.check_rejected_replacements("terminal-split", law, original, (replacement,))

    def test_feed_rejects_a_page_from_another_head(self):
        read = "change_page(self.change_source_with(&head, storage), request, scope).await"
        self.check_rejected_replacements(
            "change-feed", "the Multi feed reads each page on its selected head",
            read, (read.replace("&head", "&other_head"),),
        )

    def test_embedded_feed_keeps_bounded_event_slots_through_purge(self):
        law = "the embedded feed bounds each event and resumes at its original ordinal"
        for original, replacement in (
            ("entry.feed.iter().enumerate().skip(skip)", "entry.feed.iter().skip(skip).enumerate()"),
            ("event_count >= event_limit", "event_count > event_limit"),
            ("bytes.saturating_add(charge) > byte_limit", "bytes > byte_limit"),
        ):
            self.check_rejected_replacements("change-feed", law, original, (replacement,))
        self.check_rejected_replacements(
            "change-feed", "embedded purge masks each event slot in place",
            "StoredChange::mask(&mut feed.change, units);", ("entry.feed.clear();",),
        )

    def test_embedded_cursor_acknowledgement_keeps_its_deadline(self):
        law = "embedded cursor acknowledgements move the existing pin without renewing it"
        for original, replacement in (
            ("if !cursor.covers(pin.cursor)", "if false"),
            ("after: Some(cursor.version().0), ..held", "after: Some(cursor.version().0), expires: time, ..held"),
        ):
            self.check_rejected_replacements("change-feed", law, original, (replacement,))
        self.check_rejected_replacements(
            "change-feed", "the embedded held feed warns from witnessed time",
            "self.retention.witnessed_time() >= pin.window.warn_at", ("self.cut().system_time >= pin.window.warn_at",),
        )

    def test_change_receipts_name_the_page_database_and_event_commit(self):
        self.check_rejected_replacements(
            "change-feed", "a hosted change receipt agrees with its page database and event commit",
            "cut.database_id != *database || cut.position != group.at",
            ("cut.position != group.at", "cut.database_id != *database"),
        )

    def test_adapter_erase_stays_under_the_selected_writer_through_the_pass_port(self):
        for law, original, replacement in (
            ("the adapter routes erasure under the selected writer lock",
             "self.serve(async {\n            cancellation.run_until_cancelled(self.handle.adapter_submit(",
             "(async {\n            cancellation.run_until_cancelled(self.handle.adapter_submit("),
            ("the adapter answers erase status under the selected writer lock",
             "self.serve(async {\n            let head = self.current_head().await?;\n            let current = head.cut();",
             "(async {\n            let head = self.current_head().await?;\n            let current = head.cut();"),
            ("the writer decides a typed submit under its bound epoch, or under its grant's epoch, expiry and erase rights",
             "Self::Typed { epoch, grant: None, .. } => TransactionOrder::Bound { epoch: *epoch },",
             "Self::Typed { grant: None, .. } => TransactionOrder::Local,"),
            ("the writer decides a typed submit under its bound epoch, or under its grant's epoch, expiry and erase rights",
             "self.write_view().require_adapter_epoch(epoch)?;",
             "let _ = epoch;"),
            ("the writer decides a typed submit under its bound epoch, or under its grant's epoch, expiry and erase rights",
             "TransactionOrder::Granted { epoch: *epoch, expiry: grant.expiry, erases: grant.erases }",
             "TransactionOrder::Bound { epoch: *epoch }"),
            ("every queued write's order is checked before its decision, and a write whose order fails takes no position",
             "Ok(()) => ordered.push(work),\n            Err(error) => joined.fail(work, error),",
             "Ok(()) | Err(_) => ordered.push(work),"),
            ("every queued write's order is checked before its decision, and a write whose order fails takes no position",
             "for (work, decision) in ordered.into_iter().zip(decisions)",
             "for (work, decision) in queued.into_iter().zip(decisions)"),
            ("the actor orders typed submits, erases included, in its write queue behind every write before them",
             "self.order(request, claims, |reply| Origin::Typed { epoch, grant, seal, reply }).await",
             "self.order(request, claims, |reply| Origin::Typed { epoch: 0, grant, seal, reply }).await"),
            ("the actor orders typed submits, erases included, in its write queue behind every write before them",
             ".open_adapter_witnesses(Uuid::from_bytes(self.database_id), self.tokens.as_ref()).await;",
             ";"),
            ("the actor orders typed submits, erases included, in its write queue behind every write before them",
             "self.input\n            .send(Submission::Write(work))",
             "self.control\n            .send(Submission::Write(work))"),
        ):
            self.check_rejected_replacements("adapter-erase", law, original, (replacement,))

    def test_adapter_erase_cannot_bypass_lifecycle_admission(self):
        self.check_rejected_replacements(
            "view-cache", "adapter erase requires the lifecycle role before calling it",
            "let state = self.lifecycle()", ("let state = self.attachment()",),
        )
        self.check_rejected_replacements(
            "view-cache", "a typed erase is submitted only through an attachment with the lifecycle role",
            "the catalog attachment.\nimpl WriteCall {",
            ("the catalog attachment.\nimpl ReadCall {",),
        )
        self.check_rejected_replacements(
            "seal-evidence", "erase records carry the writer seal type",
            "  repeated bytes erasures = 7;", ("",),
        )
        self.check_rejected_replacements(
            "seal-evidence", "erase records carry the writer seal type",
            "  // An Exact seal always inlines the segment genesis.\n  SealEvidence sealed = 4;",
            ("  // An Exact seal always inlines the segment genesis.\n",),
        )
        self.check_rejected_replacements(
            "view-cache", "only a catalog write call can obtain the required lifecycle port",
            "impl WriteCall {\n    /// The adapter's lifecycle verbs: only a catalog write call obtains them.\n    fn lifecycle",
            ("impl ReadCall {\n    /// The adapter's lifecycle verbs: only a catalog write call obtains them.\n    fn lifecycle",),
        )
        self.check_rejected_replacements(
            "view-cache", "the database crate constructs the adapter lifecycle port, and the underlying lifecycle verbs stay private",
            "pub struct AdapterLifecyclePort<'a>(&'a PlacedDatabase);",
            ("pub struct AdapterLifecyclePort<'a>(pub &'a PlacedDatabase);",),
        )
        self.check_rejected_replacements(
            "view-cache", "the database crate constructs the adapter lifecycle port, and the underlying lifecycle verbs stay private",
            "    async fn erase_status(&self,",
            ("    pub async fn erase_status(&self,",),
        )

    def test_statement_result_delivery_cannot_switch_query_cursors(self):
        grant = "let grant = self.0.delivery_grant();"
        self.check_rejected_replacements(
            "view-cache", "the statement result cursor obtains the transport grant from its query cursor",
            grant, (grant.replace("self.0", "other_cursor"),),
        )

    def test_change_feed_delivery_cannot_switch_plaintext_contexts(self):
        used = "let page = context.0.reading(self.0.placed.changes_with_storage(request, &storage, scope, cancellation)).await?;"
        self.check_rejected_replacements(
            "change-feed", "feed reading and delivery share the same plaintext context",
            used, (used.replace("context.0.reading", "other_context.0.reading"),),
        )

    def test_change_feed_cannot_drop_post_read_authority_and_attachment_check(self):
        law = "the change feed re-checks the reader's authority and attachment after the ordered read, before delivery"
        self.check_rejected_replacements(
            "change-feed", law,
            "self.check_delivery_after_read(snapshot).await?;",
            ("",),
        )
        self.check_rejected_replacements(
            "change-feed", law,
            "ports.principal.revalidate(ports.node.now()).await?;",
            ("",),
        )
        self.check_rejected_replacements(
            "change-feed", law,
            "ports.principal.revalidate(ports.node.now()).await?;\n        self.check_still_attached()",
            ("ports.principal.revalidate(ports.node.now()).await?;\n        Ok(())",),
        )
        self.check_rejected_replacements(
            "change-feed", law,
            "capability.check(WallTime::from_micros(node.now().0))?;",
            ("",),
        )

    def test_rtdb_v1_change_feed_cannot_drop_post_read_attachment_and_delivery_check(self):
        law = "rtdb.v1 re-checks attachment and delivery before emitting change-feed frames"
        self.check_rejected_replacements(
            "change-feed", law,
            "let (page, context) = admitted.changes(change, call.memory()).await.map_err(rtdb_wire::grpc::anomaly)?;\n            self.check_attachment(&call, &database)?;",
            ("let (page, context) = admitted.changes(change, call.memory()).await.map_err(rtdb_wire::grpc::anomaly)?;",),
        )
        self.check_rejected_replacements(
            "change-feed", law,
            "service.check_query_delivery(&call, &database, page.through, page.key_generation).await?;\n            service.check_attachment(&call, &database)?;\n            call.handoff(initial, cutoff.clone()).map_err(status::map_status)?;\n            yield schema_frame;",
            ("call.handoff(initial, cutoff.clone()).map_err(status::map_status)?;\n            yield schema_frame;",),
        )

    def test_rtdb_v1_query_cannot_open_its_view_inside_the_response_stream(self):
        self.check_rejected_replacements(
            "view-cache", "an rtdb.v1 query finishes opening its first batch before constructing the response stream",
            "let (opened, first) = self.open_first_batch(&call, request).await?;",
            ("let (opened, first) = (todo!(), todo!());",),
        )
        self.check_forbidden_replacements(
            "view-cache", "an rtdb.v1 query reopens the view inside the response stream",
            "let stream: Output<proto::QueryFrame> = Box::pin(async_stream::try_stream! {\n",
            ("let stream: Output<proto::QueryFrame> = Box::pin(async_stream::try_stream! {\n            let _reopened = service.open_first_batch(&call, proto::QueryRequest::default()).await?;\n",),
        )

    def test_adapter_change_feed_cannot_drop_post_snapshot_authority_check(self):
        law = "the adapter change feed re-checks scope and reader authority after the snapshot, before delivery"
        self.check_rejected_replacements(
            "change-feed", law,
            "self.bound_scope_after_snapshot(snapshot).await",
            ("Ok(())",),
        )
        self.check_rejected_replacements(
            "change-feed", law,
            "let lapsed = interests_lapsed(request.interests, Some(snapshot)).await;\n"
            "        if !lapsed.is_empty() { return Ok(FeedPage::Lapsed(lapsed)); }\n"
            "        if !invalid.is_empty() { return Ok(FeedPage::Lapsed(invalid)); }\n"
            "        page.map(|page| FeedPage::Read(page, advances))",
            ("page.map(|page| FeedPage::Read(page, advances))",),
        )
        self.check_rejected_replacements(
            "change-feed", law,
            "lapsed.push((id, reason));",
            ("",),
        )
        self.check_rejected_replacements(
            "change-feed", law,
            "capability.check(now).map_err(|error| refusal_of(&error))?;",
            ("",),
        )
        self.check_rejected_replacements(
            "change-feed", law,
            "self.principal\n            .revalidate(rtdb_value::timestamp::Timestamp(now.as_micros()))\n            .await\n            .map_err(|error| refusal_of(&error))?;",
            ("",),
        )

    def test_change_feed_snapshot_and_delta_mask_erased_events_before_range_filtering(self):
        snap_law = "the change-feed snapshot applies erase masking before range filtering"
        self.check_rejected_replacements(
            "change-feed", snap_law,
            "rtdb_fold_persisted::read::check_erasure_pending(head, cut, &table_list).await?;",
            ("",),
        )
        self.check_rejected_replacements(
            "change-feed", snap_law,
            "        .filter(|event| !erased(event) && !erased_from.covers(event))\n        .filter(|event| event.system_from <= at)",
            (
                "        .filter(|event| event.system_from <= at)",
                "        .filter(|event| event.system_from <= at)\n        .filter(|event| !erased(event) && !erased_from.covers(event))",
            ),
        )
        self.check_rejected_replacements(
            "change-feed", snap_law,
            "let counts = |events: &[StoredEvent]| self.visible(table, events).is_some();",
            ("let counts = |_: &[StoredEvent]| true;",),
        )

        delta_law = "the change-feed delta projection applies erase masking before range filtering"
        delta_block = (
            "    let mut admission = admit(basis, effect);\n"
            "    if matches!(touch, Touch::Erase(_)) {\n"
            "        admission.latest_erasure = None;\n"
            "    }\n"
            "    if admission\n"
            "        .latest_erasure\n"
            "        .is_some_and(|erasure| erasure <= basis.seen && at < erasure)\n"
            "    {\n"
            "        return GroupAdmission {\n"
            "            visible: false,\n"
            "            withheld: false,\n"
            "            latest_erasure: admission.latest_erasure,\n"
            "        };\n"
            "    }\n"
            "    if !selection.selects(touch) {\n"
            "        return GroupAdmission {\n"
            "            visible: false,\n"
            "            withheld: false,\n"
            "            latest_erasure: None,\n"
            "        };\n"
            "    }"
        )
        delta_swapped = (
            "    if !selection.selects(touch) {\n"
            "        return GroupAdmission {\n"
            "            visible: false,\n"
            "            withheld: false,\n"
            "            latest_erasure: None,\n"
            "        };\n"
            "    }\n"
            "    let mut admission = admit(basis, effect);\n"
            "    if matches!(touch, Touch::Erase(_)) {\n"
            "        admission.latest_erasure = None;\n"
            "    }\n"
            "    if admission\n"
            "        .latest_erasure\n"
            "        .is_some_and(|erasure| erasure <= basis.seen && at < erasure)\n"
            "    {\n"
            "        return GroupAdmission {\n"
            "            visible: false,\n"
            "            withheld: false,\n"
            "            latest_erasure: admission.latest_erasure,\n"
            "        };\n"
            "    }"
        )
        delta_dropped = (
            "    let mut admission = admit(basis, effect);\n"
            "    if matches!(touch, Touch::Erase(_)) {\n"
            "        admission.latest_erasure = None;\n"
            "    }\n"
            "    if !selection.selects(touch) {\n"
            "        return GroupAdmission {\n"
            "            visible: false,\n"
            "            withheld: false,\n"
            "            latest_erasure: None,\n"
            "        };\n"
            "    }"
        )
        self.check_rejected_replacements(
            "change-feed", delta_law, delta_block, (delta_swapped, delta_dropped),
        )

    def test_writable_attachment_cannot_omit_its_writer_role(self):
        accessor = "pub fn write(&self) -> WritePort<'_> { WritePort(self) }"
        self.check_rejected_replacements(
            "view-cache", "the attachment provides a concrete write port",
            accessor, ("",),
        )

    def test_replica_delivery_has_no_default(self):
        required = (
            "async fn check_read_delivery(\n"
            "        &self, generation: Option<u64>, cancellation: &CancellationToken,\n"
            "    ) -> Result<()>;"
        )
        self.check_rejected_replacements(
            "view-cache", "exact replica reads require an explicit delivery check",
            required, (required.removesuffix(";") + " { Ok(()) }",),
            control_id="view-cache/replica-delivery-has-no-default",
        )

    def test_replica_delivery_must_use_the_query_port(self):
        self.check_rejected_replacements(
            "view-cache", "the replica attachment forwards delivery to the placed database",
            "self.placed().check_read_delivery(generation, cancellation).await", ("Ok(())",),
            control_id="view-cache/replica-delivery-forwards-to-query-port",
        )

    def test_read_delivery_enters_writer_gate_before_releasing_plaintext(self):
        self.check_rejected_replacements(
            "view-cache", "read delivery enters the writer gate before releasing guarded plaintext",
            "let admitted = self.enter()?;", ("let admitted = None;",),
        )

    def test_retained_replay_rejects_decoding_past_the_selected_end(self):
        bounded = "let mut records = self.records(from..=end);"
        self.check_rejected_replacements(
            "multi-replay", "open bounds each retained frame by the selected end before decoding it",
            bounded, (bounded.replace("..=end", "..=Lsn(u64::MAX)"),),
        )
        ordered = "if !replay_order::admits_page_position(current.floor.0, current.head.0, end.0, expected.0, at.0) {"
        self.check_rejected_replacements(
            "multi-replay", "the shared scan validates each position against its page and selected end",
            ordered, ("if false {",),
        )

    def test_record_scan_carries_the_admitted_next_position_and_preserves_unread_results(self):
        cursor = "replay_order::PageProgress::Fetch(from) => Some(Lsn(from)),"
        for shell, law, original, replacement in (
            ("multi-replay", "the shared scan validates each position against its page and selected end",
             cursor, cursor.replace("Lsn(from)", "Lsn(from + 1)")),
            ("multi-replay", "the continued replay checks the overlap and handles trim before applying a suffix",
             "match replay_order::after_trim(unread.0, verify.map(|at| at.0), end.0, floor.0) {",
             "match replay_order::TrimProgress::RetainPrefix {"),
            ("multi-replay", "resuming rechecks the applied record before extending the prefix",
             "if let Some(at) = verify.take() {", "if let None = verify.take() {"),
            ("suspension", "the scan rejects pruned records and gaps and returns the first matching position",
             "let (at, bytes) = record.map_err(FindTxError::Scan)?;", "let Ok((at, bytes)) = record else { break };"),
        ):
            self.check_rejected_replacements(shell, law, original, (replacement,))

    def test_mirror_rejects_ignoring_either_source_of_drift(self):
        journal = "!live.agrees_through(mirrored.committed_head)?"
        ledger = "!mirrored.ledgers_unchanged().await?"
        self.check_rejected_replacements(
            "view-cache", "a mirrored head takes the confirmed path if the journal cannot agree through it",
            f"if {journal} || {ledger} {{", (f"if {journal} {{", f"if {ledger} {{"),
        )

    def test_exact_mirror_rejects_stale_ledger_evidence(self):
        self.check_rejected_replacements(
            "view-cache", "mirror admission rejects an advanced captured ledger",
            "return Ok(!marks.marked_past(&self.mark).await?);", ("return Ok(true);",),
        )
        self.check_rejected_replacements(
            "view-cache", "the mirror checks every captured ledger against its live masking mark",
            "let mark = self.read(Uuid::from_bytes(*db)).await?;",
            ("let mark = self.leased(Uuid::from_bytes(*db)).await?;",
             "let mark = MaskingMark { erase: *newest };"),
        )

    def test_residence_rejects_sealing_outside_the_discovered_lineage(self):
        confinement = "units: self.units.clone().confined_to(rtdb_keys::names::LineageId(founder.into_bytes())),"
        self.check_rejected_replacements(
            "view-cache", "the domain opens a residence under its discovered fork family",
            confinement, (confinement.replace("founder", "db_id"),),
        )

    def test_residence_rejects_a_buffer_pool_over_another_store(self):
        pool = "let buffers = Arc::new(rtdb_unit_store::cache::BufferPool::with_budget(Arc::clone(&store), Arc::clone(&options.buffer_budget)));"
        self.check_rejected_replacements(
            "view-cache", "the residence makes its buffer pool from its confined unit store",
            pool, (pool.replace("Arc::clone(&store)", "Arc::clone(&options.domain_objects)"),),
        )

    def test_adapter_retry_cannot_ignore_a_recorded_frame(self):
        law = "a recorded retry denies a frame and needs a clear scan from its stored attempt"
        expired = "judge_step::ReceiptStep::KeyExpired => return Err(Refusal::KeyExpired),"
        self.check_rejected_replacements(
            "adapter-erase", law, expired, ("judge_step::ReceiptStep::KeyExpired => {}",),
        )
        redacted = "judge_step::ReceiptState::Redacted { position: position.0 }"
        self.check_rejected_replacements(
            "adapter-erase", law, redacted, ("judge_step::ReceiptState::Absent",),
        )
        self.check_rejected_replacements(
            "adapter-erase", "the receipt-missing path checks the retry and records the attempt before transacting",
            "retry_key: submit.retry_key.clone(),\n            fingerprint,\n            outcome,",
            ("retry_key: Vec::new(),\n            fingerprint,\n            outcome,",),
        )

    def test_fold_meta_witness_expires_pins_at_the_new_bound(self):
        body = (
            "    fn witness(&mut self, lo: Timestamp) {\n"
            "        self.witness.witness(lo);\n"
            "        self.retention.expire_pins(self.witness.0);\n"
            "    }"
        )
        self.check_rejected_replacements(
            "fold-meta", "Witnessed expires pins at the newly folded lower bound",
            body, (body.replace(
                "        self.witness.witness(lo);\n"
                "        self.retention.expire_pins(self.witness.0);",
                "        self.retention.expire_pins(self.witness.0);\n"
                "        self.witness.witness(lo);",
            ),),
        )
        witnessed = "Arc::make_mut(&mut next.index).witness(lo);"
        self.check_rejected_replacements(
            "fold-meta", "a control frame's witness folds into a clone of the head",
            witnessed, ("Arc::make_mut(&mut next.index).witness.witness(lo);",),
        )

    def test_an_absent_placement_map_writes_no_snapshot(self):
        shell = "shard-placement"
        own = "an image records no placement snapshot of an absent placement map and restores a missing one absent"
        for original, replacement in (
            ("    fn is_absent(&self) -> bool { ShardPlacement::is_absent(self) }", "    fn is_absent(&self) -> bool { false }"),
            ("    fn absent() -> Option<Self> { Some(Self::default()) }", "    fn absent() -> Option<Self> { None }"),
        ):
            self.check_rejected_replacements(shell, own, original, (replacement,))
        generic = ("a register at its absent state writes no snapshot, a missing snapshot restores it absent, "
                   "and a recorded absent state is refused")
        for original, replacement in (
            ("$(if !self.$field.is_absent() { sections.push(self.$field.snapshot(context)?); })+",
             "$(sections.push(self.$field.snapshot(context)?);)+"),
            ("    if register.is_absent() {\n        return Err(", "    if false {\n        return Err("),
            ("        return R::absent().ok_or_else(", "        return None.ok_or_else("),
        ):
            self.check_rejected_replacements(shell, generic, original, (replacement,))

    def test_a_shard_record_folds_only_into_the_placement_register(self):
        self.check_rejected_replacements(
            "shard-placement", "a database head folds a SHARD-v1 record into its placement register only, leaving its cut",
            "        next.rest.2 = self.rest.2.fold_record(record, version)?;\n        Ok(next)",
            ("        next.rest.2 = self.rest.2.fold_record(record, version)?;\n"
             "        Arc::make_mut(&mut next.index).cut.basis = Cut::new(self.index.cut.basis.database_id(), version);\n        Ok(next)",),
        )
        self.check_rejected_replacements(
            "shard-records", "the placement register folds Prepare, Stream and Mark beside Place and every other shard record folds nothing there",
            "ShardRecord::Stream { shard, database } => next.stream(*shard, database.into_bytes(), at)?,",
            ("ShardRecord::Stream { .. } => {}",),
        )

    def test_fold_meta_a_control_section_keeps_the_head_s_cut(self):
        law = "a control section folds only a control family, stamped at its version, and leaves the head's cut where it was"
        self.check_rejected_replacements(
            "fold-meta", law, "        index.cut = cut;\n        index.require_limits()?;",
            ("        index.require_limits()?;",),
        )
        self.check_rejected_replacements(
            "fold-meta", law, "        if !IndexHead::is_control(section.family()) {",
            ("        if false && !IndexHead::is_control(section.family()) {",),
        )

    def test_fold_meta_a_floor_raise_is_a_control_family_that_moves_the_catalog_floor_and_never_falls(self):
        self.check_rejected_replacements(
            "fold-meta",
            "the control families are the fork pins and their release and materialization, the history pins and their release, "
            "the history window and a raise of the history floor",
            "        HistoryWindow::NAME,\n        HistoryFloorRaised::NAME,\n    ];",
            ("        HistoryWindow::NAME,\n    ];",),
        )
        self.check_rejected_replacements(
            "fold-meta", "a control fold that raises the history floor raises the head catalog's read floor in the same fold",
            "            head = head.with_catalog(catalog);\n",
            ("            let _ = catalog;\n",),
        )
        self.check_rejected_replacements(
            "fold-meta", "a raise of the history floor folds only above the floor raised last, at its position and its time",
            "raised.position <= current.position || raised.time < current.time",
            ("raised.position < current.position || raised.time < current.time",
             "raised.position <= current.position"),
        )

    def test_fold_meta_a_witness_never_falls(self):
        self.check_rejected_replacements(
            "fold-meta", "a witness folds the maximum lower bound",
            "self.0 = Some(self.0.map_or(lo, |folded| folded.max(lo)));",
            ("self.0 = Some(lo);", "self.0 = Some(self.0.map_or(lo, |folded| folded.min(lo)));"),
        )

    def test_fold_meta_cannot_return_a_witnessed_head_on_refusal(self):
        define = "a definition folds only into the definitions register at the head's cut and returns only the successful checked clone"
        body = (
            "        index.definitions.define(table, definition, head, floor, per_table)?;\n"
            "        next.require_limits()?;\n"
            "        Ok(next)\n"
            "    }"
        )
        self.check_rejected_replacements(
            "fold-meta", define,
            body, (body.replace("next.require_limits()?;", "if next.require_limits().is_err() { return Ok(next); }"),
                   body.replace("head, floor, per_table)?;", "head, Timestamp::MIN, per_table)?;")),
        )
        hold = "a hold folds only into retention and returns only the successful checked clone"
        retain = "next.index_mut().retention.apply_scoped(command, observed_at, floor, addresses)?;\n        next.require_limits()?;"
        self.check_rejected_replacements(
            "fold-meta", hold, retain,
            (retain.replace("next.require_limits()?;", "if next.require_limits().is_err() { return Ok(next); }"),
             retain.replace("observed_at, floor, addresses", "observed_at, Timestamp::MIN, addresses")),
        )
        self.check_rejected_replacements(
            "fold-meta", "a source step folds only into the source register at the head's database and position",
            "source.step(step, basis.database_id(), basis.position())?;", ("source.step(step, basis.database_id(), 0)?;",),
        )
        self.check_rejected_replacements(
            "fold-meta", "the source register folds a step at the database and position it is given",
            "            record_position: at,\n        };\n        self.register = self.register.apply_section(step, ctx)?;",
            ("            record_position: 0,\n        };\n        self.register = self.register.apply_section(step, ctx)?;",),
        )
        order = "a transaction's metadata folds its definitions, then its hold over its write's addresses, then its source step"
        self.check_rejected_replacements(
            "fold-meta", order, "head = head.hold(command.clone(), *observed_at, *floor, Some(addresses))?;",
            ("head = head.hold(command.clone(), *observed_at, Timestamp::MIN, Some(addresses))?;",),
        )
        self.check_rejected_replacements(
            "fold-meta", order, "|head, (table, definition)| head.define(table.clone(), definition.clone(), floor))?;",
            ("|head, (table, definition)| head.define(table.clone(), definition.clone(), Timestamp::MIN))?;",),
        )

    def test_fold_meta_an_effect_cannot_step_an_extra_subfold(self):
        release = "IndexFamily::ForkReleased(record) => self.lineage.fork_pins.release_fork(&record.child.0),"
        self.check_rejected_replacements(
            "fold-meta", "a ForkReleased section routes only to lineage pins",
            release, ("IndexFamily::ForkReleased(record) => { "
                      "self.lineage.fork_pins.release_fork(&record.child.0); self.lineage.materialize(0); }",),
        )

    def test_terminal_register_cannot_refuse_a_sealed_decision(self):
        deciding = "TerminalRecord::Deciding(decision) => Some(TerminalRecord::Refused { decision: decision.clone(), refusal }),"
        self.check_rejected_replacements(
            "terminal-disposal", "only deciding can become refused",
            deciding, (deciding.replace("TerminalRecord::Deciding(decision)", "TerminalRecord::Deciding(decision) | TerminalRecord::Sealed(decision)"),),
        )

    def test_terminal_replay_cannot_answer_a_deciding_record(self):
        finalized = "TerminalRecord::Sealed(sealed) | TerminalRecord::Dropped(sealed) => Some(sealed),"
        self.check_rejected_replacements(
            "terminal-disposal", "only sealed and dropped replay their recorded decision",
            finalized, (finalized.replace("=>", "| TerminalRecord::Deciding(sealed) =>"),),
        )

    def test_terminal_memo_encoding_never_omits_its_version(self):
        version = "bytes.push(MEMO_VERSION);"
        self.check_rejected_replacements(
            "terminal-disposal", "even a zero memo is encoded with its version and both fields",
            version, (f"if !self.successor.is_nil() || self.capture_digest != [0; 32] {{ {version} }}",),
        )

    def test_a_sealed_terminal_head_alone_cannot_witness_disposal(self):
        empty = "EndWitness::Drop(Head::End { end, cause: EndCause::Terminal { memo, .. }, .. }) if memo.is_empty() => {"
        self.check_rejected_replacements(
            "terminal-disposal", "disposal checks a terminal end and requires the recorded drop for a nonempty memo",
            empty, (empty.replace(" if memo.is_empty()", ""),),
        )

    def test_terminal_retention_does_not_allow_disposal_or_folding_or_skip_an_erase(self):
        for law, original, changes in (
            ("held disposal defers before releasing or retiring roots",
             "return Ok(DisposalStep::Remaining { until });", ("let _ = until;", "")),
            ("only a witnessed lower bound reaching the deadline releases disposal",
             "Some(lower) if lower >= until => None,", ("Some(lower) if lower + 1 >= until => None,",)),
            ("each floor CAS attempt refuses a raise against an ended head",
             "if matches!(head.value, Head::End { .. }) {", ("if false {",)),
            ("an erase timer runs the erase pass regardless of lifecycle",
             "self.work.erase(db).await?;", ("if !held { self.work.erase(db).await?; }",)),
            ("the predicate job completes from the exact retained terminal root",
             "decision.expected.position == through", ("decision.expected.position >= through",)),
        ):
            self.check_rejected_replacements("terminal-retention", law, original, changes)
            self.check_rejected_replacements("terminal-disposal", law, original, changes)

    def test_terminal_disposal_cannot_substitute_the_local_clock_for_keeper_time(self):
        witnessed = "self.time.bounded().await.ok().map(|now| Witness { lower: now.lower(), upper: now.upper() })"
        self.check_rejected_replacements(
            "terminal-disposal", "only a committed disposal or whole-database destroy releases the hold before the time check",
            witnessed, ("Some(Witness { lower: (self.storage.options().clock)(), upper: (self.storage.options().clock)() })",),
        )
        for original, replacement in (
            ("let lineage_destroyed = matches!(self.storage.families().database_destroyed(ended.db()).await, Ok(true));",
             "let lineage_destroyed = false;"),
            ("let tombstone_present = matches!(self.storage.disposed(ended.db()).await, Ok(true));", "let tombstone_present = false;"),
            ("retention_hold_active(&ending, tombstone_present, lineage_destroyed, witness)", "Some(ended.retain_until()?)"),
        ):
            self.check_rejected_replacements(
                "terminal-disposal", "only a committed disposal or whole-database destroy releases the hold before the time check",
                original, (replacement,),
            )

    def test_terminal_disposal_cannot_take_the_duration_from_the_request(self):
        self.check_rejected_replacements(
            "terminal-disposal", "hold settlement uses the registered duration and the keepers' sealing time",
            "Duration::from_secs(evidence.retain_for)", ("Duration::from_secs(0)",),
        )
        self.check_rejected_replacements(
            "terminal-disposal", "disposal checks a terminal end and requires the recorded drop for a nonempty memo",
            "retain_until: dropped.retain_until()", ("retain_until: request.retain_until",),
        )

    def test_terminal_disposal_cannot_defer_an_erasure_deadline(self):
        judge = "swap.judge_punctures(marking.as_ref(), &domain, issuer, position, entry.erase_by, &mut outcome).await?;"
        self.check_rejected_replacements(
            "terminal-disposal", "erasure rewrites and judges punctures against the ledger deadline even on held roots",
            judge, (judge.replace("entry.erase_by", "entry.erase_by.max(hold_until)"),),
        )

    def test_terminal_disposal_cannot_renew_a_parents_hold_for_a_child(self):
        result = ('            return Err(Anomaly::from_code(rtdb_writer::errors::CUT_UNSEALABLE, '
                  '"The fork cut is past the parent\'s terminal end"));\n'
                  '        }\n'
                  '        Ok(true)')
        self.check_rejected_replacements(
            "terminal-disposal", "fork admission reads the hold, checks its keeper bound and floor, and leaves its deadline untouched",
            result, (result.replace("        Ok(true)",
                                    "        self.renew_terminal_hold(parent, until).await?;\n        Ok(true)"),),
        )

    def test_terminal_disposal_cannot_unlink_a_childs_reachable_pages(self):
        reach = "match family.decide(db_id, &key, None, &no_claims, true, ReachReaders::Any).await? {"
        self.check_rejected_replacements(
            "terminal-disposal", "collection keeps every swept page still reached by a current root",
            reach, ("match RemovalDecision::Delete {",),
        )
        self.check_rejected_replacements(
            "terminal-disposal", "collection keeps every retired page still reached by another root",
            "match family.decide(db, &key, at, &no_claims, false, ReachReaders::OtherThan(db)).await? {",
            ("match RemovalDecision::Delete {",),
        )

    def test_terminal_disposal_cannot_treat_a_group_destroy_as_a_database_destroy(self):
        proof = "Err(keyhome::Error::Destroyed) => Ok(true),"
        self.check_rejected_replacements(
            "terminal-disposal", "only the key home's whole-lineage destruction witnesses a database destroy",
            proof, ("Err(keyhome::Error::Destroyed | keyhome::Error::Punctured) => Ok(true),",),
        )

    def test_reclaim_wiring_decides_every_removal_in_the_kernel_over_projected_coverage(self):
        shell = "reclaim-wiring"
        for law, original, replacement in (
            ("every production removal decides through decide_object_removal over the projected coverage",
             "Ok(decision) => return Ok(decision),\n                Err(missing) => self.supply(missing).await?,",
             "Ok(decision) => return Ok(decision),\n                Err(_) => return Ok(RemovalDecision::Delete),"),
            ("every production removal decides through decide_object_removal over the projected coverage",
             "db, key, self.coverage, retirement_at,", "db, key, Coverage::Known, retirement_at,"),
            ("missing evidence is read from storage and never decides a reach",
             "Ok(reader) => return Ok(reader),\n                Err(missing) => self.supply(missing).await?,",
             "Ok(reader) => return Ok(reader),\n                Err(_) => return Ok(None),"),
            ("missing evidence is read from storage and never decides a reach",
             "Ok(covered) => return Ok(covered),\n                Err(missing) => self.supply(missing).await?,",
             "Ok(covered) => return Ok(covered),\n                Err(_) => return Ok(true),"),
            ("retirement settlement deletes only on the kernel Delete",
             "RemovalDecision::Keep(_) => {\n                    left = true;\n                    continue;\n                }",
             "RemovalDecision::Keep(_) => {\n                    left = true;\n                }"),
            ("retirement settlement deletes only on the kernel Delete",
             "RemovalDecision::Keep(KeepReason::UnsettledRetirement | KeepReason::UnknownCoverage) => {",
             "RemovalDecision::Keep(KeepReason::UnsettledRetirement) => {"),
            ("orphan collection deletes only on the kernel Delete",
             "RemovalDecision::Keep(_) => continue,", "RemovalDecision::Keep(_) => {}"),
            ("the disposal sweep deletes only on the kernel Delete",
             "RemovalDecision::Keep(_) => {\n                    kept = true;\n                    continue;\n                }",
             "RemovalDecision::Keep(_) => {\n                    kept = true;\n                }"),
            ("each decision reads the database protections and coverage again",
             "self.coverage = coverage::StoredGenerations::read(store, storage.domain_name(), db).await?.stored();",
             "let _ = storage;"),
            ("each decision reads the database protections and coverage again",
             "self.evidence.member_roots.clear();\n", ""),
            ("a member is projected with its birth references both ways before its roots",
             "self.evidence.outgoing_births.insert(member, outgoing);", "let _ = outgoing;"),
            ("birth sharing evidence reads the birth catalog with historical erasure successors",
             "&mut historical, true).await?;", "&mut historical, false).await?;"),
            ("a swept database forgets its lineage and key series only over certified stored generations",
             "if coverage != Coverage::Known {", "if false {"),
            ("an ended head never raises its archive floor, so cert-compact stays pinned through any retention hold",
             "ColdImage::of_cold_head(&observed.head.value).is_some()",
             "ColdImage::of_end_head(&observed.head.value).or(ColdImage::of_cold_head(&observed.head.value)).is_some()"),
            ("disposal projects coverage through the checked end before its tombstone and over what is stored after",
             "Disposal::Undisposed | Disposal::Absent => generations.through_end(ending.end_position),",
             "Disposal::Undisposed | Disposal::Absent => generations.stored(),"),
            ("the disposal verdict judges the drop retention hold from the checked ending",
             "EndKind::Dropped => Ok(CheckedEnding::dropped(database, ended.end().0, ended.retain_until())),",
             "EndKind::Dropped => Ok(CheckedEnding::dropped(database, ended.end().0, None)),"),
            ("loss release projects coverage through the durable point its checked loss evidence names",
             ".through_loss(lost.durable(), lost.end());", ".through_end(lost.end());"),
            ("a declared loss certifies its range above the durable point as dead, from its checked loss evidence only",
             "let live_through = rtdb_reclaim::kernel_step::loss_live_through(durable, end);", "let live_through = end;"),
            ("a declared loss certifies its range above the durable point as dead, from its checked loss evidence only",
             "            None => self.through_end(end),\n", "            None => self.through_loss(Some(0), end),\n"),
            ("a loss durable point comes only from the checked head RootBasis::Lost",
             "                    _ => None,\n                };", "                    _ => Some(end.0),\n                };"),
            ("a loss durable point comes only from the checked head RootBasis::Lost",
             "DurablePoint::Checkpoint(checkpoint) => checkpoint.through.0,", "DurablePoint::Checkpoint(_) => 0,"),
            ("root objects are kept while a stored generation is uncertified and retire only on the kernel ranking",
             ".stored() != Coverage::Known {\n        return Ok(0);\n    }", ".stored() != Coverage::Known {}"),
            ("root objects are kept while a stored generation is uncertified and retire only on the kernel ranking",
             ".filter_map(|(key, decision)| decision.may_delete().then_some(key))", ".map(|(key, _)| key)"),
            ("coverage is CertifiedGenerations::project over the stored roots and sealed packs",
             "} else if first <= certified_prefix.saturating_add(1) {", "} else if true {"),
            ("coverage is CertifiedGenerations::project over the stored roots and sealed packs",
             "self.certified.project(self.certified.certified_prefix, end.max(self.sealed_through))",
             "self.certified.project(self.certified.certified_prefix, self.certified.certified_prefix)"),
            ("coverage is CertifiedGenerations::project over the stored roots and sealed packs",
             "Some(ColdRoot::Root(root)) => Some(root.through.0),", "Some(ColdRoot::Root(_)) => Some(u64::MAX),"),
        ):
            self.check_rejected_replacements(shell, law, original, (replacement,))
        for law, original, replacement in (
            ("reclaim propagates errors from both current reach and the birth graph",
             "        if !evidence.member_roots.contains_key(&member) {\n            return Err(MissingEvidence::MemberRoots(member));\n        }\n", ""),
            ("rank_root_objects withholds own-root keep reasons only when both FinalRetirement and CheckedEnding hold",
             "previous_index.is_some_and(|previous| previous <= idx)", "previous_index == Some(idx)"),
        ):
            self.check_rejected_replacements("reverse-birth", law, original, (replacement,))
        literal = "no production erasure code constructs Known coverage from a literal"
        for original, replacement in (
            ("            coverage,\n            has_root_objects: matches!(stored, Disposal::Undisposed),",
             "            coverage: Coverage::Known,\n            has_root_objects: matches!(stored, Disposal::Undisposed),"),
            ("            coverage,\n            has_root_objects: true,",
             "            coverage: rtdb_reclaim::Coverage::Known,\n            has_root_objects: true,"),
            ("            coverage,\n            has_root_objects: false,",
             "            coverage: rtdb_reclaim::Coverage::Known,\n            has_root_objects: false,"),
            ("root_set: RootSet::default(), coverage: Coverage::Unknown,",
             "root_set: RootSet::default(), coverage: Coverage::Known,"),
        ):
            self.check_forbidden_replacements(shell, literal, original, (replacement,))

    def test_ordered_cow_page_verifies_length_and_digest_before_decoding(self):
        check = "if bytes.len() as u64 != page.length || digest(&bytes) != page.digest {"
        self.check_rejected_replacements(
            "ordered-packs", "tree verifies page length and digest before decoding",
            check, (
                "if bytes.len() as u64 != page.length {",
                "if digest(&bytes) != page.digest {",
                "if false {",
            ),
        )

    def test_ordered_cow_tree_load_cannot_skip_decode_referenced(self):
        call = "let page = decode_referenced(store.get_page(root).await?, root)?;"
        self.check_rejected_replacements(
            "ordered-packs", "cow tree load decodes every page through decode_referenced",
            call, ("let page = decode(store.get_page(root).await?, root.height)?;",),
        )

    def test_ordered_residency_reader_reads_exact_referenced_page_range(self):
        span = "let range = offset..offset.saturating_add(u64::from(length));"
        self.check_rejected_replacements(
            "ordered-packs", "the unique covering page reference supplies the exact range length",
            span, ("let range = 0..u64::from(length);",),
        )

    def test_ordered_reader_verifies_the_pinned_declaration_section_and_version(self):
        shell = "ordered-packs"
        for law, original, replacements in (
            ("the SQL ordered read binds the active declaration and derives the section key under the pinned table incarnation",
             ".filter(|held| held == declaration).ok_or_else(missing)?;",
             (".ok_or_else(missing)?;",)),
            ("the SQL ordered read binds the active declaration and derives the section key under the pinned table incarnation",
             "targets(&held, definition.generation)?.into_iter().nth(ordinal)",
             ("targets(&held, declaration.generation)?.into_iter().nth(ordinal)",)),
            ("the SQL ordered read binds the active declaration and derives the section key under the pinned table incarnation",
             "let target = captured_target(partition, declaration, ordinal)?;",
             ("let target = targets(declaration, 0)?.into_iter().next().unwrap();",)),
            ("the SQL routed read opens only an active generation serving its captured place",
             "router.activation().is_none_or(|activation| activation > partition.cut().basis.version())",
             ("router.activation().is_none()", "false")),
            ("the SQL routed read opens only an active generation serving its captured place",
             "!owns_sql_place(partition, &declaration.table, &id.scope.place)", ("false",)),
            ("the SQL routed read opens only an active generation serving its captured place",
             "VectorCandidates::generation_range(&id.scope.place, id.staged_at.0)",
             ('VectorCandidates::generation_range(b"", id.staged_at.0)',)),
            ("the pinned owner file supplies the requested SectionKey's object and its fork cap",
             "sections.section(key).map_or(Beside::Missing, Beside::Held)",
             ("sections.section(&other_key).map_or(Beside::Missing, Beside::Held)",)),
            ("the pinned owner file supplies the requested SectionKey's object and its fork cap",
             "open_section(lease.as_slice(), object, &key.table, trie.fork_cap)",
             ("open_section(lease.as_slice(), object, &key.table, None)",)),
            ("the shared section reader verifies the stored digest before decoding",
             "if !matches_digest(bytes, object) {",
             ("if false {",)),
            ("the signed section decoder requires the shared format tag",
             "bytes.strip_prefix(SECTION_FORMAT.as_slice())",
             ("bytes.get(SECTION_FORMAT.len()..)",)),
            ("missing or damaged section objects are reconstructed from the same retained file at the capture",
             "derive_section(snapshot, storage, repair, trie, key).await.map(Some)",
             ("Ok(None)",)),
        ):
            self.check_rejected_replacements(shell, law, original, replacements)

    def test_writer_tick_reseals_only_when_needed_and_rechecks_afterward(self):
        guard = "if self.needs_reseal(db) {\n"
        reseal = "            self.reseal(db).await;\n"
        recheck = "            again |= self.needs_reseal(db);"
        self.check_rejected_replacements(
            "seat-roll", "the writer tick requests reseal when the seat needs it",
            guard + reseal + recheck, ("if true {\n" + reseal + recheck, guard + recheck, guard + reseal),
        )

    def test_roll_cannot_install_without_calling_reseal(self):
        reseal = "match writer.reseal(checkpoint).await {"
        self.check_rejected_replacements(
            "seat-roll", "roll takes the exclusive capability and reseals before using the fresh segment",
            reseal, ("match Ok(writer) {",),
        )

    def test_roll_cannot_swap_the_capability_under_a_read_lock(self):
        write = ("pub async fn roll(&self, from: SegmentId, checkpoint: Option<Checkpoint>) -> WriteResult<Lsn> {\n"
                 "        let mut held = self.held.write().await;")
        self.check_rejected_replacements(
            "seat-roll", "roll takes the exclusive capability and reseals before using the fresh segment",
            write, (write.replace(".write()", ".read()"),),
        )

    def test_seat_append_cannot_retry_an_unknown_outcome(self):
        expired = "Err(WriteError::Definite(Refusal::Expired)) => {}"
        self.check_rejected_replacements(
            "seat-roll", "only a definite expiry gets a single resend at the same position",
            expired, (expired.replace(" =>", " | Err(WriteError::Unknown(_)) =>"),),
        )

    def test_roll_cannot_restore_a_tail_from_before_reseal(self):
        latest = "let mut tail = published.tail.clone();"
        self.check_rejected_replacements(
            "seat-roll", "roll uses the latest published tail and installs only the capability reseal returns",
            latest, (latest.replace("published", "stand"),),
        )

    def test_roll_initial_admission_checks_the_fence_signal(self):
        guard = "if !seat.writer.unfenced(seat.log.segments.as_ref()).await {"
        self.check_rejected_replacements(
            "seat-roll", "database roll passes the current segment and its checkpoint to the seat",
            guard, ("if false {",),
        )

    def test_roll_marks_unknown_fenced_and_equivocated_results_for_admission(self):
        observed = ("Err(WriteError::Definite(Refusal::Fenced | Refusal::HeadMoved { .. } | "
                    "Refusal::Equivocated { .. }) | WriteError::Unknown(_))")
        self.check_rejected_replacements(
            "seat-roll", "capability observations mark fenced and unknown outcomes on the stand",
            observed, (observed.replace(" | WriteError::Unknown(_)", ""),
                       observed.replace("Refusal::Fenced | ", ""),
                       observed.replace(" | Refusal::HeadMoved { .. }", ""),
                       observed.replace(" | Refusal::Equivocated { .. }", "")),
        )

    def test_roll_checks_the_fence_signal_after_draining(self):
        guard = "if stand.fence_seen() {\n            return Err(WriteError::Definite(Refusal::Fenced));"
        self.check_rejected_replacements(
            "seat-roll", "roll takes the exclusive capability and reseals before using the fresh segment",
            guard, (guard.replace("stand.fence_seen()", "false"),),
        )

    def test_a_lost_roll_cannot_keep_rolling_in_place(self):
        signal = "self.observed(Err(failed.error))"
        self.check_rejected_replacements(
            "seat-roll", "a CAS loser marks the old segment before returning its failed writer",
            signal, ("Err(failed.error)",),
        )
        self.check_rejected_replacements(
            "seat-roll", "the lifecycle tears down a fenced or lost roll and never tries it again in place",
            "Roll::Fenced => {}", ("Roll::Fenced => return Ok(true),",),
        )

    def test_a_rolled_head_fork_cannot_use_the_later_head(self):
        at_end = "(ForkFrom::Head, Some(end)) => ForkFrom::Position(self.database.state().stream.version(end)?.0),"
        self.check_rejected_replacements(
            "seat-roll", "a head fork that rolls uses the rolled end in application coordinates",
            at_end, ("(ForkFrom::Head, Some(_)) => ForkFrom::Head,",),
        )

    def test_logkeeper_cannot_prepare_the_key_after_the_cas(self):
        if self.logkeeper_root is None:
            self.skipTest("Pass --logkeeper-root to exercise the pinned dependency")
        prepare = ("let (segment, signer, data_key) = self\n"
                   "                    .prepare(db, &current.feed_key, current.version, base, *predecessor, masking)\n"
                   "                    .await?;")
        cas = "self.heads.put_head(current, Condition::Matches(tag.clone())).await?;"
        self.check_rejected_replacements(
            "logkeeper-seat-roll", "the hot seal prepares its fresh segment and key before the register CAS",
            prepare, (f"{cas}\n                {prepare}",), source_root=self.logkeeper_root, manifest=LOGKEEPER_ROLL,
        )

    def test_logkeeper_competing_seals_must_use_the_expected_tag(self):
        if self.logkeeper_root is None:
            self.skipTest("Pass --logkeeper-root to exercise the pinned dependency")
        cas = "self.heads.put_head(&record, Condition::Matches(tag)).await"
        self.check_rejected_replacements(
            "logkeeper-seat-roll", "the hot seal prepares its fresh segment and key before the register CAS",
            cas, (cas.replace("Condition::Matches(tag)", "Condition::Any"),),
            source_root=self.logkeeper_root, manifest=LOGKEEPER_ROLL,
        )

    def test_logkeeper_certifies_its_own_fence_end(self):
        if self.logkeeper_root is None:
            self.skipTest("Pass --logkeeper-root to exercise the pinned dependency")
        end = ".map(|(_, s)| s.accepted)\n            .max()"
        verifies = "certificate.admits(segment, end, &chain, logkeeper_contract::Admit::Fenced, self.heads.verifier.as_ref())?;"
        certificate = "fence: r.certificate,"
        for law, original, changed in (
            ("each attempt derives the recovered end from its own fenced quorum", end, end.replace(".max()", ".min()")),
            ("recovery verifies its certificate against the chosen segment chain and end", verifies, ""),
            ("the hot successor carries this attempt's certificate for its predecessor", certificate, "fence: other_certificate,"),
        ):
            self.check_rejected_replacements(
                "logkeeper-seat-roll", law, original, (changed,),
                source_root=self.logkeeper_root, manifest=LOGKEEPER_ROLL,
            )

    def test_source_can_ingest_the_exact_next_position(self):
        bound = "Self::Through(through) => mark > *through,"
        self.check_rejected_replacements(
            "source-ingest", "cursor admission admits positions strictly above the inclusive through mark",
            bound, (bound.replace(">", ">="),),
        )

    def test_a_source_step_is_decided_for_its_own_database_in_one_record(self):
        self.check_rejected_replacements(
            "source-ingest", "a binding is decided only by the database it names as its owner",
            "if *owner != cut.basis.database_id() {", ("if false {",),
        )
        self.check_rejected_replacements(
            "source-ingest", "publication accepts an advance only with its source receipt and binding-scoped key",
            "|| receipt.key != crate::request::ingest_key(*bound_at, end)", ("",),
        )
        self.check_rejected_replacements(
            "source-ingest", "ingest rows and cursor advance become one decision",
            "            candidate.check_constraints(&visibility)?;\n            SourceSection::Advance {",
            ("            SourceSection::Advance {",),
        )
        self.check_rejected_replacements(
            "source-ingest", "ingest rows and cursor advance become one decision",
            "candidate.execute(&Effects::rows(writes), &visibility)?;",
            ("let _ = writes;",),
        )
        self.check_rejected_replacements(
            "source-ingest", "a source step, its rows and their receipt are decided for one record",
            "        receipt,\n        metadata,\n        effects,\n        receipt_namespace: retry.key.namespace,",
            ("        receipt,\n        metadata: Metadata::default(),\n        effects,\n        receipt_namespace: retry.key.namespace,",),
        )

    def test_source_cursor_cannot_fall_back_to_an_older_batch_end(self):
        advance = "(Self::Through(a), Self::Through(b)) => Self::Through(a.max(b)),"
        self.check_rejected_replacements(
            "source-ingest", "advancing takes the greatest mark per lane",
            advance, ("(Self::Through(a), Self::Through(b)) => Self::Through(b),",),
        )

    def test_ingest_receipt_input_is_scoped_to_the_binding(self):
        binding = 'hash.update(b"rtdb/v1/source-ingest\\0");\n    hash.update(bound_at.to_be_bytes());'
        self.check_rejected_replacements(
            "source-ingest", "the ingest receipt input includes the binding position before the encoded cursor",
            binding, ('hash.update(b"rtdb/v1/source-ingest\\0");',),
        )

    def test_source_advance_cannot_accept_a_replaced_binding(self):
        bound = (
            "if binding.owner != ctx.database_id || binding.state != OwnedBindingState::Running {\n"
            "                    return Err(not_running());\n"
            "                }\n"
            "                if binding.bound_at != *bound_at {\n"
            "                    return Err(rebound());\n"
            "                }"
        )
        without = (
            "if binding.owner != ctx.database_id || binding.state != OwnedBindingState::Running {\n"
            "                    return Err(not_running());\n"
            "                }"
        )
        self.check_rejected_replacements(
            "source-ingest", "advance requires the current binding position",
            bound, (without,),
        )

    def test_source_cannot_confirm_postgres_before_the_writer_answers(self):
        ack = "        // Acknowledge upstream strictly through CommittedThrough (M10).\n        let _ = reader.acknowledge(&through).await;"
        self.check_rejected_replacements(
            "source-ingest", "the supervisor acknowledges upstream only after the writer answers with CommittedThrough",
            ack, ("",),
        )

    def test_rebinding_at_an_explicit_cursor_cannot_reset_replay(self):
        bind = "// Retire any current cursor into per-upstream replay_below.\n                next.retire_current_cursor();"
        self.check_rejected_replacements(
            "source-ingest", "an explicit start does not reset the retired cursor",
            bind, (bind.replace("next.retire_current_cursor();", "if *from_start { next.retire_current_cursor(); }"),),
        )

    def test_disposal_cannot_delete_before_fork_staging_writers_drain(self):
        finish = "collection.delete_root_register(db_id).await?;"
        law = "fork staging writers precede any disposal pass deletion"
        remaining = "return Ok((Collected::default(), DisposalProgress::Remaining { until: self.next_disposal_pass() }));"
        self.check_rejected_replacements(
            "custody-destroy", law, remaining, (f"{finish}\n            {remaining}",),
        )

    def test_missing_key_remask_reads_fresh_ancestor_erase_marks_and_fails_closed(self):
        shell = "custody-destroy"
        self.check_rejected_replacements(
            shell, "an unexplained missing key is a fault",
            "Err(unit_unreadable())",
            ("Ok(Absence::Erased)",),
        )
        remask_law = "ancestor remasking reads each ancestor's fresh erase mark and loads only entries past its cached position"
        for original, replacement in (
            ("let mark = marks.fresh(db).await?;", "let mark = marks.leased(db).await?;"),
            ("if mark.erase > *newest {\n                moved = true;", "if false {\n                moved = true;"),
            ("for position in listed_through(store, domain, db, mark).await?.into_iter()", "for position in listed(store, domain, db).await?.into_iter()"),
            ("if db == self.own { continue; }", "let _ = db;"),
        ):
            self.check_rejected_replacements(shell, remask_law, original, (replacement,))
        page_law = "an unexplained missing page refreshes ancestor erase masks once before failing with unit-unreadable"
        for original, replacement in (
            ("Some(remasked) if remasked.explains(table, page) => Ok(()),", "Some(_) => Ok(()),"),
            ("_ => Err(missing_page(table)),", "_ => Ok(()),"),
        ):
            self.check_rejected_replacements(shell, page_law, original, (replacement,))

    def test_erasure_cannot_enter_a_burst(self):
        shell = "custody-destroy"
        gate = "!self.request.uses_erasure() && !self.request.validates_only()"
        self.check_rejected_replacements(
            shell, "the batch predicate rejects erasures and validation-only transactions", gate,
            ("!self.request.validates_only()", "!self.request.uses_erasure()"),
        )
        queued = "Ok(Submission::Write(work)) if work.batchable() => queued.push(work),"
        self.check_rejected_replacements(
            shell, "filling a burst stops at a nonbatchable command", queued,
            (queued.replace(" if work.batchable()", ""),),
        )
        serial = "let result = Box::pin(database.apply_serial_transaction(&request, origin.transaction())).await;"
        self.check_rejected_replacements(
            shell, "a nonbatchable command waits for the serial method before it replies", serial,
            ("let result = Err(order_error(\"unordered\"));", serial.replace("origin.transaction()", "TransactionOrder::Local")),
        )

    def test_typed_range_endpoint_controls(self):
        shell = "predicate-erasure"
        self.check_rejected_replacements(
            shell, "typed endpoints must have the same variant",
            "if end.is_some_and(|end| std::mem::discriminant(start) != std::mem::discriminant(end)) {",
            ("if false {",),
        )

    def test_disposal_paging_uses_the_keeper_interval_upper_bound(self):
        law = "the disposal incident uses the keeper interval upper bound or pages unwitnessed"
        comparison = "time.bounded().await.map_or(true, |now| now.upper() >= paging_from)"
        self.check_rejected_replacements(
            "predicate-erasure", law, comparison,
            (comparison.replace("now.upper()", "now.lower()"), comparison.replace("map_or(true", "map_or(false")),
        )

    def test_inflight_deadline_controls(self):
        shell = "predicate-erasure"
        self.check_rejected_replacements(
            shell, "equality at the witnessed deadline is admitted", "if witnessed_lower <= deadline { return Ok(()); }",
            ("if witnessed_lower < deadline { return Ok(()); }",),
        )
        self.check_rejected_replacements(
            shell, "delivery judges the recorded deadline on a fresh keeper lower bound",
            "require_within(deadline, now.lower())", ("require_within(deadline, now.upper())",),
        )
        self.check_rejected_replacements(
            shell, "delivery judges the recorded deadline on a fresh keeper lower bound",
            "let deadline = missed.deadline(|position| Ok(bounds[&position]))?;",
            ("let deadline = Timestamp(i64::MAX);",),
        )
        self.check_rejected_replacements(
            shell, "an IID masked only through an earlier admission still misses the next one",
            "through.is_none_or(|through| through < *t_e).then_some((through, *t_e))",
            ("through.is_none().then_some((through, *t_e))",),
        )
        self.check_rejected_replacements(
            shell, "the deadline spans all recorded admissions above the held mask",
            "self.inflight_until.range((from, Included(t_e))).map(|(_, until)| *until).chain([retained]).min()",
            ("Some(retained)",),
        )
        self.check_rejected_replacements(
            shell, "an erase closed above the work basis forces the earliest timestamp",
            "if let Some(closed) = self.closed_through.filter(|closed| *closed > position) { return vec![(closed, Timestamp::MIN)]; }",
            ("",),
        )
        self.check_rejected_replacements(
            shell, "duplicate records preserve the earlier in-flight deadline", "*recorded = (*recorded).min(until);",
            ("*recorded = (*recorded).max(until);",),
        )
        self.check_rejected_replacements(
            shell, "the configured in-flight and rewrite bounds must fit the legal deadline",
            "if inflight.checked_add(rewrite).is_none_or(|total| total > LEGAL_ERASURE_BOUND) {", ("if false {",),
        )

    def test_fold_subfold_source_owner_and_pin_expiry(self):
        shell = "fold-subfolds"
        self.check_rejected_replacements(
            shell, "applying per-family schema admission invokes AdmittedSchemas apply",
            "next.index_mut().admitted = self.index.admitted.apply(admission, inventory)?;",
            ("",),
        )
        self.check_rejected_replacements(
            shell, "only the non-rewound binding owner runs the source",
            "self.owner == own && self.state == OwnedBindingState::Running",
            ("self.state == OwnedBindingState::Running",),
        )
        advance_check = (
            "if binding.owner != ctx.database_id || binding.state != OwnedBindingState::Running {\n"
            "                    return Err(not_running());\n"
            "                }\n"
            "                if binding.bound_at != *bound_at {\n"
            "                    return Err(rebound());\n"
            "                }"
        )
        advance_without = (
            "if binding.owner != ctx.database_id || binding.state != OwnedBindingState::Running {\n"
            "                    return Err(not_running());\n"
            "                }"
        )
        self.check_rejected_replacements(
            shell, "source advances only for the owning current binding",
            advance_check, (advance_without,),
        )
        self.check_rejected_replacements(
            shell, "expiry removes every pin that no longer holds",
            "for name in expired {\n            self.pins.remove(&name);\n        }", ("",),
        )
        self.check_rejected_replacements(
            shell, "fork visibility names the selected cut while keeping the pinned basis",
            "ForkCap { at, position: cut.basis.position(), system_time: cut.system_time }",
            ("ForkCap { at, position: at, system_time: head.system_time }",),
        )
        self.check_rejected_replacements(
            shell, "restore leaves the source cursor in place and requires rebinding",
            "next.rest.0 = next.source().rewind(head.basis.database_id(), at)?;",
            ("next.rest.0 = next.source().clone();",),
        )
        self.check_rejected_replacements(
            shell, "restore adds its cap while preserving monotone subfolds",
            "        index.definitions.restore(cap, head.basis);\n",
            ("        index.definitions.restore(cap, head.basis);\n        index.erasure = Default::default();\n",),
        )
        self.check_rejected_replacements(
            shell, "restoration folds the kept fork pin before reconstructing metadata",
            "self.fork_pins.pin_fork(kept.child, PinnedRoot { at: restore.through, root: restore.root })?;",
            ("let _ = kept;",),
        )
        self.check_rejected_replacements(
            shell, "restore clips definitions only through its selected cut",
            "self.tables = definitions_set_by(&self.tables, cap);",
            ("self.tables = self.tables.clone();",),
        )
        self.check_rejected_replacements(
            shell, "restore clips definitions only through its selected cut",
            ".filter(|defined| defined.set_by(cap)).cloned()",
            (".cloned()",),
        )

    def test_multi_recovery_rejects_a_substituted_catalog_or_fold_digest(self):
        shell = "multi-replay"
        top = "head.catalog().top_digest().map_err(|error| refused(&error))? != root_publish.root"
        fold = "head.catalog().fold_digest().map_err(|error| refused(&error))? != root_publish.fold"
        for comparison in (top, fold):
            self.check_rejected_replacements(
                shell, "open checks the published catalog and fold digests after installation",
                comparison, ("false",),
            )

    def test_multi_replay_resume_checks_digest_epoch_and_payload(self):
        shell = "multi-replay"
        law = "overlap identity matches the recorded digest or the same epoch and decoded record"
        for comparison in ("<[u8; 32]>::from(Sha256::digest(bytes)) == tail",
                           "entry.epoch == self.epoch",
                           "self.record == Some(&entry.record)",
                           "self.sections.is_none_or(|sections| sections == &entry.sections)"):
            self.check_rejected_replacements(shell, law, comparison, ("true",))

    def test_multi_writer_requires_won_authority_and_a_settled_cut(self):
        shell = "multi-replay"
        segment = "segment == won.segment().id"
        epoch = "observed.writer_epoch == won.version.0"
        self.check_rejected_replacements(
            shell, "a writer observes its exact won head before opening", f"{segment} && {epoch}", (segment, epoch),
        )
        settled = "writer.acknowledged == state.head && writer.pipeline.in_flight() == 0"
        self.check_rejected_replacements(
            shell, "a root cut waits for the acknowledged fold with no queued work", settled,
            ("writer.acknowledged == state.head", "writer.pipeline.in_flight() == 0"),
        )

    def test_suspension_checks_the_wake_read_and_both_write_guards(self):
        wake = ("let (_, _, standing) = self.heads.read_standing(db).await?;\n"
                "            seat_grant(&standing, kind)?;")
        self.check_rejected_replacements(
            "suspension", "wake reads admission after the head and before the seal", wake,
            ("let standing = Standing::default();",
             wake.replace("seat_grant(&standing, kind)?;", "")),
        )
        admission = "self.database.require_admitted(transact_kind(request))?;\n        self.require_available_for_admission()?;\n        self.reserve_unpublished(request.tables()"
        self.check_rejected_replacements(
            "suspension", "transaction admission requires erase only operations", admission,
            # A constant Write kind blocks erasure on a suspended database; no check at all admits writes.
            (admission.replace("transact_kind(request)", "RequestKind::Write"),
             admission.replace("self.database.require_admitted(transact_kind(request))?;\n        ", "")),
        )
        classify = ("let erase_only = request.otherwise.is_empty() && "
                    "rtdb_typed::submit::erases_only(&submit.ops, submit.alternative.as_ref());\n"
                    "    if erase_only { RequestKind::Erasure } else { RequestKind::Write }")
        shared = "rtdb_typed::submit::erases_only(&submit.ops, submit.alternative.as_ref())"
        self.check_rejected_replacements(
            "suspension", "transaction admission requires erase only operations", classify,
            # (a) any submit containing an erase classifies as erasure, which lets its writes through;
            (classify.replace(shared, "submit.all_ops().any(|op| matches!(op, rtdb_typed::submit::Mutation::Erase(_)))"),
             # (b) an erase-only submit classifies as a write, which blocks erasure;
             classify.replace("if erase_only { RequestKind::Erasure }", "if erase_only { RequestKind::Write }"),
             # an otherwise branch would pass as erasure;
             classify.replace("request.otherwise.is_empty() && ", ""),
             # the writer classifies by a predicate of its own, which diverges from the wake's (the conditions, the
             # empty submit and the alternative branch are bound on the shared function itself).
             classify.replace(shared, "!submit.ops.is_empty() && submit.all_adds().next().is_none() && "
                                      "submit.all_ops().all(|op| matches!(op, rtdb_typed::submit::Mutation::Erase(_)))")),
        )
        default = "let Some((_, submit)) = request.adapter_submit() else { return RequestKind::Write };"
        self.check_rejected_replacements(
            "suspension", "transaction admission is the write kind", default,
            (default.replace("RequestKind::Write", "RequestKind::Erasure"),),
        )
        self.check_rejected_replacements(
            "suspension", "transaction admission is the write kind",
            "if erase_only { RequestKind::Erasure } else { RequestKind::Write }",
            ("if erase_only { RequestKind::Erasure } else { RequestKind::Erasure }",),
        )
        branches = "self.ops.iter().chain(self.alternative.iter().flat_map(|alternative| &alternative.on_false))"
        self.check_rejected_replacements(
            "suspension", "a suspended transaction checks both operation branches", branches,
            ("self.ops.iter()", "self.alternative.iter().flat_map(|alternative| &alternative.on_false)"),
        )
        self.check_rejected_replacements(
            "suspension", "a suspended transaction checks both operation branches",
            "Some(Condition::Adds(group)) => group.adds(),",
            ("Some(Condition::Adds(_)) => &[],",),
        )
        binding = "self.database.require_admitted(rtdb_tx::request::RequestKind::Erasure)?;\n        match self.database.role()"
        self.check_rejected_replacements(
            "suspension", "an adapter binding admits the erasure kind and reads no submit", binding,
            # A Write binding refuses every submit on a suspended database, erasure included; no check skips quarantine.
            (binding.replace("RequestKind::Erasure", "RequestKind::Write"),
             binding.replace("self.database.require_admitted(rtdb_tx::request::RequestKind::Erasure)?;\n        ", "")),
        )
        append = ("for write in &writes {\n"
                  "            self.database.write_view().require_append_admitted(&write.entry)?;\n        }")
        self.check_rejected_replacements(
            "suspension", "both commit paths enforce the append backstop", append, ("",),
        )
        filter_record = "WriterAdmission::Suspended { .. } if commits_beyond_erasure(entry)? => self.database.require_unsuspended(),"
        self.check_rejected_replacements(
            "suspension", "the append backstop rejects records that commit more than an erase",
            filter_record, ("",),
        )
        self.check_rejected_replacements(
            "suspension", "the new writer uses its sampled admission",
            "database.open_writer_with_grant(won, grant).await?;",
            ("database.open_writer(won).await?;",),
        )
        self.check_forbidden_replacements(
            "suspension", "seated writers expose no admit_writes mutator",
            "    pub fn admission(&self) -> WriterAdmission { self.seat.admission.suspension }",
            ("    pub fn admission(&self) -> WriterAdmission { self.seat.admission.suspension }\n"
             "    pub fn admit_writes() {}",),
        )

    def test_suspension_routes_retries_and_retires_the_observed_head(self):
        for law, original, replacement in (
            ("a retained retry outcome is returned before the lifecycle request drives again",
             "ReceiptAdmissionStep::Replay(outcome) => return Ok(outcome),",
             "ReceiptAdmissionStep::Replay(_) => return Err(unavailable()),"),
            ("the adapter renders every fresh or retained typed cell outcome for the requested verb",
             "let cell_req = LifecycleRequest::Suspend {\n                    name,\n                    pool: self.pool.clone(),\n                    db: scope.database_id,\n                    identity,\n                };\n                match self.desk.admit(caller, &key, now, cell_req).await {\n                    Ok(outcome) => self.render_outcome(&outcome, None, None).await.unwrap_or_else(|e| Err(refusal(&e))),",
             "let cell_req = LifecycleRequest::Suspend {\n                    name,\n                    pool: self.pool.clone(),\n                    db: scope.database_id,\n                    identity,\n                };\n                match self.desk.admit(caller, &key, now, cell_req).await {\n                    Ok(_) => Err(unavailable()),"),
            ("a matching resume retry reuses its register decision",
             "ResumeStep::Answer { resume: resume.clone(), successor_epoch: *successor_epoch }",
             "ResumeStep::Busy"),
            ("the suspend retry uses its register decision after reserving the key",
             "ReceiptAdmissionStep::Replay(outcome) => return Ok(outcome),",
             "ReceiptAdmissionStep::Replay(_) => {},"),
            ("a terminal seal checks admission after rereading the head",
             "current.step(StandingEvent::End(decision.clone())).map_err(|refusal| refusal.into_anomaly())?;\n        if matches!(current, Standing::Live { service: Service::Suspending { .. } | Service::Suspended { .. }, .. }) {",
             "current.step(StandingEvent::End(decision.clone())).map_err(|refusal| refusal.into_anomaly())?;\n        if false {"),
            ("resume clears at the verified park before waking",
             "let successor_epoch = retired_through + 1;",
             "let successor_epoch = retired_through;"),
        ):
            self.check_rejected_replacements("suspension", law, original, (replacement,))
        # A cell directory read that woke its database, or bound a lifecycle route, before dispatch would refuse a
        # suspended database's evidence; one that dropped its typed writer epoch would read outside its binding.
        for verb in ("heads", "seals_after", "restore_chain", "fork_filter_opening", "feed_position", "pool_watch",
                     "pool_head_replay", "serving_scope", "confirm_scopes"):
            dispatch = (f"let backend = self.directory(&admitted, body.writer_epoch)?;\n"
                        f"        Ok(Response::new(run(&admitted, verbs::{verb}(")
            self.check_rejected_replacements(
                "suspension", "Directory reads go directly to their evidence route", dispatch,
                ("self.lifecycle(&admitted)?;\n        " + dispatch, dispatch.replace("body.writer_epoch", "None")))
        grant_roots = "Ok(Response::new(verbs::grant_roots(heads, &body)?))"
        self.check_rejected_replacements(
            "suspension", "Directory reads go directly to their evidence route", grant_roots,
            ("self.lifecycle(&call)?;\n        " + grant_roots, "Ok(Response::new(verbs::grant_roots(&self.directory(&call, None)?, &body)?))"))
        # A data directory read that checked a writer scope first would refuse a suspended database's evidence.
        scope = "self.unbound(&admitted, body.writer_epoch).bound_scope().await.map_err(pre)?;\n        "
        for verb in ("sealed_changes", "pending_row_dues"):
            dispatch = f"let backend = self.heads(&admitted, body.writer_epoch)?;\n        Ok(Response::new(run(&admitted, verbs::{verb}("
            self.check_rejected_replacements(
                "suspension", "data directory reads go directly to their evidence route", dispatch, (scope + dispatch,))
        for verb in ("retained_footprint", "logical_census"):
            dispatch = f"let backend = self.heads(&admitted, None)?;\n        Ok(Response::new(run(&admitted, verbs::{verb}("
            self.check_rejected_replacements(
                "suspension", "data directory reads go directly to their evidence route", dispatch,
                (scope + dispatch, dispatch.replace("None", "body.writer_epoch")))
        self.check_rejected_replacements(
            "suspension", "data directory reads go directly to their evidence route",
            "Admitted::of(&request)?;\n        Ok(Response::new(verbs::capabilities()))",
            ("Admitted::of(&request)?;\n        self.heads(&Admitted::of(&request)?, None)?;\n        Ok(Response::new(verbs::capabilities()))",))
        manifest = RULES / "suspension.json"
        forbid_check = next(
            check for check in json.loads(manifest.read_text())["checks"]
            if "the adapter does not persist or decode wire-encoded retry receipts" in check.get("forbid", {})
        )
        relative, = forbid_check["paths"]
        source = (ROOT / relative).read_text()
        anchor = "fn render_terminal_replay("
        self.assertEqual(source.count(anchor), 1)
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            target = root / relative
            target.parent.mkdir(parents=True)
            trial = root / "suspension.json"
            trial.write_text(json.dumps({"checks": [{"paths": [relative], "forbid": forbid_check["forbid"]}]}))
            target.write_text(source)
            self.assertEqual(check_shell(root, trial), [])
            target.write_text(source.replace(anchor, "let _ = decode_reply; " + anchor, 1))
            failures = check_shell(root, trial)
            self.assertEqual(len(failures), 1, failures)
            self.assertIn("forbidden the adapter does not persist or decode wire-encoded retry receipts", failures[0])

    def test_suspension_requires_verified_parks_and_fresh_resume_epochs(self):
        for law, original, replacement in (
            ("verification extends only the previous verified head",
             "from <= *verified_through && through >= *verified_through", "through >= *verified_through"),
            ("clearing requires the verified cut and retires the suspended epoch",
             "*verified_through == resume.resumed.position", "true"),
            ("clearing requires the verified cut and retires the suspended epoch",
             "retired_through >= suspension.scope.writer_epoch", "true"),
            ("the resumed epoch must exceed every retired epoch",
             "successor_epoch > *retired_through", "successor_epoch >= *retired_through"),
            ("either parked checkpoint retains a local undropped segment",
             "    let (CheckpointEvidence::Sealed { genesis, .. } | CheckpointEvidence::Committed { genesis, .. }) = &checkpoint.evidence;",
             "    let CheckpointEvidence::Sealed { genesis, .. } = &checkpoint.evidence else { return Ok(None) };"),
            ("resume clears at the verified park before waking",
             "StandingEvent::BeginResume { expected_head, retire_through }",
             "StandingEvent::BeginResume { expected_head, retire_through: 0 }"),
            ("dropping covered segments honours suspension retention",
             "drop_covered_with(&coverage, roots.as_ref(), database.drop_limit(),",
             "drop_covered_with(&coverage, roots.as_ref(), Lsn(u64::MAX),"),
            ("dropping covered segments honours suspension retention",
             "writes.drop_admitted_history(log, &segment, end, checkpoint).await\n        }).await;",
             "let _ = writes.drop_admitted_history(log, &segment, end, checkpoint).await?;\n"
             "            Ok(DropDisposition::Dropped)\n        }).await;"),
            ("a suspended scan starts at or above the fence",
             "retry_from.unwrap_or_else(|| self.database.drop_limit().0).max(fence.position)",
             "retry_from.unwrap_or_else(|| self.database.drop_limit().0)"),
            ("dropping segments checks both root coverage and the release limit",
             "coverage.through.min(through)", "coverage.through"),
            ("a non erasure keeps the earliest recorded position and freezes the verified head",
             "|at| at.min(position)", "|at| at.max(position)"),
            ("a non erasure increments the incident metric and names its position",
             'self.database.options.incidents.record(rtdb_observe::Incident::new(\n                    crate::incidents::SUSPENSION_NON_ERASE_RECORD_TOTAL,\n                    crate::errors::SUSPENSION_NON_ERASE_RECORD.name,\n                    format!("The record at {} commits more than erasure under a suspension", lsn.0),\n                ).with_database(self.database.options.database.to_string()));', ""),
            ("the cold restore refuses a head changed since admission",
             "registers.begin_restore(&log.db, expected, retry, scope.predecessor_epoch)",
             "registers.begin_restore(&log.db, log.head().await?.version, retry, scope.predecessor_epoch)"),
        ):
            self.check_rejected_replacements("suspension", law, original, (replacement,))

    def test_covered_drop_does_not_forget_a_segment_still_needed(self):
        self.check_rejected_replacements(
            "seat-roll", "a covered drop advances only through full tail segments and forgets the successful drops",
            "DropDisposition::StillNeeded => break,", ("DropDisposition::StillNeeded => dropped.push(segment.id),",),
        )

    def test_suspension_scan_retries_gaps_without_releasing_an_unread_range(self):
        for law, original, replacement in (
            ("a suspended scan starts at or above the fence",
             "retry_from.unwrap_or_else(|| self.database.drop_limit().0).max(fence.position)",
             "retry_from.unwrap_or_else(|| self.database.drop_limit().0)"),
        ):
            self.check_rejected_replacements("suspension", law, original, (replacement,))

    def test_suspension_checks_bound_calls_but_allows_erases_and_tallies(self):
        for law, original, replacement in (
            ("reads check the writer scope after capturing each chunk",
             "let snapshot = reading.monotonic.now();\n                reading.bound_scope_after_snapshot(snapshot).await?;",
             "reading.bound_scope().await?;"),
            ("reads check the writer scope after capturing each chunk",
             "\n    async fn read(&self, request: ReadRequest) -> Outcome<AdapterRead> {",
             "\n    pub(crate) async fn read(&self, request: ReadRequest) -> Outcome<AdapterRead> {"),
            ("a read publishes its delivery view only for a page that passed its checked read",
             "let read = reading.checked_read(request).await?;",
             "let read = reading.read(request).await?;"),
            ("a read publishes its delivery view only for a page that passed its checked read",
             "                    if page.is_ok() {\n",
             "                    if true {\n"),
            ("changes check the writer scope before polling and after capturing the page",
             "let snapshot = self.opened.monotonic.now();\n        let lapsed = interests_lapsed(request.interests, Some(snapshot)).await;",
             "let lapsed = Vec::new();"),
            ("erases check the writer scope before dispatch",
             "self.bound_scope().await?;\n        self.erase_status_bound(request).await",
             "self.erase_status_bound(request).await"),
            ("typed erases check the writer scope before dispatch",
             "self.bound_scope().await?;\n        self.submit_bound(writer, request, wire_bytes).await",
             "self.submit_bound(writer, request, wire_bytes).await"),
            ("erase tallies may pass but puts are commits",
             "| Effect::CountGroup { .. } => false,",
             "=> false,\n            Effect::CountGroup { .. } => true,"),
            ("erase tallies may pass but puts are commits",
             "Effect::Put { .. } | Effect::Delete { .. } => true,",
             "Effect::Put { .. } => false, Effect::Delete { .. } => true,"),
            ("a transaction's metadata commits beyond erasure",
             "if !tx.metadata().is_empty() {\n        return true;", "if false {\n        return true;"),
            ("erase tallies may pass but puts are commits",
             "Effect::EraseIid { .. } | Effect::EraseVersions { .. } | Effect::FamilyErase { .. }\n        | Effect::CountGroup { .. } => false,",
             "Effect::EraseIid { .. } | Effect::EraseVersions { .. }\n        | Effect::CountGroup { .. } => false,\n        Effect::FamilyErase { .. } => true,"),
        ):
            self.check_rejected_replacements("suspension", law, original, (replacement,))

    def test_a_granted_erasure_passes_a_suspended_scope_only_under_erase_rights(self):
        law = "a granted erasure passes a suspended scope only under erase rights"
        kind = "RequestKind::Erasure if erases => RequestKind::Erasure,\n        _ => RequestKind::Write,"
        self.check_rejected_replacements(
            "suspension", law, kind,
            # A granted erase-only submit whose grant lacks erase rights would pass the suspended scope;
            ("RequestKind::Erasure => RequestKind::Erasure,\n        _ => RequestKind::Write,",
             # every granted transaction, writes included, would pass it.
             "RequestKind::Erasure if erases => RequestKind::Erasure,\n        _ => RequestKind::Erasure,"),
        )
        for original, replacement in (
            # The grant's rights are ignored: a grant without erase rights erases.
            ("self.require_scope_admitting(epoch, None, granted_kind(request, erases)).await",
             "self.require_scope_admitting(epoch, None, granted_kind(request, true)).await"),
            # The granted order checks the write kind's scope: a suspension blocks the granted erasure.
            ("self.require_granted_scope(request, epoch, erases).await?;", "self.require_scope(epoch).await?;"),
            # The adapter's grant is dropped on the way to the decision, or a serving grant erases.
            ("erases: grant.erases }", "erases: true }"),
            ("TransactionOrder::Granted { epoch: *epoch, expiry: *expiry, erases: false },",
             "TransactionOrder::Granted { epoch: *epoch, expiry: *expiry, erases: true },"),
        ):
            self.check_rejected_replacements("suspension", law, original, (replacement,))
        self.check_rejected_replacements(
            "suspension", "a granted shard erasure passes a suspended scope only under erase rights",
            "granted_kind(&transact, grant.erases);", ("granted_kind(&transact, true);",),
        )
        epoch_only = "rtdb_tx::request::RequestKind::Erasure => self.require_epoch(db, current_epoch, writer_epoch),"
        self.check_rejected_replacements(
            "suspension", "a suspended scope admits the erasure kind on its epoch alone", epoch_only,
            # Erasure still refused while suspended (the defect), or its epoch unchecked.
            ("rtdb_tx::request::RequestKind::Erasure => self.require_scope(db, current_epoch, writer_epoch),",
             "rtdb_tx::request::RequestKind::Erasure => Ok(()),"),
        )
        self.check_rejected_replacements(
            "suspension", "a suspended scope admits the erasure kind on its epoch alone",
            "_ => self.require_scope(db, current_epoch, writer_epoch),",
            ("_ => self.require_epoch(db, current_epoch, writer_epoch),",),
        )
        self.check_rejected_replacements(
            "suspension", "an ungranted scope check is the write kind",
            "self.require_scope_admitting(writer_epoch, pool, rtdb_tx::request::RequestKind::Write).await",
            # Every scoped call, a write's included, would pass a suspended scope.
            ("self.require_scope_admitting(writer_epoch, pool, rtdb_tx::request::RequestKind::Erasure).await",),
        )
        for original, replacement in (
            # A capability without the write right would carry erase rights;
            ("erases: cap.rights().contains(Right::Write),", "erases: true,"),
            # or the grant's expiry would not be the capability's.
            ("expiry: rtdb_value::timestamp::Timestamp(cap.expires_at().as_micros()),",
             "expiry: rtdb_value::timestamp::Timestamp(i64::MAX),"),
        ):
            self.check_rejected_replacements(
                "suspension", "a capability erases under the write right", original, (replacement,))

    def test_an_erasure_s_own_puts_are_classified_by_origin_and_a_client_put_never_is(self):
        law = "an erasure's own puts are classified by their origin and a client put never is"
        for original, replacement in (
            # A client put on a suspended database classified as erasure-derived: a submit with any erase derives;
            ("rtdb_typed::submit::erases_only(&submit.ops, submit.alternative.as_ref());",
             "submit.all_ops().any(|op| matches!(op, Mutation::Erase(_)));"),
            # an otherwise branch derives;
            ("let erase_only = request.otherwise.is_empty() && rtdb_typed::submit::erases_only(",
             "let erase_only = rtdb_typed::submit::erases_only("),
            # or any submit derives.
            ("if !erase_only { return None; }", "let _ = erase_only;"),
            # Held copies derived without a hold.
            ("if submit.all_ops().any(|op| matches!(op, Mutation::Erase(erase) if erase.hold.is_some())) {", "if true {"),
            # Every put in an erase-only record is derived, whatever its table.
            ("!matches!(effect, Effect::Put { table, .. } if derived.contains(table))", "!matches!(effect, Effect::Put { .. })"),
            # The defect: no put is ever derived, so the backstop refuses the erase's change entries and held copies.
            ("effect_commits_beyond_erasure(effect) && !matches!(effect, Effect::Put { table, .. } if derived.contains(table))",
             "effect_commits_beyond_erasure(effect)"),
            # A router state write is erase work only when it taints the very model this record erases.
            ("taint && matched", "taint"),
            ("taint && matched", "matched"),
            (".filter(|effect| !router_taint(effect))", ".filter(|_| true)"),
            # An undecodable request would not fail closed.
            ("let request = tx.canonical_request().and_then(|request| request.decode().ok());",
             "let request = tx.canonical_request().and_then(|request| request.decode().ok()).or_else(|| Some(GuardedWrite::default()));"),
            # A cross-shard share bypasses the classification.
            ("beyond |= tx_commits_beyond_erasure(&tx);", "let _ = tx;"),
        ):
            self.check_rejected_replacements("suspension", law, original, (replacement,))
        self.check_rejected_replacements(
            "suspension", "the scan classifies resolved writes history windows and restores",
            "&& tx_commits_beyond_erasure(&tx)\n    {\n        return Ok(true);",
            ("&& false\n    {\n        return Ok(true);",),
        )

    def test_a_suspended_database_held_for_erase_answers_suspended_never_not_here(self):
        law = "a suspended database held for erase answers suspended, never NotHere"
        for original, replacement in (
            # The defect: a held erase-only seat answers any other use as not held, which ingress maps to NotHere;
            ("return Some(Err(suspended.clone()));", "return None;"),
            # the refusal is swallowed on its way out of the holding;
            ("Ok(Some(InUse { residency: self.me.clone(), db_id, attachment: entered? }))",
             "Ok(entered.ok().map(|attachment| InUse { residency: self.me.clone(), db_id, attachment }))"),
            # or the seat forgets that it is erase-only.
            ("erase_only_refusal(seated.grant, &self.log().database(db.0).db)", "None::<Anomaly>"),
        ):
            self.check_rejected_replacements("suspension", law, original, (replacement,))
        law = "ingress answers a held erase-only seat's suspended refusal, never NotHere"
        for original, replacement in (
            ("if let Some(target) = local()? { return Ok(target); }", "if let Some(target) = local().ok().flatten() { return Ok(target); }"),
            ("Verdict::Accept { .. } => local()?.ok_or_else(not_held),", "Verdict::Accept { .. } => local().ok().flatten().ok_or_else(not_held),"),
        ):
            self.check_rejected_replacements("suspension", law, original, (replacement,))

    def test_a_suspended_submit_exchange_wakes_for_erasure_only_on_an_erase_only_first_submit(self):
        law = "a suspended submit exchange wakes for erasure only on an erase-only first submit"
        for original, replacement in (
            # A write submit wakes a suspended database: every first submit retries for erasure;
            ("rtdb_typed::submit::erases_only(&ops, alternative.as_ref()).then_some(WriterPurpose::Erasure)",
             "Some(WriterPurpose::Erasure)"),
            # or every submit session wakes for erasure from the start;
            ("match ingress.writer(&name, admitted.principal(), admitted.origin(), WriterPurpose::Serving).await {",
             "match ingress.writer(&name, admitted.principal(), admitted.origin(), WriterPurpose::Erasure).await {"),
            # or an erase status bound to a writer epoch wakes for erasure, or one under the database's own authority
            # does not.
            ("let purpose = if body.writer_epoch.is_none() { WriterPurpose::Erasure } else { WriterPurpose::Serving };",
             "let purpose = WriterPurpose::Erasure;"),
            ("let purpose = if body.writer_epoch.is_none() { WriterPurpose::Erasure } else { WriterPurpose::Serving };",
             "let purpose = WriterPurpose::Serving;"),
            # The defect: the refusal stands even for an erase-only submit.
            ("Some(purpose) => ingress.writer(&name, admitted.principal(), admitted.origin(), purpose).await,",
             "Some(_) => Err(error),"),
            # A call bound to a writer epoch, which a suspension admits no more, would wake for erasure.
            ("error.is(&rtdb_value::error::Kind::Conflict(rtdb_value::error::ConflictKind::Suspended)) && writer_epoch.is_none() =>",
             "error.is(&rtdb_value::error::Kind::Conflict(rtdb_value::error::ConflictKind::Suspended)) =>"),
            # The session binds a later submit's database, or the submit read ahead is lost, here or on the relay.
            ("let (name, writer_epoch) = (first.database.clone(), first.writer_epoch);",
             "let (name, writer_epoch) = (String::new(), first.writer_epoch);"),
            ("let mut pending = Some(first);", "let mut pending = None::<SubmitRequest>;"),
            ("let forwarded = async_stream::stream! {\n            yield first;",
             "let forwarded = async_stream::stream! {\n            let _ = first;"),
        ):
            self.check_rejected_replacements("suspension", law, original, (replacement,))
        law = "a submit erases only when it has an operation and every operation of either branch erases"
        for original, replacement in (
            # Any submit containing an erase, a write beside it included, would wake and be admitted for erasure;
            ("every().all(|op| matches!(op, Mutation::Erase(_)))", "every().any(|op| matches!(op, Mutation::Erase(_)))"),
            # the alternative's operations unread;
            ("let every = || ops.iter().chain(on_false);", "let every = || ops.iter();"),
            # an adding condition, or a submit with no operation, taken for erasure;
            ("!adds && every().next().is_some() && ", "every().next().is_some() && "),
            ("!adds && every().next().is_some() && ", "!adds && "),
            # or a primary operation required, which refuses an erase-only alternative (the defect of 8638548935).
            ("!adds && every().next().is_some() && ", "!adds && !ops.is_empty() && "),
        ):
            self.check_rejected_replacements("suspension", law, original, (replacement,))
        law = "the wake and the writer classify erasure by one function"
        for original, replacement in (
            # The defect: the wake requires a primary mutation the writer does not, so an erase-only alternative with no
            # primary mutation is erasure at the writer and never wakes a parked suspended database;
            ("let (ops, alternative) = lower_submit_branches(request).ok()?;",
             "let (ops, alternative) = lower_submit_branches(request).ok().filter(|_| !request.mutations.is_empty())?;"),
            # the wake classifies by a predicate of its own;
            ("rtdb_typed::submit::erases_only(&ops, alternative.as_ref()).then_some(WriterPurpose::Erasure)",
             "(!ops.is_empty() && ops.iter().all(|op| matches!(op, rtdb_typed::submit::Mutation::Erase(_)))).then_some(WriterPurpose::Erasure)"),
            # or reads the frame some other way than the writer's lowering.
            ("let (ops, alternative) = lower_submit_branches(request).ok()?;",
             "let (ops, alternative) = (Vec::new(), None::<rtdb_typed::submit::Alternative>);"),
        ):
            self.check_rejected_replacements("suspension", law, original, (replacement,))
        self.check_rejected_replacements(
            "suspension", "the writer lowers a submit's branches as the wake lowers them",
            "let (ops, alternative) = lower_submit_branches(request)?;",
            # The writer lowers its own branches, which may diverge from the ones the wake classifies.
            ("let (ops, alternative) = (lower_mutations(&request.mutations, &typed_wire::submit_rows(&request.rows)?)?, None);",),
        )

    def test_typed_decisions_refuse_unreadable_versions(self):
        for law, original, replacement in (
            ("typed guards and read-modify-write require the same effective visibility",
             "for row in &rows { self.require_visible(table, row)?; }", ""),
            ("typed guards and read-modify-write require the same effective visibility",
             "self.view.require_label(self.label_column(table), row)?;", ""),
            ("typed guards and read-modify-write require the same effective visibility",
             "self.require_label(self.view.label_column(table), row)", "self.require_label(None, row)"),
            ("typed guards and read-modify-write require the same effective visibility",
             "self.visibility.get(table).map(String::as_str).or_else(|| self.view.view.label_column(table))",
             "self.visibility.get(table).map(String::as_str)"),
            ("a typed submit places the admitted principal scope on the writer decision",
             "self.principal.reader_scope(self.database.name()).for_decision(), &self.cancellation",
             "ReaderScope::Unrestricted.for_decision(), &self.cancellation"),
        ):
            self.check_rejected_replacements("decisions-refuse", law, original, (replacement,))

    def test_sql_queries_filter_and_decisions_refuse_unreadable_versions(self):
        for shell, law, original, replacement in (
            ("queries-filter", "a plain query filters a hidden winning version",
             "Self::Query(scope) => Ok(scope.for_table(governed).admits(label)),",
             "Self::Query(_) => Ok(true),"),
            ("queries-filter", "a plain query skips a hidden winner before emitting its row",
             "if !visible {\n                    return Ok(());\n                }", ""),
            ("queries-filter", "restricted table reads use the partition visibility resolver",
             "let accelerate = scan.nullness.is_empty() && !database.is_shared() && !restricted;",
             "let accelerate = scan.nullness.is_empty() && !database.is_shared();"),
            ("decisions-refuse", "a decision refuses a hidden winning version",
             "Self::Decision(visibility) => visibility.require(governed, label).map(|()| true),",
             "Self::Decision(_) => Ok(false),"),
            ("decisions-refuse", "SQL mutation resolution opens decision reads",
             "ReadSettings::at(time, timezone).for_decision(visibility.clone()),", "ReadSettings::at(time, timezone),"),
            ("decisions-refuse", "a restricted decision inspects winners before content pruning",
             "self.visibility.requires_inspection() || columns.has_redacted_assertions()", "columns.has_redacted_assertions()"),
            ("decisions-refuse", "a SQL read recorded in an OCC claim uses decision visibility",
             "let settings = settings.for_decision(scope.for_decision());", "let settings = ReadSettings { reader_scope: scope, ..settings };"),
        ):
            self.check_rejected_replacements(shell, law, original, (replacement,))

    def test_native_decisions_refuse_unreadable_versions(self):
        for law, original, replacement in (
            ("a native point guard checks version visibility before deciding",
             "require_version(visibility, rows.meta(), table, version)?;\n                }",
             "let _ = version;\n                }"),
            ("an OCC conflict checks visibility before judging changes in the history",
             "require_version(visibility, rows.meta(), table, version)?;\n        }",
             "let _ = version;\n        }"),
            ("native transactions carry the admitted principal scope",
             "ports.principal.reader_scope(ports.database.name()).for_decision()",
             "rtdb_value::labels::DecisionVisibility::unrestricted()"),
        ):
            self.check_rejected_replacements("decisions-refuse", law, original, (replacement,))

    def test_scoped_delivery_checks_the_captured_page_with_the_conservative_lease(self):
        for shell, law, original, replacement in (
            ("suspension", "reads check the writer scope after capturing each chunk",
             "reading.bound_scope_after_snapshot(snapshot).await?;", ""),
            ("suspension", "changes check the writer scope before polling and after capturing the page",
             "let (advances, invalid) = self.witness_advances(request.interests, witness_head).await;\n"
             "        let snapshot = self.opened.monotonic.now();\n"
             "        let lapsed = interests_lapsed(request.interests, Some(snapshot)).await;",
             "let snapshot = self.opened.monotonic.now();\n"
             "        let lapsed = interests_lapsed(request.interests, Some(snapshot)).await;\n"
             "        let (advances, invalid) = self.witness_advances(request.interests, witness_head).await;"),
            ("suspension", "writer scope is checked against the held admission and the live writer seat",
             "let admission = self.seat.admission.suspension;",
             "let admission = WriterAdmission::Serving { retired_through: 0 };"),
            ("suspension", "writer scope is checked against the held admission and the live writer seat",
             "seat.writer.observe_head(log).await", "cached_head(log).await"),
            ("seat-roll", "the segment lease checks monotonic elapsed time and both fence signals",
             "elapsed.checked_add(margin)? < quiet", "elapsed < quiet"),
            ("seat-roll", "the segment lease checks monotonic elapsed time and both fence signals",
             "rate_drift_ms.saturating_add(1)", "rate_drift_ms"),
            ("seat-roll", "only a quorum-acknowledged nonempty append publishes its send time",
             "*last = (*last).max(Some(sent));", "*last = (*last).max(Some((self.runtime_now)()));"),
            ("scoped-delivery", "a park invalidates the segment lease before sending its voluntary fence",
             "seat.stand().mark_fenced();\n            let (fenced, recovered)",
             "let (fenced, recovered)"),
            ("scoped-delivery", "a move invalidates the segment lease before sending its voluntary fence",
             "seat.stand().mark_fenced();\n            let (end, _)", "let (end, _)"),
            ("scoped-delivery", "the read handoff still checks its custody delivery grant",
             "handoff(&egress, grant.into_transport(), cutoff.clone())?;\n                }\n                yield reply;",
             "}\n                yield reply;"),
            ("scoped-delivery", "the read handoff still checks its custody delivery grant",
             "service.check_read(&admitted, &database)?;\n                    handoff(", "handoff("),
            ("scoped-delivery", "the read handoff still checks its custody delivery grant",
             "handoff(&egress, grant.into_transport(), cutoff.clone())?;\n            }\n            yield first;",
             "}\n            yield first;"),
        ):
            self.check_rejected_replacements(shell, law, original, (replacement,))

    def test_declared_loss_waits_before_taking_either_turn_and_reuses_the_deadline(self):
        for law, original, replacement in (
            ("a declared loss derives its quiet window from the keepers' required limits",
             "QuietWindow::from_limits(self.own.limits)", "Ok(QuietWindow::from_millis(0))"),
            ("a loss waits out its quiet window on the monotonic clock",
             "self.monotonic.sleep(quiet.duration()).await;", ""),
            ("a declared loss awaits the quiet window before birthing its successor and sealing the lost head",
             "self.heads.await_quiet(db).await?;", ""),
            ("a declared loss checks confirmed operator evidence before sealing",
             "decide::check_loss_evidence(evidence)?;", ""),
        ):
            self.check_rejected_replacements("scoped-delivery", law, original, (replacement,))

    def test_a_log_tier_refuses_a_writer_silence_other_than_the_keepers_non_zero_q(self):
        law = "a log tier takes only the keepers' non-zero q as its writer silence"
        for original, replacement in (
            # Drop the equality: a writer silence other than the keepers' q is accepted.
            ("if config.quiet.as_millis() != u128::from(quiet_ms) || quiet_ms == 0 {", "if quiet_ms == 0 {"),
            # Drop the non-zero check: a zero q (and so a zero writer silence) is accepted.
            ("if config.quiet.as_millis() != u128::from(quiet_ms) || quiet_ms == 0 {",
             "if config.quiet.as_millis() != u128::from(quiet_ms) {"),
        ):
            self.check_rejected_replacements("scoped-delivery", law, original, (replacement,))

    def test_page_values_cannot_survive_in_children_or_stale_statistics(self):
        redacted = ("let batch = RecordBatch::try_new(schema, columns).map_err(invalid)?;\n"
                    "    EventBatch::new(batch.clone())?;")
        statistic = "let leaf = rtdb_format::columns_for_event_page(&batch, calculate_blooms, seed)?;"
        for law, original, replacement in (
            ("nonnull operation children receive only surviving offsets",
             "let child = rtdb_columnar::kernel::take_from_array(op.child(id).as_ref(), &UInt32Array::from(rows), memory)?;\n"
             "        Ok(Arc::clone(child.array()))",
             "Ok(Arc::clone(op.child(id)))"),
            ("a slot drops its operation payload and blanks its entity key",
             "if *slotted { &[][..] } else { keys.value(row) }", "keys.value(row)"),
            ("a slot drops its operation payload and blanks its entity key",
             "let slotted: Vec<bool> = kinds.iter().map(Option::is_some).collect();",
             "let slotted: Vec<bool> = kinds.iter().map(|kind| *kind == Some(Slot::Erased)).collect();"),
            ("nonnull operation children receive only surviving offsets",
             "rows.push(if slot.is_some() { 0 } else {", "rows.push(if slot == &Some(Slot::Erased) { 0 } else {"),
            ("redaction selects non erase versions by their full coordinates",
             "let kind = slot(header.iid, header.system_from, header.ordinal());",
             "let kind = slot(header.iid, header.system_from, 0);"),
            ("redaction selects non erase versions by their full coordinates",
             "if header.op == EventOp::Erase { continue; }", ""),
            ("document statistics are rebuilt on the redacted batch",
             redacted + "\n    " + statistic, statistic + "\n    " + redacted),
            ("the metadata leaf takes the patched block statistics",
             "columns: LeafColumns::new(leaf.clone())", "columns: LeafColumns::new(Vec::new())"),
        ):
            self.check_rejected_replacements("page-values", law, original, (replacement,))

    def test_page_values_keep_block_layout_and_discard_old_sketches(self):
        for law, original, replacement in (
            ("the rebuilt block uses the original schema and both footer lengths",
             "encode_padded_page(schema.as_ref(), &redaction.batch, metadata_length, body_length)",
             "encode_padded_page(schema.as_ref(), &redaction.batch, metadata_length, body_length + 8)"),
            ("the rebuilt page pads the new bytes with zeros", "block.resize(metadata_end + body_end, 0);",
             "block.extend_from_slice(&original_body);"),
            ("patched run index metadata discards old sketches", "file.write_run_index(&directory, Vec::new())",
             "file.write_run_index(&directory, previous_sketches)"),
        ):
            self.check_rejected_replacements("page-values", law, original, (replacement,))

    def test_sealed_changes_enforce_hold_floor_masking_and_exact_seals(self):
        for law, original, replacement in (
            ("sealed hold confirmation checks quarantine, disposal, retained end root, settled terminal decision, keeper-witnessed hold deadline, and frozen restorable floor",
             "if now.lower() >= retain_until {", "if now.upper() >= retain_until {"),
            ("opening a sealed changes reader confirms the hold before opening the closing root",
             "let hold = self.confirm_sealed_hold(reader, pool, database).await?;",
             "let hold = self.confirm_sealed_hold(reader, pool, database).await.ok().unwrap();"),
            ("opening a sealed reader refreshes erase and custody ledgers afresh",
             "database.erasure_work().refresh_ledgers_now().await?;",
             "let _ = database.erasure_work();"),
            ("cursors strictly below the pinned floor expire before reading history",
             "if after < min_floor {", "if after > 0 && after < min_floor {"),
            ("erased puts and deletes are masked before projection and paging",
             "StoredOperation::Put(_) | StoredOperation::Delete | StoredOperation::Redacted if hidden(event) => continue,",
             "StoredOperation::Put(_) if hidden(event) => continue,"),
            ("sealed changes read refuses above terminal, enforces the pinned floor, attaches Exact seals, and re-confirms hold and auth before replying",
             "self.heads.access.confirm_sealed_hold(reader, &pool, id).await.map_err(sealed_error)?;",
             "let _ = (reader, &pool, id);"),
            ("sealed changes read refuses above terminal, enforces the pinned floor, attaches Exact seals, and re-confirms hold and auth before replying",
             "&request, self.sealed.pinned_floor().position)",
             "&request, 0)"),
            ("sealed changes read refuses above terminal, enforces the pinned floor, attaches Exact seals, and re-confirms hold and auth before replying",
             "if request.after > terminal {",
             "if request.after > terminal && false {"),
            ("sealed changes read refuses above terminal, enforces the pinned floor, attaches Exact seals, and re-confirms hold and auth before replying",
             "if self.sealed_read_scope(id).await? != (pool, scope) {",
             "if false {"),
            ("sealed changes read refuses above terminal, enforces the pinned floor, attaches Exact seals, and re-confirms hold and auth before replying",
             "page.sealed = Some(sealed_exactly(exact, &cut)?);",
             "let _ = (exact, &cut);"),
            ("sealed change page validation requires an Exact seal with inline genesis for positive cuts",
             "seal_kind(page.sealed.as_ref(), proto::SealKind::Exact)?;",
             "seal_kind(page.sealed.as_ref(), proto::SealKind::Covering)?;"),
            ("production node attaches sealed changes reader from the configured writer storage",
             "pool.clone(), databases.opener().clone(),",
             "pool.clone(), opener.clone(),"),
        ):
            self.check_rejected_replacements("sealed-changes", law, original, (replacement,))

    def test_control_reports_the_matching_file_and_line(self):
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            path = root / "driver.rs"
            path.write_text("let next = fold::step(state);\nlet invalid = cut + 1;\n")
            manifest = root / "driver.json"
            manifest.write_text(json.dumps({"checks": [{
                "paths": ["*.rs"],
                "require": {"fold decision": r"\bfold::step\b"},
                "forbid": {"cut arithmetic": r"\bcut\s*\+"},
            }]}))
            self.assertEqual(check_shell(root, manifest), ["driver.rs:2: driver: forbidden cut arithmetic"])
            path.write_text("let next = fold::step(state);\n")
            self.assertEqual(check_shell(root, manifest), [])
            path.write_text("let next = state;\n")
            self.assertEqual(check_shell(root, manifest), ["driver: missing fold decision in *.rs"])

    def test_a_terminal_head_cannot_keep_live_slots_or_discard_the_frozen_fired_index(self):
        self.check_rejected_replacements(
            "row-deadline-head",
            "terminal and split heads expose the frozen fired index",
            "Self::Frozen { through: *end, fired: roots.fired }",
            ("Self::Open(roots)", "Self::Frozen { through: *end, fired: None }"),
        )

    def test_a_row_deadline_fire_cannot_remove_the_pending_slot_at_publication(self):
        self.check_rejected_replacements(
            "row-deadline-head",
            "firing replaces the armed slot with the same event still pending",
            "*slot = Slot::FiredPending(fired);",
            ("self.0.remove(role);", ""),
        )
        self.check_rejected_replacements(
            "row-deadline-head",
            "the fired slot is included in the prepared index roots",
            "self.stage_rows(roots, BTreeMap::from([(row.clone(), slots)])).await?",
            ("self.stage_rows(roots, BTreeMap::from([(row.clone(), Slots::default())])).await?",),
        )
        self.check_rejected_replacements(
            "row-deadline-head",
            "the row due notice shares the fired roots' head CAS",
            "self.compare_row_deadline_roots(observed, next).await",
            ("Ok(observed)",),
        )
        self.check_rejected_replacements(
            "row-deadline-head",
            "the pool feed derives row due changes from the committed fired root in the head annex",
            "return FeedChangeKind::RowDue { fired_root };",
            ("",),
        )

    def test_a_custody_duty_keeps_its_wake_separate_from_erasable_payload(self):
        shell = "row-deadline-head"
        placement = "a custody duty's rows use its placed key and have no lifetime (R63)"
        separation = "only the duty wake owns the deadline and only the payload carries units and bytes (R63)"
        completion = "a duty completion guards the observed wake at its read cut (R63)"
        for law, original, mutants in (
            (placement, "place_by: Some(PlaceBy::place()),", ("place_by: None,",)),
            (placement, "id, place: self.place.clone(), units, valid: ValidTime::ALWAYS, expires: None, columns,",
             ("id, place: vec![0], units, valid: ValidTime::ALWAYS, expires: None, columns,",
              "id, place: self.place.clone(), units, valid: ValidTime::ALWAYS, expires: Some(0), columns,")),
            (separation, "row_key(&self.place, &wake)", ("row_key(&self.place, &body)",)),
            (separation, "row(wake, BTreeSet::new(), BTreeMap::new()),", ("row(wake, units.clone(), BTreeMap::new()),",)),
            (separation, "row(body, units, BTreeMap::from", ("row(body, BTreeSet::new(), BTreeMap::from",)),
            (completion, "Guard::Unchanged { predicate: self.predicate([id]), since }",
             ("Guard::Absent { predicate: self.predicate([id]) }",)),
            ("a duty enrollment arms in the same submission arm as both puts (R63)",
             "[put(0), put(1), deadline]", ("[put(0), put(1)]", "[put(0), deadline]")),
            ("a duty completion deletes both rows under the observed wake guard (R63)",
             "let mutations = address.row_ids().map(", ("let mutations = [id].map(",)),
        ):
            self.check_rejected_replacements(shell, law, original, mutants)

    def test_an_adapter_submission_commits_only_inside_its_window_on_its_assigned_time(self):
        judged = "a history window refuses an assigned time below not_before as Early and at or past before as Late"
        appended = "a submission's window is judged on its assigned time, and a time outside it is an appended refusal"
        recorded = "an appended submission is recorded at its judged time with its receipt, and a refused one writes nothing"
        for law, original, replacement in (
            (judged, "            if assigned < not_before {\n                Err(WindowViolation::Early)\n            } else {\n                Ok(())\n            }",
             "            if false {\n                Err(WindowViolation::Early)\n            } else {\n                Ok(())\n            }"),
            (judged, "            if assigned >= before {\n                Err(WindowViolation::Late)\n            } else {\n                Ok(())\n            }",
             "            if assigned > before {\n                Err(WindowViolation::Late)\n            } else {\n                Ok(())\n            }"),
            (judged, "} else if assigned >= before {", "} else if false {"),
            (appended, "        if let judge_step::WindowDecision::Outside(side) = judge_step::judge_within(\n            submit\n                .within\n                .map(crate::submit::HistoryWindow::bounds),\n            time.0,\n        ) {",
             "        if let judge_step::WindowDecision::Outside(side) = judge_step::judge_within(\n            submit\n                .within\n                .map(crate::submit::HistoryWindow::bounds),\n            observed.0,\n        ) {"),
            (appended, "            return Ok(Resolution::Append(PreparedBatch {",
             "            return Err(Refusal::OutsideWindow(side.into()));\n            #[allow(unreachable_code)]\n            return Ok(Resolution::Append(PreparedBatch {"),
            (recorded, "position), system_time: batch.time() };", "position), system_time: now };"),
            (recorded, "BatchOutcome::Refused(_) => (Outcome::Refused { error: clock_refused() }, Decided::default()),",
             "BatchOutcome::Refused(_) => return Err(clock_refused()),"),
        ):
            self.check_rejected_replacements("adapter-window", law, original, (replacement,))

    def test_a_submission_s_time_comes_from_time_assign_on_the_keeper_witness(self):
        # Pass A control: assign time from a caller field instead of `rtdb_tx::time::assign`.
        self.check_rejected_replacements(
            "adapter-judge-step",
            "SubmitJudge::judge assigns the submission's time through rtdb_tx::time::assign on the keeper witness",
            "time::assign(previous, witnessed)",
            (
                "Ok::<_, Refusal>(SystemTime::from_persisted(observed).map_err(|_| Refusal::ClockExhausted)?)",
                "time::assign(None, witnessed)",
            ),
        )
        self.check_rejected_replacements(
            "adapter-judge-step",
            "SubmitJudge::judge assigns the submission's time through rtdb_tx::time::assign on the keeper witness",
            "let observed = witnessed.upper();",
            ("let observed = witnessed.lower();",),
        )

    def test_adapter_callers_bind_the_pure_judge_step_functions(self):
        for law, original, replacement in (
            (
                "HistoryWindow::between delegates bound ordering to judge_step::valid_between",
                "crate::judge::judge_step::valid_between(not_before.0, before.0)",
                "true",
            ),
            (
                "HistoryWindow::judge delegates window checking to judge_step::judge_window",
                "crate::judge::judge_step::judge_window(self.bounds(), assigned.0)",
                "Ok(())",
            ),
            (
                "SubmitJudge::judge_at delegates receipt replay and conflict judgement to judge_step::decide_receipt",
                "match judge_step::decide_receipt(receipt_state) {",
                "match judge_step::ReceiptStep::Proceed {",
            ),
            (
                "SubmitJudge::judge_at delegates next position and Timestamp::MAX refusal to judge_step::next_position",
                "judge_step::next_position(head.cut.through.0, head.time.map(|time| time.0))",
                "Some(head.cut.through.0 + 1)",
            ),
            (
                "SubmitJudge::judge_at delegates window short-circuit before guards to judge_step::judge_within",
                "        if let judge_step::WindowDecision::Outside(side) = judge_step::judge_within(\n            submit\n                .within\n                .map(crate::submit::HistoryWindow::bounds),\n            time.0,\n        ) {",
                "        if let judge_step::WindowDecision::Outside(side) = judge_step::WindowDecision::Admitted {",
            ),
            (
                "guard_conflict delegates Unchanged basis ordering to judge_step::check_unchanged_basis",
                "if let Err(predecessor) = judge_step::check_unchanged_basis(predecessor.0, since.0) {",
                "if let Err(predecessor) = Ok::<(), u64>(()) {",
            ),
            (
                "selected delegates primary guard folding to judge_step::fold_guards",
                "judge_step::fold_guards(&checks)",
                "Ok(())",
            ),
            (
                "table_changes delegates readable-window basis retirement to judge_step::retired_basis",
                "if rtdb_typed::judge::judge_step::retired_basis(since.0, after.0, head.system_time.0, window) {",
                "if false {",
            ),
        ):
            self.check_rejected_replacements("adapter-judge-step", law, original, (replacement,))

    def test_collection_aborts_on_missing_evidence_and_requires_reach_before_delete(self):
        root_law = "root object retirement aborts on missing or unreadable evidence and keeps protected roots"
        for original, replacement in (
            ("let objects = placed_roots::root_objects(store.as_ref(), db).await?;",
             "let objects = placed_roots::root_objects(store.as_ref(), db).await.unwrap_or_default();"),
            ("let protected = protected_roots(store.as_ref(), db).await?;",
             "let protected = protected_roots(store.as_ref(), db).await.unwrap_or_default();"),
            ("if let ColdRoot::Root(root) = root && protected.contains(&(root.root_publish.through.0, root.root_publish.root)) {\n            continue;\n        }",
             ""),
        ):
            self.check_rejected_replacements("reverse-birth", root_law, original, (replacement,))

        placed_law = "root object loading aborts on missing or corrupt roots"
        self.check_rejected_replacements(
            "reverse-birth", placed_law,
            "let image = RootObject::decode(&store.read_object(&key, ObjectRead::Whole).await?)?.image()?;",
            ("let Ok(bytes) = store.read_object(&key, ObjectRead::Whole).await else { continue }; let Ok(image) = RootObject::decode(&bytes).and_then(|o| o.image()) else { continue };",),
        )
        ranking_keeps = "root ranking keeps registered, fork-edge, birth-referenced and pinned roots"
        for original in (
            "} else if coord.is_some_and(|(at, digest)| input.roots.live.contains(&(input.database, at, digest))) {",
            "} else if coord.is_some_and(|c| input.fork_edge_roots.contains(&c)) {",
            "} else if coord.is_some_and(|c| input.birth_roots.contains(&c)) {",
            "} else if coord.is_some_and(|c| input.pinned_roots.contains(&c)) {",
        ):
            self.check_rejected_replacements("reverse-birth", ranking_keeps, original, ("} else if false {",))
        for original, replacement in (
            ("live: registry.walked().map(|&(through, digest)| (db, through, digest)).collect(),", "live: BTreeSet::new(),"),
            ("        fork_edge_roots,\n        birth_roots,\n", "        fork_edge_roots: BTreeSet::new(),\n        birth_roots: BTreeSet::new(),\n"),
            (".filter_map(|(key, decision)| decision.may_delete().then_some(key))", ".map(|(key, _)| key)"),
        ):
            self.check_rejected_replacements("reverse-birth", root_law, original, (replacement,))

        head_match = (
            "match self.storage.store().head_fresh(&ObjectKey::new(name)?).await {\n"
            "                        Err(StorageError::MissingObject(_)) => {}\n"
            "                        Ok(_) => { emptied = false; break; }\n"
            "                        Err(error) => return Err(error.into()),\n"
            "                    }"
        )
        self.check_rejected_replacements(
            "reverse-birth",
            "puncture_retired aborts on unreadable keyring or head evidence before retiring a keyring",
            head_match,
            (head_match.replace("Err(error) => return Err(error.into()),", "Err(_) => {}"),),
        )

        puncture_delete_match = (
            "match self.storage.units().puncture_object(key, seal).await {\n"
            "                Ok(()) => KeyringCollection::PuncturedObjects,\n"
            "                Err(StorageError::KeyPunctured { .. } | StorageError::UnitKeyMissing { .. }) => KeyringCollection::RecordedRetirement,\n"
            "                Err(error) => return Err(error.into()),\n"
            "            }"
        )
        for original, replacement in (
            (puncture_delete_match, puncture_delete_match.replace("Err(error) => return Err(error.into()),", "Err(_) => {}")),
            ("Some(seal) => self.unshared(family, db, vec![(key.clone(), Some(seal))]).await?.into_iter().next().and(Some(seal)),",
             "Some(seal) => Some(seal),"),
            ("require_regional_collection(ring, collection, regions)?;",
             "let _ = require_regional_collection(ring, collection, regions);"),
        ):
            self.check_rejected_replacements(
                "reverse-birth",
                "puncture_then_delete aborts on unreadable unshared or puncture evidence before deleting",
                original,
                (replacement,),
            )
        self.check_rejected_replacements(
            "reverse-birth",
            "orphan and disposal puncture wait for the checked keyring alias decision",
            "if let Some(seal) = punctured {\n            let collection = match self.storage.units().puncture_object",
            ("if let Some(seal) = seal {\n            let collection = match self.storage.units().puncture_object",),
        )

        current_root_match = (
            "Err(rtdb_blob::error::Error::MissingObject(_)) => return Ok(false),\n"
            "            Err(error) => return Err(error.into()),"
        )
        self.check_rejected_replacements(
            "reverse-birth",
            "current root object read aborts on unreadable storage or decode errors",
            current_root_match,
            (current_root_match.replace("Err(error) => return Err(error.into()),", "Err(_) => return Ok(false),"),),
        )
        self.check_rejected_replacements(
            "reverse-birth",
            "retirement refreshes roots and checks other readers before deleting",
            "match family.decide(db, &key, at, &no_claims, false, ReachReaders::OtherThan(db)).await? {",
            ("match family.decide(db, &key, at, &no_claims, false, ReachReaders::OtherThan(db)).await.unwrap_or(RemovalDecision::Delete) {",),
        )

    def test_pass_d_reclaim_kernel_removal_ranking_disposal_and_condemned_series(self):
        removal_law = "decide_object_removal deletes only when no kept root reaches the object and aborts on missing evidence"
        reach_check = "let reached = if coverage_known && !unsettled { reach(reach_evidence, database, key, readers)? } else { None };"
        self.check_rejected_replacements(
            "reverse-birth",
            removal_law,
            reach_check,
            (
                "let reached = None;",
                reach_check.replace("reach(reach_evidence, database, key, readers)?", "reach(reach_evidence, database, key, readers).ok().flatten()"),
            ),
        )

        pure_reach_law = "pure reach aborts on missing member roots, root objects, or birth catalog evidence"
        for original, replacement in (
            ("let roots = self.member_roots.get(&member).ok_or(MissingEvidence::MemberRoots(member))?;",
             "let Some(roots) = self.member_roots.get(&member) else { return Ok(false); };"),
            ("let objs = self.root_objects.get(root).ok_or(MissingEvidence::RootObjects(*root))?;",
             "let Some(objs) = self.root_objects.get(root) else { continue; };"),
            ("let objs = self.birth_historical_objects.get(&root).ok_or(MissingEvidence::BirthHistoricalObjects(root))?;",
             "let Some(objs) = self.birth_historical_objects.get(&root) else { return Ok(false); };"),
        ):
            self.check_rejected_replacements("reverse-birth", pure_reach_law, original, (replacement,))

        ranking_law = "rank_root_objects withholds own-root keep reasons only when both FinalRetirement and CheckedEnding hold"
        withheld = (
            "let own_roots_withheld = kernel_step::own_roots_withheld(\n"
            "        input.has_final_retirement,\n"
            "        input.checked_ending.is_some_and(|ending| ending.database == input.database),\n"
            "    );"
        )
        self.check_rejected_replacements(
            "reverse-birth",
            ranking_law,
            withheld,
            (
                "let own_roots_withheld = input.has_final_retirement;",
                "let own_roots_withheld = input.checked_ending.is_some_and(|ending| ending.database == input.database);",
                withheld.replace("input.has_final_retirement,", "true,"),
            ),
        )

        retention_law = "disposal_verdict enforces drop retention holds strictly on keeper-witnessed lower bounds"
        lower_check = "Some(lower) if lower >= until => None,"
        self.check_rejected_replacements(
            "disposal-tombstone",
            retention_law,
            lower_check,
            (
                "Some(lower) if lower + 1 >= until => None,",
                "Some(_) => None,",
            ),
        )
        self.check_forbidden_replacements(
            "disposal-tombstone",
            "disposal_verdict never reads a local clock",
            "let db = evidence.ending.database;",
            ("let _ = std::time::SystemTime::now();\n    let db = evidence.ending.database;",),
        )

        gone_law = "disposal_verdict yields Gone only with complete swept evidence and no active holds"
        swept = (
            "let swept = facts.tombstone_present\n"
            "        && (facts.coverage_known || skips_coverage)\n"
            "        && !facts.has_root_objects\n"
            "        && !facts.has_root_register\n"
            "        && !facts.remaining_objects\n"
            "        && !facts.lineage_holds\n"
            "        && facts.progress_swept\n"
            "        && facts.ledger_swept;\n"
            "    if !swept {\n"
            "        return Disposal::Sweep;\n"
            "    }"
        )
        self.check_rejected_replacements(
            "disposal-tombstone",
            gone_law,
            swept,
            (
                swept.replace("        && (facts.coverage_known || skips_coverage)\n", ""),
                swept.replace("        && !facts.has_root_objects\n", ""),
                swept.replace("        && !facts.has_root_register\n", ""),
                swept.replace("        && !facts.remaining_objects\n", ""),
                swept.replace("        && !facts.lineage_holds\n", ""),
                swept.replace("        && facts.progress_swept\n", ""),
                swept.replace("        && facts.ledger_swept;\n", ";\n"),
                swept.replace("if !swept {\n        return Disposal::Sweep;\n    }", ""),
            ),
        )
        self.check_rejected_replacements(
            "disposal-tombstone",
            gone_law,
            "if facts.has_fork_staging_writers {\n        return Disposal::AwaitForkStaging;\n    }",
            ("",),
        )

        series_law = "CondemnedSeries has a private field and only a module-private from_gone constructor"
        self.check_rejected_replacements(
            "disposal-tombstone",
            series_law,
            "fn from_gone(database: Uuid) -> Self {",
            ("pub fn from_gone(database: Uuid) -> Self {",),
        )
        self.check_forbidden_replacements(
            "disposal-tombstone",
            "CondemnedSeries cannot expose a public field",
            "pub struct CondemnedSeries(SpaceId);",
            ("pub struct CondemnedSeries(pub SpaceId);",),
        )
        self.check_forbidden_replacements(
            "disposal-tombstone",
            "CondemnedSeries cannot expose a public constructor",
            "pub fn space(&self) -> SpaceId {\n        self.0\n    }",
            (
                "pub fn space(&self) -> SpaceId {\n        self.0\n    }\n\n    pub fn new(id: SpaceId) -> Self {\n        Self(id)\n    }",
            ),
        )
        self.check_forbidden_replacements(
            "disposal-tombstone",
            "CondemnedSeries cannot expose a public constructor",
            "/// Stateless verdict recomputed",
            ("pub fn make_condemned(id: SpaceId) -> CondemnedSeries { CondemnedSeries(id) }\n\n/// Stateless verdict recomputed",),
        )
        gone_arm = "kernel_step::Disposal::Gone => DisposalVerdict::Gone(CondemnedSeries::from_gone(db)),"
        self.check_rejected_replacements(
            "disposal-tombstone",
            "the Gone branch mints the database's CondemnedSeries",
            gone_arm,
            ("kernel_step::Disposal::Gone => DisposalVerdict::Sweep,",),
        )
        sweep_arm = "kernel_step::Disposal::Sweep => DisposalVerdict::Sweep,"
        self.check_forbidden_replacements(
            "disposal-tombstone",
            "CondemnedSeries has no second construction site in disposal",
            sweep_arm,
            (
                "kernel_step::Disposal::Sweep => DisposalVerdict::Gone(CondemnedSeries::from_gone(db)),",
                "kernel_step::Disposal::Sweep => DisposalVerdict::Gone(CondemnedSeries(SpaceId::catalog(db.into()))),",
            ),
        )

    def test_pass_d_reclaim_kernel_laws_five_through_eight(self):
        # Law (5): only Known-unreachable is reclaimed; uncertified ranges project to Unknown and Unknown is Keep.
        self.check_rejected_replacements(
            "reverse-birth",
            "decide_object_removal deletes only when no kept root reaches the object and aborts on missing evidence",
            "kernel_step::Removal::KeepUnknownCoverage => RemovalDecision::Keep(KeepReason::UnknownCoverage),",
            ("kernel_step::Removal::KeepUnknownCoverage => RemovalDecision::Delete,",),
        )
        self.check_rejected_replacements(
            "reverse-birth",
            "uncertified generation ranges project to Unknown",
            "if after < certified_prefix || after > through {\n        return false;\n    }",
            ("if after < certified_prefix || after > through {\n        return true;\n    }",),
        )
        self.check_rejected_replacements(
            "reverse-birth",
            "uncertified generation ranges project to Unknown",
            "    covered == through - after\n",
            ("    covered + 1 >= through - after\n",),
        )

        # Law (6): every EndKind awaits its coverage before Retire, and only Unborn and UnsealedFork (end == inherited cut) skip it.
        cov_law = "every EndKind awaits its coverage before Retire and only Unborn and UnsealedFork skip it"
        for original, replacement in (
            ("EndingStep::Dropped | EndingStep::Lost(_) => false,",
             "EndingStep::Dropped => true,\n        EndingStep::Lost(_) => false,"),
            ("EndingStep::Dropped | EndingStep::Lost(_) => false,",
             "EndingStep::Dropped => false,\n        EndingStep::Lost(_) => true,"),
            ("EndingStep::UnsealedFork { end_position, inherited_cut } => end_position == inherited_cut,",
             "EndingStep::UnsealedFork { .. } => true,"),
            ("if !skips_coverage && !facts.coverage_known {\n            return Disposal::AwaitCoverage;\n        }",
             ""),
        ):
            self.check_rejected_replacements("disposal-tombstone", cov_law, original, (replacement,))
        self.check_rejected_replacements(
            "disposal-tombstone",
            "only EndingKind::Dropped carries a retention hold and UnsealedFork requires end == inherited cut",
            "if end_position != inherited_cut {\n            return None;\n        }",
            ("if false {\n            return None;\n        }",),
        )

        # Law (7): RH hold is Dropped-only, judged on keeper-witnessed time, never defers erasure,
        # releases early on whole-database destroy, and is pinned by cert-compact.
        self.check_rejected_replacements(
            "disposal-tombstone",
            "only EndingKind::Dropped carries a retention hold and UnsealedFork requires end == inherited cut",
            "Lost { successor: Uuid },",
            ("Lost { successor: Uuid, retain_until: Option<Timestamp> },",),
        )
        self.check_rejected_replacements(
            "disposal-tombstone",
            "disposal_verdict enforces drop retention holds strictly on keeper-witnessed lower bounds",
            "let until = dropped_until?;",
            ("let until = dropped_until.unwrap_or(1);",),
        )
        self.check_rejected_replacements(
            "disposal-tombstone",
            "disposal_verdict enforces drop retention holds strictly on keeper-witnessed lower bounds",
            "if tombstone_present || lineage_destroyed {\n        return None;\n    }",
            ("if tombstone_present {\n        return None;\n    }",),
        )
        self.check_rejected_replacements(
            "reclaim-kernel-step",
            "ending_skips_coverage and retention_hold_active delegate to the kernel step",
            "if retention_hold_active(ending, tombstone_present, lineage_destroyed, witness).is_some() {\n        Some(committed_floor)\n    } else {\n        None\n    }",
            ("None",),
        )
        self.check_rejected_replacements(
            "disposal-tombstone",
            "cert-compact pins certified generations at any active RH hold floor",
            "Some(pin) => if pin < retained_from { pin } else { retained_from },",
            ("Some(_) => retained_from,",),
        )
        due_law = "RH hold never defers erasure and attaches hold deadlines only to Dropped endings"
        for original, replacement in (
            ("items.push(DueItem::Erase { issuer, due });",
             "if evidence.ending.is_none() { items.push(DueItem::Erase { issuer, due }); }"),
            ("items.push(DueItem::Erase { issuer, due });",
             "items.push(DueItem::Erase { issuer, due: Timestamp(i64::MAX) });"),
            ("EndingKind::Lost { .. } | EndingKind::Unborn | EndingKind::UnsealedFork { .. } => None,",
             "EndingKind::Lost { .. } | EndingKind::Unborn | EndingKind::UnsealedFork { .. } => Some(Timestamp(1)),"),
        ):
            self.check_rejected_replacements("disposal-tombstone", due_law, original, (replacement,))
        self.check_forbidden_replacements(
            "disposal-tombstone",
            "due_items never reads a local clock",
            "let mut items = Vec::new();",
            ("let _ = std::time::SystemTime::now();\n    let mut items = Vec::new();",),
        )

        # Law (8): forks protect only by reachability (never a non-reachability flag).
        self.check_rejected_replacements(
            "reverse-birth",
            "pure reach aborts on missing member roots, root objects, or birth catalog evidence",
            "if protect_pages && evidence.birth_protects_page(child.root, key)? {\n                    return Ok(Some(child.database));\n                }",
            ("if protect_pages {\n                    return Ok(Some(child.database));\n                }",),
        )
        self.check_forbidden_replacements(
            "reverse-birth",
            "forks protect only by reachability in reach",
            "pub outgoing_births: BTreeMap<Uuid, Vec<BirthReference>>,",
            (
                "pub outgoing_births: BTreeMap<Uuid, Vec<BirthReference>>,\n    pub has_forks: bool,",
                "pub outgoing_births: BTreeMap<Uuid, Vec<BirthReference>>,\n    pub has_live_children: bool,",
            ),
        )
        self.check_forbidden_replacements(
            "reverse-birth",
            "forks protect only by reachability in removal",
            "    Ok(match kernel_step::removal_step(",
            (
                "    if has_live_children { return Ok(RemovalDecision::Keep(KeepReason::ForkEdge)); }\n    Ok(match kernel_step::removal_step(",
                "    if has_forks { return Ok(RemovalDecision::Keep(KeepReason::ForkEdge)); }\n    Ok(match kernel_step::removal_step(",
            ),
        )

    def test_sorted_run_stops_only_when_the_bound_cutoff_says_its_prefix_precedes_the_bound(self):
        decision = "Ok(bound_cutoff::precedes(direction.descending, order, row_iid, bound_iid))"
        self.check_rejected_replacements(
            "sort-cutoff", "a sorted run stops only when the bound cutoff says its prefix precedes the bound",
            decision, (
                "Ok(bound.precedes(&key, Iid::MIN))",
                "Ok(order == bound_cutoff::Comparison::Less || row_iid.is_some())",
                "Ok(true)",
            ),
        )
        self.check_forbidden_replacements(
            "sort-cutoff", "a cutoff decision outside the bound cutoff",
            decision, (
                "Ok(bound.precedes(&key, Iid::from_slice(&[0; 16])?))",
                "Ok(direction.compare_key(&key, bound.key()).is_le())",
            ),
        )
        self.check_rejected_replacements(
            "sort-cutoff", "the run consults its cutoff row only when the bound cutoff admits it",
            "if !bound_cutoff::consults(", ("if false && !bound_cutoff::consults(", "if !consults("),
        )
        self.check_rejected_replacements(
            "sort-cutoff", "only an _iid tail the bound cutoff accepts breaks key ties",
            "if !bound_cutoff::iid_tie(direction.descending, tie.descending, is_iid) {",
            ("if !is_iid {", "if !bound_cutoff::iid_tie(direction.descending, direction.descending, is_iid) {"),
        )
        self.check_rejected_replacements(
            "sort-cutoff", "a sorted run stops early only when its prefix precedes the remaining bound",
            "&& candidates.prefix_precedes(&self.plan, &self.key_columns, self.projected, limit, &bound)?",
            ("&& !candidates.positions.is_empty()", "&& (limit > 0 || candidates.prefix_precedes(&self.plan, &self.key_columns, self.projected, limit, &bound)?)"),
        )
        self.check_rejected_replacements(
            "sort-cutoff", "ordered text bounds use the admitted scorer and the signed posting's frequency and length",
            "let bound = rank.term_bound(offset, frequency, length);",
            ("let bound = rank.term_bound(offset, 1, length);", "let bound = rank.term_bound(offset, frequency, 1);"),
        )
        self.check_rejected_replacements(
            "sort-cutoff", "ordered text bounds use the admitted scorer and the signed posting's frequency and length",
            "partition.text_scorer.and_then(|scorer| scorer.for_ranking())",
            ("partition.text_scorer.and_then(|scorer| Arc::new(rtdb_text::score::Scorer::new("
             "scorer.query().clone(), rtdb_text::score::Statistics::Unit)).for_ranking())",),
        )
        self.check_rejected_replacements(
            "sort-cutoff", "the shared text kernel pads the weighted contribution for a conservative bound",
            "contribution(idf, self.average, maximum_frequency, minimum_length) * (1.0 + 16.0 * f64::EPSILON)",
            ("contribution(idf, self.average, maximum_frequency, minimum_length)",),
        )

    def test_pass_d_kernel_a_loss_without_a_successor_constructs_no_ending(self):
        # Pass D kernel obligation 8 (RTDB.Reclaim.Kernel `a_loss_without_a_successor_constructs_no_ending`).
        law = "a declared loss without a successor constructs no CheckedEnding"
        self.check_rejected_replacements(
            "disposal-tombstone",
            law,
            "let successor = crate::kernel_step::lost_step(successor)?;",
            (
                "let successor = crate::kernel_step::lost_step(successor).unwrap_or(database);",
                "let successor = successor.unwrap_or_default();",
            ),
        )
        self.check_rejected_replacements(
            "disposal-tombstone",
            law,
            "pub fn lost(database: Uuid, end_position: u64, successor: Option<Uuid>) -> Option<Self> {",
            ("pub fn lost(database: Uuid, end_position: u64, successor: Uuid) -> Option<Self> {",),
        )

    def test_the_drop_retention_hold_has_one_judge_in_the_kernel(self):
        call = "retention_hold_active(&ending, tombstone_present, lineage_destroyed, witness)"
        local = "ended.retain_until().filter(|until| witness.is_none_or(|w| w.lower < *until))"
        self.check_forbidden_replacements("reclaim-wiring", "the drop retention hold is judged only by the kernel", call, (
            local,
            "{ let until = ended.retain_until()?; if witness.is_some_and(|w| w.lower >= until) { None } else { Some(until) } }",
        ))
        self.check_rejected_replacements("reclaim-wiring", "the drop retention hold is judged only by the kernel call", call, (local,))
        self.check_rejected_replacements(
            "reclaim-wiring", "the drop retention hold is judged only by the kernel call",
            "            witness,\n            lineage_destroyed,", ("            witness: None,\n            lineage_destroyed: false,",),
        )

    def test_reach_walks_only_through_the_kernel_reach_step(self):
        shell = "reclaim-kernel-step"
        for law, original, replacement in (
            ("reach walks its lineage only through kernel_step::reach_step",
             "while let Some(id) = kernel_step::reach_step(&mut frontier, &mut visited, &successors) {",
             "while let Some(id) = frontier.pop() {"),
            ("reach walks its lineage only through kernel_step::reach_step",
             "if !kernel_step::is_visited(&visited, parent) && evidence.birth_shares(incoming.root, key)? {",
             "if evidence.birth_shares(incoming.root, key)? {"),
            ("reach walks its lineage only through kernel_step::reach_step",
             "            return Err(MissingEvidence::MemberRoots(start));\n", "            return Ok(None);\n"),
            ("a declared loss is certified only through its durable point, never past its volatile end",
             "    if durable < end { durable } else { end }\n", "    end\n"),
            ("a declared loss is certified only through its durable point, never past its volatile end",
             "    if durable < end { durable } else { end }\n", "    durable\n"),
            ("reach_step pushes only unvisited ids and returns each id at most once",
             "        if !is_visited(visited, successors[index]) {\n            frontier.push(successors[index]);\n        }\n",
             "        frontier.push(successors[index]);\n"),
            ("reach_step pushes only unvisited ids and returns each id at most once",
             "                if !is_visited(visited, next) {\n                    visited.push(next);\n                    return Some(next);\n                }\n",
             "                visited.push(next);\n                return Some(next);\n"),
        ):
            self.check_rejected_replacements(shell, law, original, (replacement,))

    def test_reclaim_kernel_step_is_self_contained_and_every_kernel_decision_delegates_to_it(self):
        shell = "reclaim-kernel-step"
        for law, original, replacement in (
            ("the kernel step imports no uuid, blob, value or budget type and walks no BTree collection",
             "pub fn project_step(after: u64,", "use std::collections::BTreeSet;\n\npub fn project_step(after: u64,"),
            ("the kernel step imports no uuid, blob, value or budget type and walks no BTree collection",
             "dropped_until: Option<i64>, tombstone_present", "dropped_until: Option<Timestamp>, tombstone_present"),
            ("the kernel step takes no closure", "let until = dropped_until?;", "let until = dropped_until.map(|until| until)?;"),
            ("the kernel step never reads a local clock", "let until = dropped_until?;",
             "let _ = std::time::SystemTime::now();\n    let until = dropped_until?;"),
            ("the kernel step protects forks only by reachability", "pub lineage_holds: bool,",
             "pub lineage_holds: bool,\n    pub has_live_children: bool,"),
        ):
            self.check_forbidden_replacements(shell, law, original, (replacement,))
        for law, original, replacement in (
            ("removal_step keeps in order and deletes only with nothing holding the object",
             "    if !coverage_known {\n        return Removal::KeepUnknownCoverage;\n    }\n", ""),
            ("removal_step keeps in order and deletes only with nothing holding the object",
             "    if unsettled {\n        return Removal::KeepUnsettledRetirement;\n    }\n", ""),
            ("removal_step keeps in order and deletes only with nothing holding the object",
             "if unrooted_tail || live_claim {", "if live_claim {"),
            ("own roots are withheld only with both the final retirement and the checked ending",
             "    has_final_retirement && ending_names_database\n", "    has_final_retirement || ending_names_database\n"),
            ("a loss step passes only the named successor",
             "pub fn lost_step<S>(successor: Option<S>) -> Option<S> {\n    successor\n}",
             "pub fn lost_step<S: Default>(successor: Option<S>) -> Option<S> {\n    Some(successor.unwrap_or_default())\n}"),
            ("one retire step serves every ending and names the parent unless a loss keeps lineage holds",
             "tombstone_names_parent: !(is_loss && facts.lineage_holds),", "tombstone_names_parent: true,"),
            ("one retire step serves every ending and names the parent unless a loss keeps lineage holds",
             "    if !facts.tombstone_present && facts.lineage_holds {\n        return Disposal::AwaitLineage;\n    }\n", ""),
            ("CertifiedGenerations::project delegates to kernel_step::project_step over the range count",
             "if crate::kernel_step::project_step(after, through, self.certified_prefix, covered) {", "if true {"),
            ("CertifiedGenerations::project delegates to kernel_step::project_step over the range count",
             "u64::try_from(self.certified_frames.range((after + 1)..=through).count()).unwrap_or(u64::MAX)", "through - after"),
            ("CertifiedGenerations::compact delegates to kernel_step::compact_through",
             "compact_through(retained_from, punctured_through, settled_through, rh_hold_pin);",
             "compact_through(retained_from, punctured_through, settled_through, None);"),
            ("claim_collectable delegates to kernel_step::claim_collectable_step",
             "kernel_step::ClaimStep::EraseJob { active: claims.active_erases.contains(&(issuer, position)) }",
             "kernel_step::ClaimStep::EraseJob { active: false }"),
            ("claim_collectable delegates to kernel_step::claim_collectable_step",
             "ClaimantKind::LogTail(_) | ClaimantKind::Rewrite(_) => kernel_step::ClaimStep::Held,",
             "ClaimantKind::LogTail(_) | ClaimantKind::Rewrite(_) => kernel_step::ClaimStep::WriterEpoch(0),"),
            ("ending_skips_coverage and retention_hold_active delegate to the kernel step",
             "EndingKind::Unborn => kernel_step::EndingStep::Unborn,", "EndingKind::Unborn => kernel_step::EndingStep::Dropped,"),
            ("ending_skips_coverage and retention_hold_active delegate to the kernel step",
             "let witness_lower = witness.map(|witness| witness.lower.0);",
             "let witness_lower = witness.map(|witness| witness.upper.0);"),
            ("ending_skips_coverage and retention_hold_active delegate to the kernel step",
             "EndingKind::Lost { .. } | EndingKind::Unborn | EndingKind::UnsealedFork { .. } => None,\n    };",
             "EndingKind::Lost { .. } | EndingKind::Unborn | EndingKind::UnsealedFork { .. } => Some(1),\n    };"),
            ("disposal_verdict delegates its gate to kernel_step::disposal_step over the fresh evidence",
             "coverage_known: evidence.coverage == Coverage::Known,", "coverage_known: true,"),
            ("disposal_verdict delegates its gate to kernel_step::disposal_step over the fresh evidence",
             "lineage_holds: evidence.lineage.has_lineage_holds(),", "lineage_holds: false,"),
            ("disposal_verdict delegates its gate to kernel_step::disposal_step over the fresh evidence",
             "        held,\n        successor_rooted_or_ended", "        held: None,\n        successor_rooted_or_ended"),
            ("disposal_verdict delegates its gate to kernel_step::disposal_step over the fresh evidence",
             "kernel_step::Disposal::AwaitCoverage => DisposalVerdict::Await(AwaitReason::UncertifiedCoverage),",
             "kernel_step::Disposal::AwaitCoverage => DisposalVerdict::Sweep,"),
        ):
            self.check_rejected_replacements(shell, law, original, (replacement,))

    def test_a_replica_serves_only_a_bounded_read_and_the_writer_every_linearizable_one(self):
        shell = "read-consistency"
        for law, original, replacements in (
            ("a read bound to a writer epoch or naming no cut is linearizable; only a min cut or an exact position bounds it",
             "        if writer_epoch.is_some() {\n            return Self::Linearizable;\n        }\n",
             ("",)),
            ("a read bound to a writer epoch or naming no cut is linearizable; only a min cut or an exact position bounds it",
             "(None, None) => Self::Linearizable,",
             ("(None, None) => Self::Bounded(ReplicaRead(ReplicaCut::AtLeast(0))),",)),
            ("a followed replica refuses a head read, which only the writer confirms",
             "        if self.follows() {\n            return Err(Anomaly::from_code(",
             ("        if false {\n            return Err(Anomaly::from_code(",)),
            ("a followed replica refuses a head read, which only the writer confirms",
             "        }\n        self.confirm_linearizable().await\n    }",
             ("        }\n        Ok(())\n    }",)),
            ("a head read is captured only after the writer confirms it; a replica read only once its cut is applied",
             "TypedCut::Head => {\n                        self.handle.confirm_head_read().await?;",
             ("TypedCut::Head => {",)),
            ("a head read is captured only after the writer confirms it; a replica read only once its cut is applied",
             "self.handle.admit_replica_read(None).await?\n                    }",
             ("unmasked_admission\n                    }",)),
            ("a head read is captured only after the writer confirms it; a replica read only once its cut is applied",
             "TypedCut::AtLeast(min_cut) | TypedCut::ExactApplied(min_cut) => {",
             ("TypedCut::AtLeast(min_cut) => {",)),
            ("a replica read answers at its own bound, never at the replica's head",
             "ReplicaCut::Exact(_) => TypedCut::ExactApplied(min_cut),",
             ("ReplicaCut::Exact(_) => TypedCut::Head,", "ReplicaCut::Exact(position) => TypedCut::Exact(position),")),
            ("a replica read answers at its own bound, never at the replica's head",
             "                TypedCut::ExactApplied(min_cut)\n            }",
             ("                TypedCut::AtLeast(min_cut)\n            }", "                TypedCut::Head\n            }")),
            ("a replica read answers at its own bound, never at the replica's head",
             "if basis.database_id() != self.database_id() {",
             ("if false {",)),
            ("the catalog path for writer-scoped reads continues to route to the writer",
             "            return self.at_writer(admitted, name, request.writer_epoch).await;\n",
             ("            return self.reader_anywhere(admitted, name, request.writer_epoch).await;\n",)),
            ("the catalog path for writer-scoped reads continues to route to the writer",
             "ReadConsistency::of(request.writer_epoch, request.at, request.min_cut) else {",
             ("ReadConsistency::of(None, request.at, request.min_cut) else {",)),
            ("a replica-bound call answers only the bounded read it was bound to",
             "attachment.adapter_read_replica(queries, *read, until, read_evidence, &scope, &self.cancellation).await",
             ("attachment.adapter_read(queries, request.at, read_evidence, &scope, &self.cancellation).await",)),
            ("a followed handle is handed out only for a bounded read",
             "pub async fn reader(&self, db_id: DatabaseId, _read: &ReplicaRead) -> Result<Arc<DatabaseHandle>> {",
             ("pub async fn reader(&self, db_id: DatabaseId) -> Result<Arc<DatabaseHandle>> {",)),
        ):
            self.check_rejected_replacements(shell, law, original, replacements)

    def test_a_read_index_certifies_the_exact_target_with_one_probe_per_batch(self):
        shell = "certified-read-index"
        for law, original, replacements in (
            ("a read index submits the result of its shared fresh probe",
             "        let cut = self.fresh_cut().await?;\n        self.request(|reply| Submission::Control(Box::new(ports::WriterControl::CertifyReadIndex",
             ("        let _ = self.fresh_cut().await?;\n        let cut = self.fresh_cut().await?;\n        self.request(|reply| Submission::Control(Box::new(ports::WriterControl::CertifyReadIndex",)),
            ("the writer certifies the round target under the confirmed seat",
             "        let target = self.confirm_cut(cut).await?;\n        self.database.require_authority(held)?;",
             ("        let target = cut.position();",)),
            ("the writer certifies the round target under the confirmed seat",
             "let version = self.database.state().stream.version(target)?;",
             ("let version = self.database.state().stream.version(self.database.state().head)?;",)),
            ("the writer certifies the round target under the confirmed seat",
             "admission.require_scope(db, held.epoch.0, scope.epoch.0)?;",
             ("",)),
            ("every joiner of an open batch shares its one probe",
             "            return next.round.clone();",
             ("            let _ = next.round.clone();",)),
            ("every joiner of an open batch shares its one probe",
             "let after = rounds.sent.as_ref().map(|sent| sent.round.clone());",
             ("let after = None;", "return rounds.sent.as_ref().unwrap().round.clone();")),
            ("every joiner of an open batch shares its one probe",
             "            let answered = inner.log.head_reads.fresh(&inner.log.db).await;",
             ("            let _ = inner.log.head_reads.fresh(&inner.log.db).await;\n"
              "            let answered = inner.log.head_reads.fresh(&inner.log.db).await;",)),
        ):
            self.check_rejected_replacements(shell, law, original, replacements)

    def test_a_certified_replica_read_applies_admission_and_answers_at_its_exact_cut(self):
        law = "a certified replica read admits the live floor and family closure and must apply and select its exact cut"
        for original, replacements in (
            ("let admission = self.handle.admit_replica_read(Some(min_cut.position)).await?;", ("let admission = unchecked;",)),
            ("self.handle.admitted_head(min_cut.position, min_cut.until).await?;", ("",)),
            ("TypedCut::Exact(position) | TypedCut::ExactApplied(MinCut { position, .. }) => Some(position),",
             ("TypedCut::Exact(position) | TypedCut::ExactApplied(MinCut { position, .. }) => None,",)),
        ):
            self.check_rejected_replacements("certified-read-index", law, original, replacements)

    def test_typed_delivery_cannot_capture_an_unmasked_head(self):
        self.check_rejected_replacements(
            "read-consistency", "typed delivery requires and applies the read admission before it holds the capture",
            "let head = Arc::new(admission.mask(&head));", ("let head = Arc::new(head);",),
        )

    def test_answer_guard_rejects_unsealed_evidence_and_unconditional_conflicts(self):
        shell = "answer-guard"
        for law, original, replacement in (
            ("the recorder authenticates the answer-purpose seal before decoding evidence",
             "tokens::open_read_token::<rtdb_value::read_token::AnswerReadToken>(database, keys, sealed).await",
             "Ok(sealed)"),
            ("a stable signed dependency skips re-evaluation",
             "if first.is_none() && expiry.is_none_or(|expiry| time < expiry) && !answer.staged_expired_at(time, access, label) {",
             "if false {"),
            ("a stable signed dependency skips re-evaluation",
             " && !answer.staged_expired_at(time, access, label)", ""),
            ("answer guards seal and open only replayable selections",
             "&& query.predicate.membership().is_none()", ""),
            ("answer guards seal and open only replayable selections",
             "if !Self::can_record(&answer.query) { return Err(AnswerReadToken::invalid()); }", ""),
            ("only a different logical answer conflicts after re-evaluation",
             "Ok(conflict(!answer.agrees(&defined.def, rows.iter(), time, access, label)?))",
             "Ok(conflict(true))"),
            ("the recorded answer applies the same staged overlay at ordering",
             "rows.map(|row| (row, &())), additions, &()",
             "rows.map(|row| (row, &())), std::iter::empty(), &()"),
            ("only staged additions observed at the cut can expire out of the answer",
             "self.witness.cut().system_time, access, visibility", "time, access, visibility"),
            ("a staged edit suppresses the committed timeline at that key",
             "let committed = committed.filter(|(row, _)| query.staged.is_empty() || !query.staged.edits(&row.key()));",
             "let committed = committed;"),
            ("staged additions obey the time and the reader's visibility",
             "access.admits(visibility.and_then(|column| row.visibility_label(column)))", "true"),
            ("the typed answer codec round trips the opaque recorded answer",
             "answer.recorded_answer.clone().unwrap_or_default(),", "Bytes::new(),"),
            ("the typed answer codec round trips the opaque recorded answer",
             "recorded_answer: (!wire.recorded_answer.is_empty()).then(|| wire.recorded_answer.clone()),", "recorded_answer: None,"),
            ("an answer without sections rechecks writes only in admitted places and visibility",
             "if access.admits_cell(label.and_then(|column| stored.get(column)))))",
             "if true))"),
            ("an answer without sections rechecks an admitted row that expires",
             "if place_selection { return Some(Timestamp(expiry)); }",
             "if place_selection { return None; }"),
        ):
            self.check_rejected_replacements(shell, law, original, (replacement,))

    def test_a_relay_refuses_a_page_without_installing_its_deadline(self):
        law = "each relay fences pages at the serving deadline"
        for original in (
            "            egress.restrict(cutoff).map_err(|_| relay_read_deadline())?;",
            "                    Err(relay_read_deadline())?;",
        ):
            self.check_rejected_replacements("certified-read-index", law, original, ("",))

    def test_expiry_fold_moves_an_ended_count_in_the_same_record(self):
        shell = "expiry-folded-total"
        for law, original, replacement in (
            ("a folded total keeps its live signed count across elapsed expiry",
             "let expiry = if folded { i64::MAX } else { image.expires().unwrap_or(i64::MAX) };",
             "let expiry = image.expires().unwrap_or(i64::MAX);"),
            ("a fold carries only the original event expired at ordering",
             "view.stored_row(table, &key)?.filter(|row| !row.live_at(view.time))",
             "view.stored_row(table, &key)?"),
            ("a record publishes the folded count under its original logical place",
             "meta = meta.keep_total_count(&table.table_ref(), place, *projection, *count, floor)?;",
             "meta = meta.keep_total_count(&table.table_ref(), &[], *projection, *count, floor)?;"),
            ("a logged folded count exactly matches its submit frame",
             "written != effected || folded != applied_folds",
             "written != effected"),
        ):
            self.check_rejected_replacements(shell, law, original, (replacement,))

    def test_expiry_counts_only_compact_history_outside_retention(self):
        shell = "expiry-folded-total"
        for law, original, replacement in (
            ("only expiry-folded counts are compacted at checkpoint",
             "*at < floor && Projection::is_expiry_folded_count(&section.identity)", "*at < floor"),
            ("compaction combines an exact count per place strictly below the floor",
             "kept.range(start..end)", "kept.range(start..=end)"),
            ("compaction combines an exact count per place strictly below the floor",
             "kept.insert(newest, total);", "kept.insert(newest, total - 1);"),
            ("checkpoint compaction uses the catalog's surviving read floor",
             "head.compact_folded_counts(next.root.fold.read_floor())", "head.compact_folded_counts(head.head().system_time)"),
        ):
            self.check_rejected_replacements(shell, law, original, (replacement,))

    def test_a_pool_head_read_obtains_a_peer_certificate_and_stays_within_its_placement(self):
        for law, original, replacements in (
            ("a hosted head read certifies before using a placed follower",
             "let (index, fanout) = self.obtain_read_index(&admitted, ask, &request_metadata, routing).await?;",
             ("let (index, fanout) = cached_head();",)),
            ("a hosted head read certifies before using a placed follower",
             "return self.relay_read(admitted, &egress, follower, request_metadata, body, Some(index)).await;",
             ("return self.relay_read(admitted, &egress, follower, request_metadata, body, None).await;",)),
            ("a caller cannot supply a read index over a direct connection",
             "    if !relayed {\n        return Err(forbidden_status(",
             ("    if false {\n        return Err(forbidden_status(",)),
            ("the follower relay carries the certified basis separately from the query",
             "request.metadata_mut().insert_bin(READ_INDEX_HEADER, tonic::metadata::MetadataValue::from_bytes(&basis.to_bytes()));",
             ("",)),
            ("the follower relay carries the certified basis separately from the query",
             "request.metadata_mut().insert_bin(READ_INDEX_COVERING_HEADER, tonic::metadata::MetadataValue::from_bytes(&seal.encode_to_vec()));",
             ("",)),
            ("a read-index RPC requires a peer and the local writer",
             "if !admitted.origin().relayed {",
             ("if false {",)),
            ("the certified read is bound to the peer basis before it is opened",
             "crate::protocol::database::admit(DatabaseId(attachment.database_id()), &basis.database_id()).map_err(read_index_refusal)?;",
             ("",)),
            ("certified reads count once after writer and attachment validation",
             "        let fanout = routing.count_certified(database, self.0.monotonic.now());",
             ("        routing.count_certified(database, self.0.monotonic.now());\n"
              "        let fanout = routing.count_certified(database, self.0.monotonic.now());",)),
            ("certified delivery checks live database access before handing off pages",
             "                service.check_certified_delivery(&admitted, &database).await?;\n                service.check_read",
             ("                service.check_read",)),
            ("the certifying call checks the caller and passes managed scope into its one round",
             "        self.check_reader_authority().await?;",
             ("        self.bound_scope().await?;", "")),
            ("the relay rotates only inside the demand-sized follower prefix",
             "        placed.truncate(width);",
             ("",)),
            ("the hosted node has a read-index route and refuses certified replica execution",
             "fn read_indexes(&self) -> Option<&dyn rtdb_adapter_server::data::adapter::ReadIndexRouting> { Some(self) }",
             ("fn read_indexes(&self) -> Option<&dyn rtdb_adapter_server::data::adapter::ReadIndexRouting> { None }",)),
        ):
            self.check_rejected_replacements("certified-read-index", law, original, replacements)

    def test_capacity_conditions_share_the_unadorned_refusal(self):
        shell = "capacity-refusal"
        for law, original, replacement in (
            ("an ordered range bound uses the shared fit or full refusal",
             "if !self.count_at_most(range, cut.system_time)? {", "if false {"),
            ("an ordered grouped bound uses the shared fit or full refusal",
             "if count.at(rule.valid_at.unwrap_or(self.cut.system_time)) > rule.n {", "if true {"),
            ("the capacity refusal carries only the fit or full bit",
             'Anomaly::from_code(Kind::Conflict(ConflictKind::CapacityExceeded).code(), "Capacity exceeded")',
             'Anomaly::from_code(Kind::Conflict(ConflictKind::CapacityExceeded).code(), format!("Full at {range}"))'),
            ("every affected constraint is cleared before a fit or full result",
             "require_constraint_clearance(visibility, self.meta.visibility(table).is_some(), None)?;", ""),
            ("every affected constraint is cleared before a fit or full result",
             "self.check_grouped_clearance(visibility)?;", ""),
            ("a grouped constraint can narrow its domain only by equality on the governed label",
             "rule.equals.get(&label.column)", "rule.equals.values().next()"),
        ):
            self.check_rejected_replacements(shell, law, original, (replacement,))

    def test_embedded_reservations_defer_in_one_direction_and_expire_without_publication(self):
        shell = "embedded-reservation"
        for law, original, replacement in (
            ("only a strictly earlier intersecting turn with a yielded token blocks a reserved attempt",
             "sequence < own", "sequence != own"),
            ("only a strictly earlier intersecting turn with a yielded token blocks a reserved attempt",
             "yields_to.contains(&other.class)", "true"),
            ("lapse is the earlier of the deadline and attempt lease",
             "deadline.min(Timestamp(now.0.saturating_add(lease)))", "deadline"),
            ("a lapsed ticket refuses before looking up an admitted turn",
             "if ticket.lapse <= now { return Err(Refusal::Expired); }", ""),
            ("a deferred attempt publishes neither a receipt nor the candidate state",
             "return Ok(OrderedDecision::Deferred { until });", ""),
            ("a recorded retry precedes reservation admission",
             "if self.receipts.contains_key(&(principal, request.retry_key.clone())) {", "if false {"),
        ):
            self.check_rejected_replacements(shell, law, original, (replacement,))

    def test_owner_declared_codes_keep_their_text_and_kind(self):
        for shell, law, original, replacements in OWNER_CODES:
            with self.subTest(shell=shell, law=law):
                self.check_rejected_replacements(shell, law, original, replacements)

    def test_empty_glob_fails(self):
        with tempfile.TemporaryDirectory() as directory:
            with self.assertRaisesRegex(ValueError, "matched no files"):
                shell_paths(Path(directory), ["missing.rs"])


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("shells", nargs="*", help="check the named shells (default: all registered shells)")
    parser.add_argument("--selftest", action="store_true")
    parser.add_argument("--logkeeper-root", type=Path, help="check dependency rules against the pinned Logkeeper source")
    args = parser.parse_args()
    if args.selftest:
        ShellTests.logkeeper_root = args.logkeeper_root
        return not unittest.TextTestRunner().run(unittest.defaultTestLoader.loadTestsFromTestCase(ShellTests)).wasSuccessful()
    manifests = {path.stem: path for path in RULES.glob("*.json")}
    if missing := set(args.shells) - manifests.keys():
        parser.error(f"unknown shell rules: {', '.join(sorted(missing))}")
    names = sorted(set(args.shells) or manifests)
    try:
        failures = [failure for name in names for failure in check_shell(ROOT, manifests[name])]
        if args.logkeeper_root is not None:
            if "seat-roll" in names:
                failures.extend(check_shell(args.logkeeper_root, LOGKEEPER_ROLL))
            if "page-successors" in names:
                failures.extend(check_shell(args.logkeeper_root, LOGKEEPER_PAGE_SUCCESSORS))
            if "frame-commitment" in names:
                failures.extend(check_shell(args.logkeeper_root, LOGKEEPER_FRAME_COMMITMENT))
            if "restorable-floor" in names:
                failures.extend(check_shell(args.logkeeper_root, LOGKEEPER_RESTORABLE_FLOOR))
            if "fork-filter-opening" in names:
                failures.extend(check_shell(args.logkeeper_root, LOGKEEPER_SPLIT_DIGESTS))
            if "seal-evidence" in names:
                failures.extend(check_shell(args.logkeeper_root, LOGKEEPER_SEGMENT_CONTINUITY))
            if "fork-discard-fence" in names:
                failures.extend(check_shell(args.logkeeper_root, LOGKEEPER_UNBORN_RETIREMENT))
        if failures:
            print("\n".join(failures), file=sys.stderr)
            return 1
        print(f"{len(names)} thin shells checked")
        return 0
    except (*ERRORS, KeyError, TypeError, re.error) as error:
        print(error, file=sys.stderr)
        return 1


if __name__ == "__main__":
    sys.exit(main())

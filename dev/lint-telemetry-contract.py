"""Hold `contracts/telemetry.json` to the sources that emit RTDB's metrics and declare its alerts.

The contract is what a consumer outside this repository may read of RTDB's telemetry. Its `name` is the series as
Prometheus stores it, and a timer has the `_bucket`, `_sum` and `_count` series of that name. `labels` gives each label
that RTDB sets on a series with its closed values, and an empty list where the values are open. Labels that the exporter
or the scraper adds to every series are left out. `emitted`, `otlp_unit` and `sources` are RTDB's own and may change with
any commit.

This check reads text and builds nothing. It refuses

- a metric or a label value that no named source states in code,
- a name that Prometheus would not make of the emitted one,
- a metric in the sources, or one that a rule or the dashboard reads, that the contract leaves out,
- an alert missing, repeated or different in either the contract or the RTDB rules,
- a statement on remote write or on the keepers' upstream that the Terraform files do not bear out.
"""

import argparse
import functools
import json
from pathlib import Path
import re
import sys

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT / "tools/crate-graph"))
from cg import blank, item_end

CONTRACT = "contracts/telemetry.json"
SCHEMA = "rtdb/telemetry-contract/v1"
KEYS = {"schema", "about", "remote_write_enabled", "remote_write_source", "external_contracts", "alert_rules", "alerts", "metrics"}
ALERT_FILE = "monitoring/rtdb-alerts.yml"
POOL_TEMPLATE = "monitoring/rtdb-pool-alerts.yml.tftpl"
UPSTREAM = "aws/terraform/rtdb-cell/keepers.tf"
LOGKEEPER = "https://github.com/bijectionhq/logkeeper.git"
ALERT_KEYS = {"name", "group", "expr"}
METRIC_KEYS = {"name", "kind", "emitted", "otlp_unit", "labels", "sources"}
SCRAPE_KEYS = {"name", "kind", "labels", "sources"}
UNITS = {"": "", "By": "bytes", "s": "seconds"}
DASHBOARD = "monitoring/dashboards/rtdb-host.json"
# The exporter, the registry or the agent sets these on every series of an RTDB process.
COMMON_LABELS = {"job", "instance", "node_id", "rtdb_node_id", "rtdb_role", "rtdb_cell", "rtdb_pool", "le"}

TEST_ITEM = re.compile(r"#\[cfg\((?:test\)|all\(test\b[^\]]*\))\]")
TEST_FILE = re.compile(r"(?:^|/)(?:tests?|\w+_tests?)(?:\.rs$|/)")
SERIES = re.compile(r'"((?:rtdb|keyhome|logkeeper)_[a-z0-9_]+_(?:total|seconds|bytes))"')
SELECTOR = re.compile(r'([A-Za-z_:][\w:]*)\{([^{}]*\bjob="rtdb"[^{}]*)\}')
EQUALS = re.compile(r'(\w+)\s*=\s*"([^"]*)"')
REMOTE_WRITE = re.compile(r'\bAction\s*=\s*"aps:RemoteWrite"')


@functools.cache
def production(path, text):
    """The text of a source without its comments and its tests, with every string kept."""
    if not path.endswith(".rs"):
        return re.sub(r"(?m)^\s*#.*$", "", text)
    text = blank(text, keep_strings=True)
    code = blank(text)
    kept, at = [], 0
    for test in TEST_ITEM.finditer(code):
        if test.start() >= at:
            kept.append(text[at:test.start()])
            at = item_end(code, test.end()) + 1
    return "".join(kept) + text[at:]


def exported(emitted, kind, unit):
    """The name that Prometheus's `UnderscoreEscapingWithSuffixes` gives an OTLP metric."""
    words = [word for word in re.split(r"[^A-Za-z0-9:]+", emitted) if word]
    suffix = UNITS[unit]
    if suffix and suffix not in words:
        words.append(suffix)
    if kind == "counter":
        words = [word for word in words if word != "total"] + ["total"]
    return "_".join(words)


def metric_problems(metric, read):
    name, kind = metric["name"], metric["kind"]
    texts = {}
    for source in metric["sources"]:
        text = read(source)
        if text is None:
            yield f"{name}: {source} does not exist"
        else:
            texts[source] = production(source, text)
    if kind == "scrape":
        stated = [f'job_name: "{job}"' for job in metric["labels"].get("job", [])]
        if not stated or name != "up":
            yield f"{name}: a scraped series is `up` of a named job"
    else:
        stated = [f'"{metric["emitted"]}"']
        stated += [f'"{value}"' for values in metric["labels"].values() for value in values]
        if (wanted := exported(metric["emitted"], kind, metric["otlp_unit"])) != name:
            yield f"{name}: Prometheus names {metric['emitted']} {wanted}"
        if metric["otlp_unit"] not in {"counter": ("",), "timer": ("s",), "gauge": tuple(UNITS)}[kind]:
            yield f"{name}: a {kind} is not sent with the unit {metric['otlp_unit']!r}"
    for text in stated:
        if not any(text in source for source in texts.values()):
            yield f"{name}: no source states {text}"
    for source, text in texts.items():
        if not any(wanted in text for wanted in stated):
            yield f"{name}: {source} states neither the metric nor a value of its labels"


def form_problems(contract):
    if contract.get("schema") != SCHEMA or set(contract) != KEYS:
        yield f"the contract is not of the form {SCHEMA}"
        return
    if contract["alert_rules"] not in ([ALERT_FILE, POOL_TEMPLATE], [POOL_TEMPLATE, ALERT_FILE]):
        yield "alert_rules must name the RTDB rules and pool template"
    external = contract["external_contracts"]
    keeper = external.get("logkeeper") if isinstance(external, dict) else None
    if not isinstance(keeper, dict) or set(external) != {"logkeeper"} or set(keeper) != {
            "repository", "revision", "telemetry", "upstream_alerts", "upstream_alerts_sha256"}:
        yield "expected the pinned Logkeeper contract"
    elif (keeper["repository"] != LOGKEEPER or keeper["telemetry"] != "contracts/telemetry.json"
          or keeper["upstream_alerts"] != "deploy/prometheus/logkeeper-alerts.yml"
          or not isinstance(keeper["revision"], str) or not re.fullmatch("[0-9a-f]{40}", keeper["revision"])
          or not isinstance(keeper["upstream_alerts_sha256"], str)
          or not re.fullmatch("[0-9a-f]{64}", keeper["upstream_alerts_sha256"])):
        yield "invalid Logkeeper source, revision or rule digest"
    if not isinstance(contract["alerts"], list):
        yield "alerts must be a list"
    else:
        names = set()
        for alert in contract["alerts"]:
            if (not isinstance(alert, dict) or set(alert) != ALERT_KEYS
                    or not all(isinstance(value, str) and value.strip() for value in alert.values())):
                yield f"{alert!r}: not an alert of the form {SCHEMA}"
            elif alert["name"] in names:
                yield f"duplicate alert {alert['name']} in the contract"
            else:
                names.add(alert["name"])
    for metric in contract["metrics"]:
        name, kind = metric.get("name"), metric.get("kind")
        if kind not in ("counter", "gauge", "timer", "scrape") or set(metric) != (SCRAPE_KEYS if kind == "scrape" else METRIC_KEYS):
            yield f"{name}: not a metric of the form {SCHEMA}"
        elif not metric["sources"] or metric.get("otlp_unit", "") not in UNITS:
            yield f"{name}: no source, or a unit that RTDB does not send"
        elif any(values != sorted(set(values)) for values in (metric["sources"], *metric["labels"].values())):
            yield f"{name}: its sources and label values are not sorted, each once"
    names = [metric.get("name") for metric in contract["metrics"]]
    if names != sorted(set(names)):
        yield "the metrics are not sorted by name, each once"


def declarations(text):
    """Read the plain names and plain or block expressions used in the rule files.

    Refuse other rule shapes so a change of YAML style cannot silently hide an alert.
    """
    lines = [line.rstrip() for line in reversed(text.splitlines()) if line.strip() and not line.lstrip().startswith("#")]
    group = pending = None
    while lines:
        line = lines.pop()
        if match := re.fullmatch(r"  - name: +([\w.-]+)", line):
            if pending:
                raise ValueError(f"{pending} has no expression")
            group = match[1]
        elif match := re.fullmatch(r"      - alert: +(\w+)", line):
            if pending or not group:
                raise ValueError(f"expected group and expression before {line.strip()}")
            pending = match[1]
        elif line.startswith("        expr: ") and pending:
            expr = line.partition(":")[2].strip()
            parts = [] if expr in ("|", ">") else [expr]
            while lines and lines[-1].startswith("          "):
                parts.append(lines.pop().strip())
            expr = " ".join(parts)
            if not expr or expr.startswith(("|", ">", "'", '"')):
                raise ValueError(f"{pending} has an empty or unsupported expression")
            yield {"name": pending, "group": group, "expr": expr}
            pending = None
        elif line not in ("groups:", "    rules:") and not line.startswith((
                "        for:", "        labels:", "        annotations:", "          severity:",
                "          summary:", "          description:")):
            raise ValueError(f"unsupported rule line {line!r}")
    if pending:
        raise ValueError(f"{pending} has no expression")


def alert_problems(alerts, read):
    published = {alert["name"]: alert for alert in alerts}
    seen = set()
    path = ALERT_FILE
    try:
        for alert in declarations(read(path) or ""):
            name = alert["name"]
            if name in seen:
                yield f"{path}: duplicate alert {name} in the rules"
            seen.add(name)
            if name not in published:
                yield f"{path} declares {name}, which the contract leaves out"
            elif published[name] != alert:
                yield f"{name}: group or expression differs from {path}"
    except ValueError as error:
        yield f"{path}: {error}"
    for name in sorted(published.keys() - seen):
        yield f"{name}: no rule declares this alert"


def reader_problems(path, text, metrics):
    """What a rule file or a dashboard reads of RTDB's own job that the contract does not give."""
    for name, labels in SELECTOR.findall(text.replace('\\"', '"')):
        metric = metrics.get(name)
        base = re.sub(r"_(?:bucket|sum|count)$", "", name)
        if metric is None and base != name and metrics.get(base, {}).get("kind") == "timer":
            metric = metrics[base]
        if metric is None:
            yield f"{path} reads {name}, which the contract leaves out"
            continue
        for label, value in EQUALS.findall(labels):
            if label in COMMON_LABELS:
                continue
            values = metric["labels"].get(label)
            if values is None or (values and value not in values):
                yield f'{path} reads {name}{{{label}="{value}"}}, which the contract does not give'


def problems(contract, read, sources):
    """`read` gives the text of a path or None, and `sources` lists the Rust files of the crates."""
    found = list(form_problems(contract))
    if found:
        return found
    metrics = {metric["name"]: metric for metric in contract["metrics"]}
    for metric in metrics.values():
        found += metric_problems(metric, read)

    emitted = {metric.get("emitted") for metric in metrics.values()}
    for path in sources:
        if TEST_FILE.search(path):
            continue
        text = read(path)
        if SERIES.search(text):
            found += [f"{path} states {name}, which the contract leaves out"
                      for name in sorted(set(SERIES.findall(production(path, text))) - emitted)]

    found += alert_problems(contract["alerts"], read)
    for path in (*contract["alert_rules"], DASHBOARD):
        text = read(path)
        if text is None:
            found.append(f"{path} does not exist")
        else:
            found += reader_problems(path, text, metrics)

    grant = contract["remote_write_source"]
    granted = bool(REMOTE_WRITE.search(production(grant, read(grant) or "")))
    if contract["remote_write_enabled"] is not granted:
        found.append(f"remote_write_enabled is {contract['remote_write_enabled']}, and {grant} says {granted}")
    revision = contract["external_contracts"]["logkeeper"]["revision"]
    modules = re.findall(r'^\s*source\s*=\s*"([^"]+)"', read(UPSTREAM) or "", re.MULTILINE)
    if modules != [f"git::{LOGKEEPER}//deploy/terraform/logkeeper-cluster?ref={revision}"]:
        found.append(f"{UPSTREAM} differs from the Logkeeper contract pin")
    return found


def selftest():
    def metric(name, kind, emitted, unit="", labels=None, source="rust/crates/a/src/m.rs"):
        return {"name": name, "kind": kind, "emitted": emitted, "otlp_unit": unit, "labels": labels or {}, "sources": [source]}

    contract = {
        "schema": SCHEMA, "about": "", "remote_write_enabled": True, "remote_write_source": "iam.tf",
        "external_contracts": {"logkeeper": {
            "repository": LOGKEEPER, "revision": "1" * 40, "telemetry": "contracts/telemetry.json",
            "upstream_alerts": "deploy/prometheus/logkeeper-alerts.yml", "upstream_alerts_sha256": "a" * 64,
        }},
        "alert_rules": [ALERT_FILE, POOL_TEMPLATE],
        "alerts": [
            {"name": "Down", "group": "keepers", "expr": 'up{job="keeper"} == 0'},
            {"name": "Due", "group": "node", "expr": 'rtdb_due_total{job="rtdb",phase="late"} > 0'},
        ],
        "metrics": [
            metric("a_timer_seconds", "timer", "a.timer", "s"),
            metric("rtdb_due_total", "counter", "rtdb_due_total", labels={"database": [], "phase": ["late"]}),
            {"name": "up", "kind": "scrape", "labels": {"job": ["keeper"]}, "sources": ["keeper.sh"]},
        ],
    }
    files = {
        "rust/crates/a/src/m.rs": '"a.timer"; "rtdb_due_total"; "late"; // "rtdb_old_total"\n'
                                  '#[cfg(test)]\nmod tests { fn f() { "rtdb_test_total"; } }\n',
        "iam.tf": 'Action = "aps:RemoteWrite"\n',
        UPSTREAM: f'source = "git::{LOGKEEPER}//deploy/terraform/logkeeper-cluster?ref=' + "1" * 40 + '"',
        "keeper.sh": 'job_name: "keeper",\n',
        ALERT_FILE: 'groups:\n  - name: keepers\n    rules:\n      - alert: Down\n        expr: up{job="keeper"} == 0\n'
                    '  - name: node\n    rules:\n      - alert: Due\n        # comment\n'
                    '        expr: |\n          rtdb_due_total{job="rtdb",phase="late"}\n          > 0\n        for: 5m\n',
        POOL_TEMPLATE: '      - alert: Due\n        expr: a_timer_seconds_bucket{job="rtdb"}',
        DASHBOARD: 'rtdb_due_total{job=\\"rtdb\\", database=\\"d\\"}',
    }

    def judge(change=None, **texts):
        changed = json.loads(json.dumps(contract))
        if change:
            change(changed)
        tree = files | {path: text for path, text in texts.items()}
        return problems(changed, tree.get, [path for path in tree if path.endswith(".rs")])

    def rename(key, value, at=1):
        return lambda changed: changed["metrics"][at].update({key: value})

    assert exported("disk-cache.usedBytes", "gauge", "By") == "disk_cache_usedBytes_bytes"
    assert exported("pgwire.total_connections", "counter", "") == "pgwire_connections_total"
    assert exported("rtdb.query.cache.plan.charged.bytes", "gauge", "By") == "rtdb_query_cache_plan_charged_bytes"
    assert judge() == [], judge()
    source = "rust/crates/a/src/m.rs"
    controls = (
        ("no source states", judge(rename("labels", {"database": [], "phase": ["late", "other"]}))),
        ("no source states", judge(**{source: files[source].replace('"a.timer"', '// "a.timer"')})),
        ("Prometheus names", judge(rename("emitted", "rtdb_late"))),
        ("does not exist", judge(rename("sources", ["gone.rs"]))),
        ("not sorted", judge(lambda changed: changed["metrics"].reverse())),
        ("the form", judge(lambda changed: changed.pop("about"))),
        ("states rtdb_new_total", judge(**{"rust/crates/a/src/n.rs": '"rtdb_new_total"'})),
        ("reads rtdb_gone_total", judge(**{POOL_TEMPLATE: 'rtdb_gone_total{job="rtdb"}'})),
        ("does not give", judge(**{POOL_TEMPLATE: 'rtdb_due_total{job="rtdb",phase="early"}'})),
        ("pool template", judge(lambda changed: changed["alert_rules"].pop(0))),
        ("declares Due", judge(lambda changed: changed["alerts"].pop())),
        ("no rule declares", judge(lambda changed: changed["alerts"][0].update(name="Gone"))),
        ("duplicate alert", judge(lambda changed: changed["alerts"].append(changed["alerts"][0]))),
        ("duplicate alert", judge(**{ALERT_FILE: files[ALERT_FILE].replace("Due", "Down")})),
        ("differs", judge(lambda changed: changed["alerts"][1].update(group="keepers"))),
        ("differs", judge(**{ALERT_FILE: files[ALERT_FILE].replace("> 0", "> 1")})),
        ("no expression", judge(**{ALERT_FILE: files[ALERT_FILE].partition("        expr:")[0]})),
        ("remote_write_enabled is True", judge(**{"iam.tf": '# Action = "aps:RemoteWrite"\n'})),
        ("remote_write_enabled is False", judge(lambda changed: changed.update(remote_write_enabled=False))),
        ("differs from the Logkeeper contract pin", judge(**{UPSTREAM: files[UPSTREAM].replace("1", "2")})),
        ("rule digest", judge(lambda changed: changed["external_contracts"]["logkeeper"].update(upstream_alerts_sha256="bad"))),
        ("pinned Logkeeper contract", judge(lambda changed: changed["external_contracts"].clear())),
        ("no source states job_name", judge(**{"keeper.sh": "# nothing\n"})),
    )
    for wording, found in controls:
        assert any(wording in problem for problem in found), (wording, found)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--root", type=Path, default=ROOT)
    parser.add_argument("--selftest", action="store_true")
    options = parser.parse_args()
    if options.selftest:
        selftest()
        return 0
    root = options.root

    def read(path):
        return (root / path).read_text(encoding="utf-8") if (root / path).is_file() else None

    text = read(CONTRACT)
    contract = json.loads(text)
    found = [] if text == json.dumps(contract, indent=2) + "\n" else [f"{CONTRACT} is not written as `json.dumps(contract, indent=2)`"]
    found += problems(contract, read, sorted(str(path.relative_to(root)) for path in (root / "rust/crates").glob("*/src/**/*.rs")))
    for problem in found:
        print(f"telemetry-contract: {problem}", file=sys.stderr)
    return 1 if found else 0


if __name__ == "__main__":
    sys.exit(main())

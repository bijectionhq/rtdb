#!/usr/bin/env python3
"""Name the quantifiers that exhaust Z3 when a Verus query runs out of rlimit or time.

    blame.py [--function NAME] [--log OUTPUT]... [--timed-out] -- VERUS ARGS... HARNESS

Replays the costly functions in a disposable copy of the working directory, each
isolated and at a small rlimit (so run it where only the sources are), and reads Z3's trace directly. The trace also
covers what `verus --profile` leaves out: spec function definitions, contracts,
the prelude, and queries that were killed before Verus could report.

A replay is a diagnosis. It never decides whether a proof passes.

The same file serves Bijection, RTDB and Logkeeper; keep the copies identical.
"""

from __future__ import annotations

import argparse
from collections import Counter, defaultdict, deque
import json
import os
from pathlib import Path
import re
import shutil
import signal
import subprocess
import sys
import tempfile
from threading import Lock
import time

UNITS = 3_000_000  # Z3 resource units per unit of Verus --rlimit
DEFAULT_RLIMIT = 10.0
# A query that exhausts a larger limit exhausts this one too, with a far smaller trace.
REPLAY_RLIMIT = 3.0
REPLAY_SECONDS = 60
TRACE_BYTES = 256 * 1024**2
FUNCTIONS = 3
ROWS = 5
# A change that breaks many cases needs the first few explained, not every one.
AUTOMATIC = 4
AUTOMATIC_LOCK = Lock()
automatic_reports = 0

EXHAUSTED = re.compile(r"resource limit \(rlimit\) exceeded")
EXHAUSTED_AT = re.compile(r"^error: .*resource limit \(rlimit\) exceeded.*\n\s*--> (.+?):(\d+):\d+", re.M)
RUNNING_AT = re.compile(r"^note: .* has been running for .*\n(?:(?!\s*-->).*\n)*?\s*--> (.+?):(\d+):\d+", re.M)
FINISHED_AT = re.compile(r"^note: .* finished in .*\n\s*--> (.+?):(\d+):\d+", re.M)
PROFILED_AT = re.compile(r"Instantiated ([\d,]+) times.*\n(?:\s*\n)*\s*--> (.+?:\d+):\d+")
SOURCE_RLIMIT = re.compile(r"\brlimit\(\s*(infinity|[\d.]+)\s*\)")
SKOLEM = re.compile(r"skolem_(.+?)!\d+")
FN = re.compile(r"\bfn\s+(\w+)")
WRAPPER = "_VERUS_VERIFIED_"


# --- Z3 trace -----------------------------------------------------------------

class Trace:
    """Quantifier instances by name, how deep they chain, and which quantifier fed which."""

    def __init__(self) -> None:
        self.instances: Counter[str] = Counter()
        self.depth: Counter[str] = Counter()
        self.feeds: Counter[tuple[str, str]] = Counter()
        self.triggers: dict[str, str] = {}
        self.arity: dict[str, int] = {}
        self.variables: dict[str, list[str]] = {}
        self.arithmetic = 0

    def merge(self, other: "Trace") -> None:
        self.instances += other.instances
        self.feeds += other.feeds
        self.depth |= other.depth
        self.arithmetic += other.arithmetic
        for name in ("triggers", "arity", "variables"):
            getattr(self, name).update(getattr(other, name))

    def cycle(self, name: str) -> list[str]:
        """The shortest chain by which instances of `name` feed new instances of it."""
        # An edge that explains under a twentieth of its target is incidental.
        strong = defaultdict(list)
        for (source, target), count in self.feeds.most_common():
            if count * 20 >= self.instances[target] and count > 1:
                strong[source].append(target)
        queue = deque([[name]])
        seen = set()
        while queue:
            path = queue.popleft()
            for target in strong[path[-1]]:
                if target == name:
                    return [*path, name]
                if target not in seen:
                    seen.add(target)
                    queue.append([*path, target])
        return []


def read_trace(path: Path) -> Trace:
    trace = Trace()
    terms: dict[str, str] = {}       # term id -> "head args", as Z3 last defined it
    bound: dict[str, str] = {}       # bound variable id -> de Bruijn index
    born: dict[str, str] = {}        # term id -> the quantifier whose instance created it
    quantifiers: dict[str, tuple[str, list[str]]] = {}
    matches: dict[str, tuple[str, list[str]]] = {}
    current: list[str | None] = []

    def creator(term: str) -> str | None:
        if term in born:
            return born[term]
        # Skolemization happens outside the instance; the constant names its quantifier.
        for part in terms.get(term, "").split()[1:]:
            for word in (terms.get(part, ""), *(terms.get(a, "") for a in terms.get(part, "").split()[1:])):
                if match := SKOLEM.search(word):
                    return match[1]
        return None

    with path.open(encoding="utf-8", errors="replace") as lines:
        for line in lines:
            kind, _, rest = line.rstrip("\n").partition(" ")
            if kind == "[mk-app]":
                term, _, body = rest.partition(" ")
                terms[term] = body  # Z3 reuses the ids of popped terms.
                born.pop(term, None)
            elif kind == "[attach-enode]":
                if current and current[-1] is not None:
                    born.setdefault(rest.partition(" ")[0], current[-1])
            elif kind == "[new-match]":
                head, _, blamed = rest.partition(";")
                fields = head.split()
                if len(fields) > 1 and fields[1] in quantifiers:
                    matches[fields[0]] = (fields[1], re.findall(r"#\d+", blamed))
            elif kind == "[instance]":
                fields = rest.split()
                found = matches.get(fields[0]) if fields else None
                if found is None:
                    current.append(None)
                    continue
                name = quantifiers[found[0]][0]
                current.append(name)
                trace.instances[name] += 1
                if ";" in fields and fields[-1].isdigit():
                    trace.depth[name] = max(trace.depth[name], int(fields[-1]))
                for source in {creator(term) for term in found[1]} - {None}:
                    trace.feeds[source, name] += 1
            elif kind == "[end-of-instance]":
                if current:
                    current.pop()
            elif kind == "[inst-discovered]":
                trace.arithmetic += rest.startswith("theory-solving") and " arith#" in rest
            elif kind == "[mk-var]":
                term, _, index = rest.partition(" ")
                bound[term] = index
            elif kind in ("[mk-quant]", "[mk-lambda]"):
                fields = rest.split()
                if len(fields) >= 4:
                    quantifiers[fields[0]] = (fields[1], fields[3:-1])
            elif kind == "[attach-var-names]":
                term, _, names = rest.partition(" ")
                if term not in quantifiers:
                    continue
                name, patterns = quantifiers[term]
                if name in trace.triggers:
                    continue
                variables = [v.rstrip("!$&~@0123456789") or v for v in re.findall(r"\(\|([^|]*)\|", names)]
                trace.variables[name] = variables[::-1]
                groups = [terms.get(p, "").split()[1:] for p in patterns]
                trace.arity[name] = max(map(len, groups), default=0)
                trace.triggers[name] = " or ".join(
                    "{" + ", ".join(render(t, terms, bound, variables) for t in group) + "}" for group in groups
                )
    return trace


def render(term: str, terms: dict[str, str], bound: dict[str, str], variables: list[str], depth: int = 0) -> str:
    """A trigger term in roughly its source spelling, without boxing and type arguments."""
    if term in bound:
        index = int(bound[term])
        return variables[index] if index < len(variables) else "_"
    head, *args = terms.get(term, "_").split()
    if len(args) == 1 and re.match(r"%?(?:[A-Z]|Poly%.*)$", head):
        return render(args[0], terms, bound, variables, depth)
    if depth > 4:
        return ".."
    args = [a for a in args if a in bound or not re.match(r"(?:\$|[A-Z]+$|TYPE%)", terms.get(a, "_"))]
    shown = ", ".join(render(a, terms, bound, variables, depth + 1) for a in args)
    name = readable(head)
    return f"{name}({shown})" if args else name


def readable(path: str) -> str:
    """`crate!t%module.f.?` as `module::f`."""
    body = path.split("!", 1)[-1] if re.match(r"[\w%]+!\w", path) else path
    body = re.sub(r"\.\??$", "", body.removesuffix(".?"))
    parts = [re.sub(r"^t(?:%|__)", "", part) for part in body.split(".")]
    return "::".join(part for part in parts if part and not re.match(r"impl&(?:%|__)", part)) or path


# --- Naming and advice --------------------------------------------------------

def describe(name: str, trace: Trace) -> tuple[str, str, str]:
    """(kind, subject, description) of a quantifier from its Verus qid."""
    if name.startswith("user_"):
        owner = re.sub(r"_\d+$", "", name[5:])
        owner = "::".join(p for p in owner.split("__") if p and p != "impl&" and not p.isdigit())
        crate, _, local = owner.partition("::")
        library = crate in ("vstd", "core", "alloc", "std")
        subject = owner if library else local or owner
        variables = ", ".join(trace.variables.get(name, []))
        return ("library" if library else "user"), subject, f"quantifier |{variables}| in {subject}"
    if name.startswith("internal_"):
        body = name[9:].removesuffix("_definition")
        if contract := re.match(r"(req|ens)__(.+)", body):
            subject = readable(contract[2])
            return "contract", subject, f"{'requires' if contract[1] == 'req' else 'ensures'} of {subject}"
        if fuel := re.match(r"(.+)\._fuel_to_\w+$", body):
            subject = readable(fuel[1])
            return "recursive", subject, f"unfolding of recursive spec fn {subject}"
        if body.endswith(".?"):
            subject = readable(body)
            return "spec", subject, f"definition of spec fn {subject}"
        return "encoding", body, f"Verus type encoding {body}"
    if re.search(r"prelude_.*(?:mul|div|mod)", name):
        return "arithmetic", name, f"nonlinear arithmetic axiom {name}"
    if name.startswith("prelude_bit"):
        return "bits", name, f"bitwise axiom {name}"
    return "encoding", name, f"Verus encoding axiom {name}"


def advice(name: str, trace: Trace, function: str, cycle: list[str]) -> str:
    kind, subject, _ = describe(name, trace)
    trigger = trace.triggers.get(name, "")
    if kind == "spec":
        return (f"`hide({subject})` at the top of `{function}`, or mark it `#[verifier::opaque]` "
                f"and `reveal({subject})` only in the lemma that needs its body")
    if kind == "recursive":
        return (f"mark `{subject}` `#[verifier::opaque]` and unfold it with "
                f"`reveal_with_fuel({subject}, N)` in an `assert .. by` block")
    if kind == "library":
        return (f"drop the `broadcast use` that brings `{subject}` into `{function}`, "
                "or call that lemma explicitly on the terms that need it")
    if kind == "contract":
        return f"prove the steps that call `{subject}` in their own lemma or `assert .. by` block"
    if kind == "arithmetic":
        return "move the product, quotient or remainder step to `assert(..) by (nonlinear_arith) requires ..`"
    if kind == "bits":
        return "move the bitwise step to `assert(..) by (bit_vector)`"
    if kind == "user" and cycle:
        return (f"its instances create new matches for {trigger}: put `#[trigger]` on a term the body "
                "does not rebuild, or hide the quantifier in an `#[verifier::opaque]` spec fn")
    if kind == "user" and trace.arity.get(name, 0) > 1:
        return (f"{trigger} matches every combination of its terms: trigger on one term that "
                "mentions all the variables, or nest the quantifiers behind a named spec fn")
    if kind == "user":
        return f"trigger on a rarer term than {trigger}, or hide the quantifier in an `#[verifier::opaque]` spec fn"
    raise ValueError(f"no advice for {name}")


# --- Replay -------------------------------------------------------------------

def split_arguments(args: list[str], isolated: bool = False) -> tuple[list[str], float]:
    """The arguments a replay keeps, and the rlimit the case declared."""
    dropped = {"--rlimit": 1, "--export": 1, "-o": 1, "--multiple-errors": 1, "--log-dir": 1,
               "--compile": 0, "--time": 0, "--time-expanded": 0, "--profile": 0, "--profile-all": 0}
    if isolated:
        # Verus refuses the case's own module selection beside --verify-function.
        dropped |= {"--verify-module": 1, "--verify-only-module": 1, "--verify-function": 1, "--verify-root": 0}
    kept, limit, index = [], DEFAULT_RLIMIT, 0
    while index < len(args):
        flag, equals, value = args[index].partition("=")
        index += 1
        if flag not in dropped:
            kept.append(args[index - 1])
            continue
        if dropped[flag] and not equals:
            value = args[index] if index < len(args) else ""
            index += 1
        if flag == "--rlimit":
            limit = float(value)
    return kept, limit


def replay(command: list[str], cwd: Path, env: dict[str, str] | None, extra: list[str]):
    """Run a traced copy of the case. Return (output, trace, why it was stopped or None, seconds)."""
    kept, declared = split_arguments(command[1:], isolated="--verify-function" in extra)
    limit = min(declared, REPLAY_RLIMIT)
    with tempfile.TemporaryDirectory(prefix="verus-blame-") as scratch:
        case = Path(scratch).resolve() / "case"
        shutil.copytree(cwd, case)
        for source in case.rglob("*.rs"):
            text = source.read_text(encoding="utf-8")
            capped = SOURCE_RLIMIT.sub(
                lambda m: m[0] if m[1] != "infinity" and float(m[1]) <= limit else f"rlimit({limit:g})", text)
            if capped != text:
                source.write_text(capped, encoding="utf-8")
        logs = case / ".blame-log"
        log = Path(scratch) / "output"
        started = time.monotonic()
        stopped = None
        with log.open("wb") as sink:
            process = subprocess.Popen(
                [command[0], "--output-json", "--time-expanded", "--no-auto-recommends-check", "--multiple-errors", "0",
                 "--rlimit", f"{limit:g}", "--log-dir", str(logs), *extra,
                 *(a for a in kept if a not in ("--output-json", "--no-auto-recommends-check"))],
                cwd=case, env=env, stdout=sink, stderr=subprocess.STDOUT, start_new_session=True,
            )
            try:
                while process.poll() is None and stopped is None:
                    if time.monotonic() - started > REPLAY_SECONDS:
                        stopped = f"stopped after {REPLAY_SECONDS}s"
                    elif sum(p.stat().st_size for p in case.rglob("*.profile")) > TRACE_BYTES:
                        stopped = f"stopped at a {TRACE_BYTES >> 20} MiB trace"
                    else:
                        time.sleep(0.1)
            finally:
                if process.poll() is None:
                    try:
                        os.killpg(process.pid, signal.SIGKILL)
                    except ProcessLookupError:
                        pass
                    process.wait()
        seconds = time.monotonic() - started
        trace = Trace()
        for path in sorted(case.rglob("*.profile")):
            trace.merge(read_trace(path))
        return log.read_text(encoding="utf-8", errors="replace"), trace, stopped, seconds


def breakdown(output: str) -> list[dict]:
    """Per-function solver costs from a Verus JSON summary, costliest first."""
    decoder = json.JSONDecoder()
    for match in re.finditer(r"^\{", output, re.M):
        try:
            report, _ = decoder.raw_decode(output, match.start())
        except json.JSONDecodeError:
            continue
        if "verification-results" not in report:
            continue
        modules = report.get("times-ms", {}).get("smt", {}).get("smt-run-module-times", [])
        rows = [
            {"name": f["function"], "module": m["module"], "rlimit": f["rlimit"],
             "seconds": f["time-micros"] / 1e6, "success": f["success"]}
            for m in modules for f in m.get("function-breakdown", [])
        ]
        return sorted(rows, key=lambda row: -row["rlimit"])
    return []


def exhausted(output: str) -> bool:
    return EXHAUSTED.search(output) is not None


def leaf(name: str) -> str:
    return name.rsplit("::", 1)[-1].removeprefix(WRAPPER)


def local_name(row: dict) -> str:
    """The function's name within its module, as --verify-function matches it."""
    name = row["name"].partition("::")[2] or row["name"]
    return name.removeprefix(f"{row['module']}::") if row["module"] else name


def functions_at(sites, cwd: Path) -> dict[str, str]:
    """Function name -> file:line for diagnostics whose span is a function signature."""
    found = {}
    for file, line in sites:
        path = cwd / file
        if path.is_file():
            nearby = "\n".join(path.read_text(encoding="utf-8").splitlines()[int(line) - 1:int(line) + 40])
            if match := FN.search(nearby):
                found[match[1]] = f"{file}:{line}"
    return found


def isolate(row: dict) -> list[str]:
    module = ["--verify-only-module", row["module"]] if row["module"] else ["--verify-root"]
    return ["--profile-all", *module, "--verify-function", local_name(row)]


def rows_of(trace: Trace, output: str, function: str) -> list[str]:
    total = trace.instances.total()
    places = defaultdict(set)
    for count, place in PROFILED_AT.findall(output):
        places[int(count.replace(",", ""))].add(place)
    counts = Counter(trace.instances[n] for n in trace.instances if n.startswith("user_"))
    lines = []
    # Boxing and typing axioms follow the terms that others create, so they are a symptom.
    encoding = sum(count for name, count in trace.instances.items() if describe(name, trace)[0] == "encoding")
    blamed = [(n, c) for n, c in trace.instances.most_common() if describe(n, trace)[0] != "encoding"]
    for rank, (name, count) in enumerate(blamed[:ROWS], 1):
        if rank > 1 and count * 50 < total:
            break
        text = describe(name, trace)[2]
        if name.startswith("user_") and counts[count] == 1 and len(places[count]) == 1:
            text += f" ({next(iter(places[count]))})"
        lines.append(f"    {rank}. {100 * count // total}%  {count:,} instances, chain depth {trace.depth[name]}: {text}")
        if trace.triggers.get(name):
            lines.append(f"       trigger: {trace.triggers[name][:240]}")
        cycle = trace.cycle(name)
        if cycle:
            lines.append("       matching loop: " + " -> ".join(describe(n, trace)[1] for n in cycle))
        lines.append(f"       try: {advice(name, trace, function, cycle)}")
    if encoding * 4 > total:
        lines.append(f"    Verus's own type encoding takes {100 * encoding // total}% ({encoding:,}); it follows the terms above")
    if trace.arithmetic > max(total, 10_000):
        lines.append(f"    Arithmetic reasoning ({trace.arithmetic:,} steps) outweighs quantifiers ({total:,}): "
                     "try `assert(..) by (nonlinear_arith)` for the products and quotients")
    return lines


def report(command: list[str], cwd: Path, env: dict[str, str] | None = None, output: str = "",
           timed_out: bool = False, function: str | None = None) -> str:
    """Explain what a Verus case spends Z3 on. `command` is the case's own command line, run in `cwd`."""
    _, declared = split_arguments(command[1:])
    limit = min(declared, REPLAY_RLIMIT)
    ran_out = functions_at(EXHAUSTED_AT.findall(output), cwd)
    if timed_out:
        unfinished = set(RUNNING_AT.findall(output)) - set(FINISHED_AT.findall(output))
        ran_out |= functions_at(sorted(unfinished), cwd)
    costs = breakdown(output)
    lines = ["Z3 blame:"]
    if not costs:
        # No per-function costs to choose from: replay the whole case and trace what runs out.
        output, trace, stopped, seconds = replay(command, cwd, env, ["--profile"])
        costs = breakdown(output)
        if not costs:
            names = ", ".join(f"{name} ({place})" for name, place in ran_out.items()) or "no function identified"
            lines.append(f"  whole case at rlimit {limit:g}: {stopped or 'no solver costs reported'}; running: {names}")
            if trace.instances:
                lines += rows_of(trace, output, "the function")
            elif not stopped:
                lines += [f"  {line}" for line in output.splitlines() if line.startswith("error")][:5]
            return "\n".join(lines)
        ran_out = functions_at(EXHAUSTED_AT.findall(output), cwd) or ran_out
        declared = limit
    if function is not None:
        chosen = [r for r in costs if function in (r["name"], local_name(r), leaf(r["name"]))]
        if not chosen:
            return f"Z3 blame: no solver cost for {function}; costliest are {', '.join(r['name'] for r in costs[:5])}"
    elif ran_out:
        chosen = [r for r in costs if not r["success"] and leaf(r["name"]) in ran_out]
        chosen = chosen or [r for r in costs if leaf(r["name"]) in ran_out]
    else:
        lines += [f"  {r['rlimit'] / UNITS:8.2f} rlimit  {r['seconds']:7.2f}s  {r['name']}" for r in costs[:10]]
        chosen = [r for r in costs if r["rlimit"] >= UNITS / 10]
        if not chosen:
            lines.append("  no function costs 0.1 rlimit")
    for row in chosen[:FUNCTIONS]:
        name = local_name(row).replace(WRAPPER, "")
        place = ran_out.get(leaf(row["name"]))
        failed = place is not None and not row["success"]
        lines.append(f"  {row['name'].replace(WRAPPER, '')}{f' ({place})' if place else ''}: "
                     f"{'ran out after' if failed else 'used'} {row['rlimit'] / UNITS:.2f} rlimit")
        output, trace, stopped, seconds = replay(command, cwd, env, isolate(row))
        alone = next((r for r in breakdown(output) if r["name"] == row["name"]), None)
        out = exhausted(output)
        if alone is None and not stopped:
            lines += [f"    replay failed: {line}" for line in output.splitlines() if line.startswith("error")][:3]
            continue
        state = stopped or ("ran out" if out else "verified" if alone["success"] else "failed without running out")
        lines.append(f"    alone at rlimit {limit:g}: {state} in {seconds:.1f}s")
        if failed and alone and not out:
            lines.append(f"    try: `#[verifier::spinoff_prover]` on `{name}`; alone it needs "
                         f"{alone['rlimit'] / UNITS:.2f} rlimit, so the module's other queries cost it the rest")
        if trace.instances:
            lines += rows_of(trace, output, name)
        else:
            lines.append("    no quantifier instances: the cost is in arithmetic or case splits; "
                         "split the function or use `by (nonlinear_arith)` or `by (bit_vector)`")
    if len(chosen) > FUNCTIONS and ran_out:
        lines.append(f"  {len(chosen) - FUNCTIONS} more ran out: "
                     + ", ".join(r["name"].replace(WRAPPER, "") for r in chosen[FUNCTIONS:]))
    return "\n".join(lines)


def failure(command: list[str], cwd: Path, env: dict[str, str] | None, output: str, timed_out: bool = False) -> str:
    """The report to attach to a failed case, or nothing when Z3 did not run out."""
    global automatic_reports
    if not timed_out and not exhausted(output):
        return ""
    with AUTOMATIC_LOCK:  # One replay at a time, whatever the runner's parallelism.
        if automatic_reports >= AUTOMATIC:
            return f"\nZ3 blame: skipped after {AUTOMATIC} reports; profile this case on its own"
        automatic_reports += 1
        try:
            return "\n" + report(command, cwd, env, output, timed_out)
        except Exception as error:  # A diagnosis must not replace the failure it explains.
            return f"\nZ3 blame: replay failed: {error!r}"


# --- Self-test ----------------------------------------------------------------

def selftest() -> None:
    """Check the trace reader, the naming and the choice of functions without Verus."""
    trace_text = """\
[mk-var] #1 0
[mk-app] #2 a!t%m.link.? #1
[mk-app] #3 pattern #2
[mk-app] #4 body #2
[mk-quant] #5 user_a__m__chase_0 1 #3 #4
[attach-var-names] #5 (|i$| ; |Poly|)
[mk-app] #6 a!t%m.holds.? #1
[mk-app] #7 pattern #6
[mk-quant] #8 internal_a!t__m.holds.?_definition 1 #7 #4
[attach-var-names] #8 (|i!| ; |Poly|)
[mk-app] #9 a!t%m.link.? #0
[attach-enode] #9 0
"""
    term = 9
    for depth in range(1, 11):
        # link(x) instantiates chase, which creates holds(x); holds(x) unfolds to link of a fresh witness.
        holds, witness, link = term + 1, term + 2, term + 3
        trace_text += (
            f"[new-match] {holds} #5 #3 #0 ; #{term}\n[mk-app] #{holds} a!t%m.holds.? #0\n"
            f"[instance] {holds} ; {depth}\n[attach-enode] #{holds} {depth}\n[end-of-instance]\n"
            f"[new-match] {link} #8 #7 #0 ; #{holds}\n[mk-app] #{witness} j$!skolem_x!{depth}\n"
            f"[mk-app] #{link} a!t%m.link.? #{witness}\n"
            f"[instance] {link} #7 ; {depth}\n[attach-enode] #{link} {depth}\n[end-of-instance]\n"
        )
        term = link
    trace_text += "[instance] 0x0 #7\n[end-of-instance]\n[inst-discovered] theory-solving 0x0 arith# ; #7\n"
    with tempfile.TemporaryDirectory(prefix="verus-blame-") as scratch:
        directory = Path(scratch)
        path = directory / "x.profile"
        path.write_text(trace_text)
        trace = read_trace(path)
        user, spec = "user_a__m__chase_0", "internal_a!t__m.holds.?_definition"
        assert trace.instances == {user: 10, spec: 10} and trace.depth[user] == 10, trace.instances
        assert trace.arithmetic == 1 and trace.triggers[user] == "{m::link(i)}", trace.triggers
        assert trace.cycle(user) == [user, spec, user], trace.feeds
        assert describe(spec, trace) == ("spec", "m::holds", "definition of spec fn m::holds")
        assert "hide(m::holds)" in advice(spec, trace, "chase", trace.cycle(spec))
        assert "matching loop: m::chase -> m::holds -> m::chase" in "\n".join(rows_of(trace, "", "chase"))
        trace.instances["prelude_box_unbox_int"] = 90
        shown = "\n".join(rows_of(trace, "", "chase"))
        assert "prelude" not in shown and "type encoding takes 81%" in shown, shown
        # A skolem constant names the quantifier that introduced it, although no instance created the term.
        path.write_text(trace_text.split("[mk-app] #9")[0]
                        + "[mk-app] #20 w!skolem_user_a__m__chase_0!1\n[mk-app] #21 a!t%m.link.? #20\n"
                        + "[new-match] 7 #5 #3 #20 ; #21\n[instance] 7 ; 2\n[end-of-instance]\n")
        assert read_trace(path).feeds == {(user, user): 1}

        (directory / "p.rs").write_text("spec fn a() {}\nproof fn slow()\n{}\n#[verus_spec(\n)]\nfn quick() {}\n")
        message = "error: function body check: resource limit (rlimit) exceeded; consider rerunning\n --> p.rs:2:1\n"
        assert exhausted(message) and not exhausted("error: postcondition not satisfied\n")
        assert functions_at(EXHAUSTED_AT.findall(message), directory) == {"slow": "p.rs:2"}
        running = "note: function body check has been running for 2 seconds\n      reporting errors\n --> p.rs:4:1\n"
        assert functions_at(RUNNING_AT.findall(running), directory) == {"quick": "p.rs:4"}

    kept, limit = split_arguments(["--rlimit=250", "--export", "x.vir", "--compile", "-o", "x", "--extern", "y=z", "p.rs"])
    assert (kept, limit) == (["--extern", "y=z", "p.rs"], 250.0)
    selected = ["--verify-module", "m", "--verify-root", "p.rs"]
    assert split_arguments(selected)[0] == selected and split_arguments(selected, isolated=True)[0] == ["p.rs"]
    assert split_arguments(["--rlimit", "60", "p.rs"]) == (["p.rs"], 60.0)
    assert SOURCE_RLIMIT.findall("#[verifier::rlimit(50)] #[verifier::rlimit(infinity)]") == ["50", "infinity"]
    summary = json.dumps({"verification-results": {}, "times-ms": {"smt": {"smt-run-module-times": [
        {"module": "m", "function-breakdown": [
            {"function": "a::m::T::f", "rlimit": 1, "time-micros": 5, "success": True},
            {"function": "a::m::_VERUS_VERIFIED_g", "rlimit": 9, "time-micros": 5, "success": False}]},
    ]}}}, indent=1)
    rows = breakdown("note: before\n" + summary + "\nerror: after\n")
    assert [local_name(row) for row in rows] == ["_VERUS_VERIFIED_g", "T::f"] and leaf(rows[0]["name"]) == "g"
    assert breakdown("no summary") == []


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument("--function", help="profile this function instead of the ones that ran out")
    parser.add_argument("--log", type=Path, action="append", default=[],
                        help="the output of the failed run, to avoid repeating it; repeat for separate streams")
    parser.add_argument("--timed-out", action="store_true", help="the failed run was killed by its time limit")
    parser.add_argument("--selftest", action="store_true", help="check the profiler without running Verus")
    parser.add_argument("command", nargs="*", help="the Verus command to diagnose, after --")
    args = parser.parse_args()
    if args.selftest:
        selftest()
        print("blame selftest ok")
        return 0
    if not args.command:
        parser.error("give the Verus command after --")
    if os.environ.get("BIJECTION_LOCAL_EXECUTION") != "owner-authorized":
        parser.error("local proof execution requires BIJECTION_LOCAL_EXECUTION=owner-authorized")
    output = "\n".join(log.read_text(encoding="utf-8", errors="replace") for log in args.log)
    print(report(args.command, Path.cwd(), None, output, args.timed_out, args.function))
    return 0


if __name__ == "__main__":
    sys.exit(main())

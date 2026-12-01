#!/usr/bin/env python3
"""Measure quorum-loss recovery against a provisioned disposable RTDB cell."""

import argparse
from collections import Counter
from concurrent.futures import ThreadPoolExecutor, wait
import hashlib
import json
import os
import signal
from pathlib import Path
import subprocess
import sys
import threading
import time
import uuid

import pyarrow as pa
from pyarrow import ArrowInvalid, flight

from v1_transact_commits import action, arrow_cell, key_for, length_delimited, receipt, string, transact_request, tx_status_request


RETRYABLE = (
    flight.FlightUnavailableError, flight.FlightTimedOutError,
    flight.FlightCancelledError, flight.FlightUnauthenticatedError,
)
RESTARTS = {"restart-after-stage": "stage", "restart-after-acquire": "acquire", "lost-publish-response": "publish"}
REGIONAL_CASES = {
    "regional-standby-reaper": "publication", "regional-standby-installer-retry": "publication",
    "regional-standby-no-crash": "no-crash", "regional-standby-directory-retry": "directory-retry",
    "regional-standby-warm-reaper": "warm-reaper",
}
REAPER_CASES = {
    "reaper-after-stage": "stage", "reaper-after-acquire": "acquire", "reaper-after-record": "record",
    "reaper-after-publication": "publication", "reaper-after-checkpoint-assessment": "checkpoint-assessment",
    **REGIONAL_CASES,
}
POST_PUBLICATION = {"publication", "checkpoint-assessment"}
UNINTERRUPTED_REAPER = {"no-crash", "directory-retry", "warm-reaper"}
UNKNOWN_TAIL_FENCE = "unknown-tail-fence"
CASES = ("connected", "lagging", "reconnected", "below-floor", UNKNOWN_TAIL_FENCE, *RESTARTS, *REAPER_CASES)
PARTITIONED_CASES = ("lagging", "reconnected", "below-floor", UNKNOWN_TAIL_FENCE)
LOSS_POLICY = "accept-unknown-tail"
RECOVERY_COMMANDS = ("begin", "freeze", "stage", "acquire", "attest", "record", "publish", "route_successor")


def retryable_gateway_error(error, database, handshaking):
    if isinstance(error, RETRYABLE):
        return True
    if not handshaking:
        return False
    return (
        isinstance(error, flight.FlightInternalError)
        and str(error) == "Could not finish writing before closing"
    ) or (
        isinstance(error, ArrowInvalid)
        and str(error).endswith(f"with message: Unknown database: {database}")
    )


def encode_basis(acknowledgement):
    return uuid.UUID(acknowledgement["incarnation"]).bytes + acknowledgement["position"].to_bytes(8, "big")


def decode_basis(basis):
    if len(basis) != 24:
        raise ValueError("Unexpected RTDB Basis length")
    return str(uuid.UUID(bytes=basis[:16])), int.from_bytes(basis[16:], "big")


def measure_keeper_lag(probe, acknowledgements, measured_at):
    comparable = [ack for ack in acknowledgements if ack["at"] <= measured_at]
    return {
        keeper: measure_cut(value["readable_lsn"], comparable, measured_at)
        for keeper, value in probe["keepers"].items()
    }


def measure_cut(cut, acknowledgements, measured_at):
    if cut is None:
        return {"acknowledged_writes_beyond_cut": None, "oldest_uncovered_ack_seconds": None}
    uncovered = [ack["at"] for ack in acknowledgements if ack["position"] > cut]
    return {
        "acknowledged_writes_beyond_cut": len(uncovered),
        "oldest_uncovered_ack_seconds": measured_at - min(uncovered) if uncovered else 0.0,
    }


def voter_ids(sample):
    return {keeper for keeper, row in sample["probe"]["keepers"].items() if row["is_voter"] is True}


def recovery_phases(path, operation=None):
    phases = []
    with path.open() as log:
        for line in log:
            if not line.startswith("{"):
                continue
            event = json.loads(line)
            if event.get("logger") == "xtdb.recovery" and event.get("message") == "recovery phase":
                fields = event["context"]
                if operation is not None and fields.get("operation_id") != operation:
                    continue
                phases.append({
                    "phase": fields["phase"], "elapsed_ms": float(fields["elapsed_ms"]),
                    "succeeded": fields["succeeded"] == "true",
                    **({"evidence": fields["evidence"]} if "evidence" in fields else {}),
                })
    return phases


def stage_phases(path, *, succeeded=True):
    phases = recovery_phases(path)
    if not any(phase["phase"] == "stage_total" and phase["succeeded"] == succeeded for phase in phases):
        raise RuntimeError("The stage command did not emit timings for the expected outcome")
    return phases


def assess_recovery(acknowledgements, source, cut, rows):
    prior = [ack for ack in acknowledgements if ack["incarnation"] == source]
    missing = [ack for ack in prior if ack["position"] > cut]
    for ack in acknowledgements:
        expected = ack["row"] ^ 0x5A5A
        if ack["incarnation"] == source and ack["position"] > cut:
            expected = None
        if rows.get(ack["row"]) != expected:
            raise RuntimeError(f"Invalid successor readback for acknowledged row {ack['row']}")
    return {
        "source_acknowledged_writes": len(prior),
        "source_acknowledged_writes_lost": len(missing),
        "last_acknowledged_source_position": max((ack["position"] for ack in prior), default=None),
        "last_recovered_acknowledged_position": max(
            (ack["position"] for ack in prior if ack["position"] <= cut), default=None,
        ),
    }


class Gateway:
    def __init__(self, plan, timeout, run_id, *, payload_bytes=0):
        self.plan = plan
        self.timeout = timeout
        self.run_id = run_id
        self.payload_bytes = payload_bytes
        self.table = "recovery_drill_" + run_id.hex
        self.password = Path(plan["password_file"]).read_bytes().strip()
        self.ca = Path(plan["ca_file"]).read_bytes() if "ca_file" in plan else None

    def connect(self, *, exact_read=False):
        client = flight.FlightClient(self.plan["endpoint"], tls_root_certs=self.ca)
        headers = [(b"x-xtdb-database", self.plan["database"].encode())]
        handshake_headers = [*headers, (b"x-rtdb-exact-read", b"1")] if exact_read else headers
        options = flight.FlightCallOptions(timeout=self.timeout, headers=handshake_headers)
        try:
            headers.append(client.authenticate_basic_token(self.plan["user"].encode(), self.password, options))
            return client, flight.FlightCallOptions(timeout=self.timeout, headers=headers)
        except BaseException:
            client.close()
            raise

    def put(self, connection, worker, sequence, *, requires_written=None):
        acknowledged = self.transact(connection, worker, sequence, requires_written=requires_written)
        if acknowledged["replayed"]:
            raise RuntimeError("Expected a new successful transaction receipt")
        return {field: acknowledged[field] for field in ("row", "incarnation", "position", "key", "system_time")}

    def row_payload(self, row):
        if self.payload_bytes:
            return hashlib.shake_256(row.to_bytes(8, "big")).digest(self.payload_bytes)
        return None

    def transact(self, connection, worker, sequence, *, requires_written=None, row=None, operation=None):
        client, options = connection
        if row is None:
            row = worker << 40 | sequence
        key = key_for(self.run_id, worker, sequence)
        if operation is not None:
            request = length_delimited(1, key) + length_delimited(5, operation)
        elif self.payload_bytes:
            request = transact_request(key, self.table, row, payload=self.row_payload(row))
        else:
            request = transact_request(key, self.table, row)
        if requires_written is not None:
            entity = arrow_cell(pa.array([requires_written["row"]], type=pa.int64()))
            version = string(1, "main") + string(2, self.table) + length_delimited(3, entity)
            version += length_delimited(7, length_delimited(1, encode_basis(requires_written)))
            request += length_delimited(7, length_delimited(2, version))
        reply = receipt(action(client, options, "rtdb.v1.Transact", request))
        if reply["key"] != key or reply["outcome"] != "then":
            raise RuntimeError("Expected a successful receipt for the exact request key")
        incarnation, position = decode_basis(reply["basis"])
        return {"row": row, "incarnation": incarnation, "position": position, "key": key.hex(),
                "system_time": reply["system_time"], "replayed": reply["replayed"]}

    def query(self, connection, sql, *, after=None, exactly=None):
        client, options = connection
        source = string(1, "main")
        if after is not None and exactly is not None:
            raise ValueError("Select one query basis")
        if after is not None:
            source += length_delimited(2, length_delimited(2, length_delimited(1, encode_basis(after))))
        elif exactly is not None:
            source += length_delimited(2, length_delimited(3, length_delimited(1, encode_basis(exactly))))
        query = length_delimited(1, source) + string(2, sql)
        ticket = string(1, "type.googleapis.com/rtdb.v1.QueryRequest") + length_delimited(2, query)
        return client.do_get(flight.Ticket(ticket), options).read_all().to_pylist()

    def tx_status(self, connection, key):
        client, options = connection
        return receipt(action(client, options, "rtdb.v1.TxStatus", tx_status_request(bytes.fromhex(key))))

    def read_rows(self, after):
        client, options = self.connect()
        try:
            rows = {}
            for row in self.query((client, options), f"SELECT _id, v FROM public.{self.table}", after=after):
                if row["_id"] in rows:
                    raise RuntimeError("Duplicate row in successor readback")
                rows[row["_id"]] = row["v"]
            return rows
        finally:
            client.close()


class Commands:
    def __init__(self, plan, output, timeout, environment):
        self.plan = plan
        self.output = output
        self.timeout = timeout
        self.environment = environment
        self.start = time.monotonic()
        self.timings = {}

    def now(self):
        return time.monotonic() - self.start

    def invoke(self, name, command, *, returns_json=False, expected_error=None, environment=None):
        before = self.now()
        stderr = self.output / (name + ".stderr")
        if environment is None and self.environment is not None:
            environment = self.environment.copy()
        with stderr.open("xb") as errors:
            result = subprocess.run(
                command, env=environment, stdout=subprocess.PIPE,
                stderr=errors, timeout=self.timeout, check=False,
            )
        (self.output / (name + ".stdout")).write_bytes(result.stdout)
        self.timings[name] = [before, self.now()]
        if expected_error is not None:
            if result.returncode != 1 or not any(
                line.startswith(expected_error + ":") for line in stderr.read_text().splitlines()
            ):
                raise RuntimeError(f"{name} did not refuse with {expected_error}. See {stderr}")
            return expected_error
        result.check_returncode()
        return json.loads(result.stdout) if returns_json else None

    def operator(self, name, *arguments, expected_error=None, cell=None):
        environment = None if cell is None else {**self.environment, "RTDB_ACTIVATION_CELL_ID": cell}
        return self.invoke(name, [self.plan["rtdb"], *arguments], returns_json=True,
                           expected_error=expected_error, environment=environment)


def node_arguments(node, prefix=""):
    return [
        value
        for key in ("journal", "key_vault", "bucket", "region", "s3_endpoint")
        if key in node
        for value in (f"--{prefix}{key.replace('_', '-')}", node[key])
    ]


def published_result(published, operation, source, successor, staged=None):
    if (published["stage"] != "published" or published["binding"] != {
        "incarnation": successor, "revision": int(source["revision"]) + 1,
    } or published["intent"]["operation"]["operation_id"] != operation):
        raise RuntimeError("Activation did not publish the expected operation, incarnation, and revision")
    installation = published["installation"]
    cut = installation["source_cut"]
    manifest = bytes(installation["manifest_digest"]).hex()
    if staged is not None and (manifest != staged["manifest_sha256"] or cut["lsn"] != staged["source_lsn"]
                               or cut["position"] != staged["source_position"]
                               or installation["key_hold"] != staged["key_hold"]):
        raise RuntimeError("The publication changed the staged source cut or generation hold")
    return {
        "outcome": "published", "successor": successor, "operation_id": operation,
        "restored_source_position": cut["position"], "restored_source_lsn": cut["lsn"],
        "manifest_sha256": manifest,
    }


def recover(commands, operation, floor=None, *, resume=False, interrupt_after=None, stop_after_record=False):
    plan = commands.plan
    activation, source, destination = (plan[key] for key in ("activation", "source", "destination"))
    database = plan["gateway"]["database"]
    predecessor = str(uuid.UUID(source["incarnation"]))
    expected = [
        "--expected-incarnation", predecessor, "--expected-revision", str(source["revision"]),
        "--operation-id", operation,
    ]
    socket_args = ["--authority-socket", activation["socket"]]

    def control(name, command, *arguments, **kwargs):
        return commands.operator(name, "multi-activation", command, database, *socket_args, *expected,
                                 *arguments, **kwargs)

    def checkpoint(phase):
        if interrupt_after == phase:
            temporary = commands.output / "interruption.tmp"
            temporary.write_text(json.dumps(commands.timings))
            temporary.replace(commands.output / "interruption.json")
            if phase != "publish":
                while True:
                    signal.pause()

    if resume:
        current = control("resume-status", "recovery-status")
        if current["stage"] == "published":
            successor = current["binding"]["incarnation"]
            repeated = control("publish", "publish-recovery")
            confirmed = control("publication-status", "recovery-status")
            if confirmed != current or any(current[key] != value for key, value in repeated.items()):
                raise RuntimeError("Retry returned a different publication")
            return {**published_result(repeated, operation, source, successor),
                    "publication_sha256": confirmed["publication_sha256"]}
        if current["stage"] != "pending" or current["installation"] is not None:
            raise RuntimeError("Expected a pending recovery without a recorded install after the interruption")
        frozen = current
    else:
        begun = control("begin", "begin-recovery", "--cell-id", destination["cell"], "--loss-policy", LOSS_POLICY)
        frozen = control("freeze", "freeze-recovery")
        if frozen.get("candidate") != begun.get("candidate"):
            raise RuntimeError("Freezing changed the recovery candidate")
    if frozen["intent"]["loss_policy"] != LOSS_POLICY:
        raise RuntimeError("The authority selected a different loss policy")
    if not frozen["grants_closed"] or frozen["sealed_segment_end"] is not None:
        raise RuntimeError("Unknown-tail recovery requires closed grants and an unsealed source end")
    if not resume and "prepare_standby" in plan["hooks"]:
        commands.invoke("prepare_standby", plan["hooks"]["prepare_standby"], returns_json=True,
                        environment={**commands.environment, "RTDB_RECOVERY_DRILL_OPERATION_ID": operation})
    target = ["--database", database, *node_arguments(destination)]
    staged = commands.operator(
        "stage", "multi-backup", "stage", *target, *expected,
        "--source-cell-id", source["cell"], *node_arguments(source, "source-"),
        expected_error="rtdb/lineage-floor" if floor is not None else None, cell=destination["cell"],
    )
    if floor is not None:
        publish_refusal = control("publish", "publish-recovery", expected_error="rtdb/activation-installation-required")
        pending = control("recovery-status", "recovery-status")
        active = commands.operator("activation-status", "multi-activation", "status", database, *socket_args)
        if (pending["stage"] != "pending" or pending["installation"] is not None
                or active["incarnation"] != predecessor or active["revision"] != int(source["revision"])
                or not active["grants_closed"]):
            raise RuntimeError("Refused recovery changed the active binding or recorded an installation")
        return {
            "outcome": "rejected", "lineage_floor_lsn": floor,
            "staging_refusal": staged, "publish_refusal": publish_refusal,
        }
    successor = str(uuid.UUID(staged["destination_incarnation"]))
    selected = control("staged-status", "recovery-status")
    survivor = str(uuid.UUID(plan["survivor"]))
    if (successor == predecessor or selected.get("candidate") != successor
            or frozen.get("candidate") not in (None, successor)
            or staged["source"] != {"salvage": {"keeper": survivor}}):
        raise RuntimeError("Stage did not restore the designated survivor into the candidate")
    checkpoint("stage")
    custody = [*target, "--authority-id", activation["id"], "--cell-id", destination["cell"],
               "--incarnation", successor, "--stage-receipt", str(commands.output / "stage.stdout")]
    acquired = commands.operator("acquire", "multi-backup", "acquire-object-holds", *custody)
    if not acquired["object_holds_verified"] or not acquired["held_versions"] or acquired["key_hold"] != staged["key_hold"]:
        raise RuntimeError("Acquisition did not verify the provider holds and staged generation hold")
    checkpoint("acquire")
    commands.operator("attest", "multi-backup", "attest", *custody,
                      "--readback", str(commands.output / "acquire.stdout"),
                      "--attestation-signing-key", activation["attestation_key"])
    control("record", "record-install", "--cell-id", destination["cell"], "--manifest-sha256", staged["manifest_sha256"],
            "--installation-proof", str(commands.output / "attest.stdout"))
    if stop_after_record:
        return {"outcome": "recorded", "recorded_at_unix_seconds": time.time()}
    checkpoint("record")
    checkpoint("publish")
    if interrupt_after == "publish":
        socket_args = ["--authority-socket", activation["drop_publish_socket"]]
    published = control("publish", "publish-recovery")
    return published_result(published, operation, source, successor, staged)


def command_seconds(timings):
    return {name: end - start for name, (start, end) in timings.items() if name in RECOVERY_COMMANDS}


def attempt_profile(path, timings, *, stage_succeeded=True):
    return {
        "commands_seconds": command_seconds(timings),
        "staging_phases": stage_phases(path / "stage.stderr", succeeded=stage_succeeded) if "stage" in timings else [],
        "acquisition_phases": recovery_phases(path / "acquire.stderr") if "acquire" in timings else [],
    }


def verify_replayed_receipt(before, after, command):
    original = json.loads((before / (command + ".stdout")).read_text())
    replayed = json.loads((after / (command + ".stdout")).read_text())
    if original != replayed:
        raise RuntimeError(f"Restart changed the {command} receipt")


class Drill:
    def __init__(self, plan, arguments):
        self.plan = plan
        self.args = arguments
        self.source = str(uuid.UUID(plan["source"]["incarnation"]))
        self.survivor = str(uuid.UUID(plan["survivor"]))
        self.run_id = uuid.uuid4()
        self.gateway = Gateway(plan["gateway"], arguments.request_timeout, self.run_id)
        self.environment = {
            **os.environ,
            "RTDB_ACTIVATION_AUTHORITY_ID": plan["activation"]["id"],
            "RTDB_ACTIVATION_JOURNAL": plan["activation"]["journal"],
            "RTDB_RECOVERY_DRILL_DATABASE": plan["gateway"]["database"],
            "RTDB_RECOVERY_DRILL_SOURCE_INCARNATION": self.source,
            "RTDB_RECOVERY_DRILL_SURVIVOR": self.survivor,
            "XTDB_LOG_FORMAT": "json",
            "XTDB_LOGGING_LEVEL_RECOVERY": "info",
            "XTDB_LOG_JSON_TEMPLATE": "classpath:xtdb/logging/AwsCloudWatchLayout.json",
        }
        self.commands = Commands(plan, arguments.output, arguments.command_timeout, self.environment)
        self.stop = threading.Event()
        self.condition = threading.Condition()
        self.acknowledgements = []
        self.failures = Counter()
        self.worker_error = None
        self.samples = []
        self.recovery_observer = None
        self.installation_recorded_at = None

    def now(self):
        return self.commands.now()

    def save(self, name, value):
        with (self.args.output / name).open("x") as target:
            json.dump(value, target, indent=2)
            target.write("\n")

    def hook(self, name, *, returns_json=False):
        return self.commands.invoke(name, self.plan["hooks"][name], returns_json=returns_json)

    def probe(self):
        before = self.now()
        activation = self.plan["activation"]
        source = self.plan["source"]
        report = self.commands.operator(
            f"probe-{len(self.samples):04}", "multi-backup", "recovery-lag",
            "--journal", source["journal"], "--incarnation", self.source, "--cell-id", source["cell"],
            "--authority-id", activation["id"], "--authority-journal", activation["journal"],
            "--database", self.plan["gateway"]["database"],
        )
        if report["incarnation"] != self.source:
            raise RuntimeError("The recovery probe reported a different source incarnation")
        with self.condition:
            if any(ack["incarnation"] != self.source for ack in self.acknowledgements):
                raise RuntimeError("The gateway changed incarnation before fault injection")
            lag = measure_keeper_lag(report, self.acknowledgements, before)
        sample = {"started_at": before, "finished_at": self.now(), "probe": report, "lag": lag}
        self.samples.append(sample)
        return sample

    def worker(self, worker):
        sequence = 0
        connection = None
        try:
            while not self.stop.is_set():
                try:
                    if connection is None:
                        connection = self.gateway.connect()
                    sequence += 1
                    ack = self.gateway.put(connection, worker, sequence)
                    ack["at"] = self.now()
                    with self.condition:
                        self.acknowledgements.append(ack)
                        self.condition.notify_all()
                except Exception as error:
                    if not retryable_gateway_error(error, self.plan["gateway"]["database"], connection is None):
                        raise
                    if connection is not None:
                        connection[0].close()
                        connection = None
                    with self.condition:
                        self.failures[type(error).__name__] += 1
                    self.stop.wait(0.05)
        except Exception as error:
            with self.condition:
                self.worker_error = error
                self.condition.notify_all()
            raise
        finally:
            if connection is not None:
                connection[0].close()

    def sample_until(self, predicate):
        deadline = self.now() + self.args.wait_timeout
        while self.now() < deadline:
            if self.worker_error:
                raise self.worker_error
            sample = self.probe()
            if predicate(sample):
                return sample
            if self.stop.wait(self.args.poll_interval):
                break
        raise TimeoutError("Required keeper or write frontier did not arrive")

    def publish_lineage_floor(self, sample):
        floor = sample["probe"]["published_head_lsn"]
        survivor = sample["probe"]["keepers"][self.survivor]["readable_lsn"]
        if floor is None or survivor is None or survivor >= floor:
            raise RuntimeError("A floor check requires a certified source head ahead of the readable survivor")
        activation = self.plan["activation"]
        self.commands.operator(
            "lineage-floor", "multi-activation", "lineage-floor", self.plan["gateway"]["database"],
            "--authority-id", activation["id"], "--authority-journal", activation["journal"],
            "--expected-incarnation", self.source, "--expected-revision", str(self.plan["source"]["revision"]),
            "--through", str(floor), "--application-journal", self.plan["source"]["journal"],
        )
        return floor

    def exercise_recovery(self, operation, after, pool):
        first = self.args.output / "attempt-1"
        first.mkdir(mode=0o700)
        publish_reply = self.plan["activation"].get("dropped_publish_reply")
        ready = Path(publish_reply) if after == "publish" else first / "interruption.json"
        worker = [sys.executable, str(Path(__file__).resolve()), "recovery-worker", str(self.args.plan)]

        def command(output, mode):
            return [*worker, str(output), operation, str(self.args.command_timeout), mode]

        if after in UNINTERRUPTED_REAPER:
            seeded = self.commands.invoke("seed-reaper", command(first, "seed-reaper"), returns_json=True)
            if seeded["result"]["outcome"] != "recorded":
                raise RuntimeError("The operator did not record exactly one installation for the reaper")
            self.installation_recorded_at = seeded["result"]["recorded_at_unix_seconds"]
            return self.reap_recovery(operation, after, first, pool, seeded["timings"])

        with (first / "worker.stderr").open("xb") as errors, subprocess.Popen(
            command(first, "record" if after in POST_PUBLICATION else after), env=self.environment,
            stdout=subprocess.DEVNULL, stderr=errors, start_new_session=True,
        ) as process:
            try:
                deadline = self.now() + self.args.command_timeout
                while not ready.exists() and process.poll() is None and self.now() < deadline:
                    time.sleep(0.025)
                if not ready.exists() or process.poll() is not None:
                    raise RuntimeError(f"Operator did not reach the interruption boundary. See {first}")
            finally:
                if process.poll() is None:
                    os.killpg(process.pid, signal.SIGKILL)
                process.wait(timeout=10)
        if process.returncode != -signal.SIGKILL:
            raise RuntimeError("The first recovery operator did not stop at the requested interruption")
        if self.args.case in REAPER_CASES:
            return self.reap_recovery(operation, after, first, pool, json.loads(ready.read_text()))
        resumed = self.args.output / "attempt-2"
        resumed.mkdir(mode=0o700)
        retry = self.commands.invoke("resume-worker", command(resumed, "resume"), returns_json=True)
        result = retry["result"]
        if after == "publish":
            if not result.get("publication_sha256") or {"stage", "acquire"} & retry["timings"].keys():
                raise RuntimeError("The restarted operator did not recognize a completed publication")
            original = json.loads(ready.read_text())
            repeated = json.loads((resumed / "publish.stdout").read_text())
            if original != repeated:
                raise RuntimeError("The restarted operator did not recover the dropped publication")
            stage = json.loads((first / "stage.stdout").read_text())
            published_result(repeated, operation, self.plan["source"], stage["destination_incarnation"], stage)
            self.save("dropped-publish-reply.json", original)
        else:
            verify_replayed_receipt(first, resumed, "stage")
            if after == "acquire":
                verify_replayed_receipt(first, resumed, "acquire")
        active = self.commands.operator("resumed-binding", "multi-activation", "status", self.plan["gateway"]["database"],
                                        "--authority-socket", self.plan["activation"]["socket"])
        if (active["incarnation"] != result["successor"] or active["grants_closed"]
                or active["revision"] != int(self.plan["source"]["revision"]) + 1):
            raise RuntimeError("Restart did not leave exactly one active successor")
        return {
            **result, "interrupted_after": after, "operator_signal": "SIGKILL",
            "recovery_attempts": [
                attempt_profile(first, json.loads((first / "interruption.json").read_text())),
                attempt_profile(resumed, retry["timings"]),
            ],
        }

    def recovery_status_arguments(self, operation):
        activation, source = self.plan["activation"], self.plan["source"]
        return [
            "multi-activation", "recovery-status", self.plan["gateway"]["database"],
            "--authority-id", activation["id"], "--authority-journal", activation["journal"],
            "--expected-incarnation", self.source, "--expected-revision", str(source["revision"]),
            "--operation-id", operation,
        ]

    def reap_recovery(self, operation, after, first, pool, timings):
        activation, source, destination = (self.plan[key] for key in ("activation", "source", "destination"))
        database = self.plan["gateway"]["database"]
        status_args = self.recovery_status_arguments(operation)
        stage_path = first / "stage.stdout"
        staged = json.loads(stage_path.read_text())
        pending = self.commands.operator("pre-reaper-status", *status_args)
        recorded = after == "record" or after in POST_PUBLICATION | UNINTERRUPTED_REAPER
        if (pending["stage"] != "pending" or pending["candidate"] != staged["destination_incarnation"]
                or not pending["grants_closed"] or (pending["installation"] is not None) != recorded):
            raise RuntimeError("The operator stopped at a different durable recovery boundary")
        self.environment["RTDB_RECOVERY_DRILL_OPERATION_ID"] = operation
        restarted = self.hook("resume_recovery", returns_json=True)
        if not restarted["broker_stopped"] or restarted["reaper_restarted"] != (after == "record"):
            raise RuntimeError("The fixture did not restart the expected recovery processes")
        if after == "record" and restarted["interrupted_publication"] != pending["intent"]["operation"]:
            raise RuntimeError("The interrupted reaper was publishing a different operation")
        self.recovery_observer = pool.submit(self.hook, "wait_recovery", returns_json=True)
        end = self.now() + self.args.wait_timeout
        attempts = 0
        while self.now() < end:
            published = self.commands.operator(f"reaper-status-{attempts:03}", *status_args)
            if published["stage"] == "published":
                publication_observed = self.now()
                break
            attempts += 1
            time.sleep(self.args.poll_interval)
        else:
            raise TimeoutError("The hosted reaper did not publish the frozen recovery")
        result = published_result(published, operation, source, staged["destination_incarnation"], staged)
        if recorded and published["installation"] != pending["installation"]:
            raise RuntimeError("The reaper changed the already-recorded installation")
        custody = [
            "--database", database, *node_arguments(destination), "--authority-id", activation["id"],
            "--cell-id", destination["cell"], "--incarnation", result["successor"], "--stage-receipt", str(stage_path),
        ]
        acquire_path = first / "acquire.stdout"
        if acquire_path.exists():
            custody.extend(["--readback", str(acquire_path)])
        if after in UNINTERRUPTED_REAPER:
            evidence = acquire_path.read_bytes().strip()
            verified = json.loads(evidence)
        else:
            verified = self.commands.operator("reaped-holds", "multi-backup", "verify-object-holds", *custody)
            evidence = (self.args.output / "reaped-holds.stdout").read_bytes().strip()
        if not verified["object_holds_verified"] or not verified["held_versions"]:
            raise RuntimeError("The published installation lost its provider custody")
        if hashlib.sha256(b"rtdb.hosted-recovery-readback/v1\0" + evidence).digest() != bytes(
            published["installation"]["objects_sha256"]
        ):
            raise RuntimeError("Verified provider versions differ from the published inventory")
        if (after not in UNINTERRUPTED_REAPER and acquire_path.exists()
                and json.loads(acquire_path.read_text()) != verified):
            raise RuntimeError("The reaper changed the original acquired versions")
        active = self.commands.operator("reaped-binding", "multi-activation", "status", database,
                                        "--authority-id", activation["id"], "--authority-journal", activation["journal"])
        if (active["incarnation"] != result["successor"] or active["grants_closed"]
                or active["revision"] != int(source["revision"]) + 1):
            raise RuntimeError("The reaper did not leave exactly one active successor")
        return {
            **result, **restarted, "interrupted_after": after if after not in UNINTERRUPTED_REAPER else None,
            "operator_signal": "SIGKILL" if after not in UNINTERRUPTED_REAPER else None,
            "publication_sha256": published["publication_sha256"], "held_objects": len(verified["held_versions"]) + 1,
            "confirmed_loss_to_signed_publication_seconds": publication_observed - self.commands.timings["lose_quorum"][1],
            "recovery_attempts": [attempt_profile(first, timings)],
        }

    def finish_reaped_recovery(self, result, observed):
        operation = result["operation_id"]
        activation = self.plan["activation"]
        published = self.commands.operator("acknowledged-reaper-status", *self.recovery_status_arguments(operation))
        active = json.loads((self.args.output / "reaped-binding.stdout").read_bytes())
        queue = observed["queue_acknowledgement"]
        revision = active["revision"]
        if (queue["operation_id"] != operation or queue["incarnation"] != active["incarnation"]
                or queue["revision"] != revision or observed["checkpoint_recovery_revision"] != revision
                or published["binding"] != {"incarnation": active["incarnation"], "revision": revision}
                or published["publication_sha256"] != result["publication_sha256"]):
            raise RuntimeError("The work acknowledgement did not preserve the published recovery")
        after = result["interrupted_after"]
        if after in POST_PUBLICATION:
            expected = revision if after == "checkpoint-assessment" else None
            if (not observed["reaper_restarted"] or observed["interrupted_checkpoint_revision"] != expected
                    or observed["interrupted_publication"] != published):
                raise RuntimeError("The restarted reaper changed the signed publication or missed the crash boundary")
            result.update(reaper_restarted=True, interrupted_checkpoint_revision=expected, reaper_signal="SIGKILL")
        restored = self.hook("restore_broker", returns_json=True)
        broker_status = self.commands.operator(
            "restarted-broker-status", "multi-activation", "status", self.plan["gateway"]["database"],
            "--authority-socket", activation["socket"],
        )
        if not restored["broker_restarted"] or broker_status != active:
            raise RuntimeError("The restarted broker observed a different active binding")
        result.update(
            **restored, checkpoint_recovery_revision=revision, queue_acknowledgement=queue,
            confirmed_loss_to_queue_acknowledgement_seconds=(
                observed["observed_at_monotonic"] - self.commands.start - self.commands.timings["lose_quorum"][1]
            ),
        )
        if self.installation_recorded_at is not None and "reaper_pickup_unix_seconds" in observed:
            result["recorded_installation_to_reaper_pickup_seconds"] = (
                observed["reaper_pickup_unix_seconds"] - self.installation_recorded_at
            )
        if "ready_work_to_reaper_pickup_seconds" in observed:
            result["ready_work_to_reaper_pickup_seconds"] = observed["ready_work_to_reaper_pickup_seconds"]
        if "acknowledged_while_checkpoint_stalled" in observed:
            result["acknowledged_while_checkpoint_stalled"] = observed["acknowledged_while_checkpoint_stalled"]
        if self.args.case == "regional-standby-directory-retry":
            if (not observed["directory_failure_observed"] or observed["interrupted_publication"] != published
                    or observed["reaper_restarted"]):
                raise RuntimeError("The same reaper did not retry the original publication after the directory failure")
            result["directory_failure_observed"] = True
            if "directory_refusal_to_retry_seconds" in observed:
                result["directory_refusal_to_retry_seconds"] = observed["directory_refusal_to_retry_seconds"]
        if self.args.case in REGIONAL_CASES:
            result.update(
                regional_standby=observed["regional_standby"],
                confirmed_loss_to_directory_activation_seconds=(
                    observed["directory_activation_monotonic"] - self.commands.start - self.commands.timings["lose_quorum"][1]
                ),
            )

    def recover(self, floor, pool):
        operation = str(uuid.uuid4())
        after = (RESTARTS | REAPER_CASES).get(self.args.case)
        result = self.exercise_recovery(operation, after, pool) if after else recover(self.commands, operation, floor)
        if result["outcome"] == "published" and "route_successor" in self.plan["hooks"]:
            self.environment["RTDB_RECOVERY_DRILL_DESTINATION_INCARNATION"] = result["successor"]
            self.environment["RTDB_RECOVERY_DRILL_DESTINATION_CELL"] = self.plan["destination"]["cell"]
            self.hook("route_successor")
        return result

    def read_successor(self, after):
        deadline = self.now() + self.args.wait_timeout
        while True:
            try:
                return self.gateway.read_rows(after)
            except RETRYABLE:
                remaining = deadline - self.now()
                if remaining <= 0:
                    raise
                time.sleep(min(remaining, self.args.poll_interval))

    def verify_unknown_tail(self, cut, successor):
        prior = [ack for ack in self.acknowledgements if ack["incarnation"] == self.source]
        kept = max((ack for ack in prior if ack["position"] <= cut), key=lambda ack: ack["position"])
        lost = min((ack for ack in prior if ack["position"] > cut), key=lambda ack: ack["position"])
        if self.read_successor(kept).get(kept["row"]) != kept["row"] ^ 0x5A5A:
            raise RuntimeError("The successor rejected a retained receipt as its minimum read basis")
        connection = self.gateway.connect()
        try:
            returned = self.gateway.tx_status(connection, kept["key"])
            if (not returned["replayed"] or returned["key"].hex() != kept["key"] or returned["outcome"] != "then"
                    or returned["system_time"] != kept["system_time"]
                    or decode_basis(returned["basis"]) != (successor, kept["position"])):
                raise RuntimeError("The retained receipt must preserve its key, outcome, time and position in the successor")
            for check, expected in (
                (lambda: self.gateway.tx_status(connection, lost["key"]), "No transaction outcome is recorded"),
                (lambda: self.gateway.query(connection, f"SELECT _id FROM public.{self.gateway.table}", after=lost),
                 "beyond the prefix retained by recovery"),
            ):
                try:
                    check()
                except Exception as error:
                    if expected not in str(error):
                        raise
                else:
                    raise RuntimeError(f"The successor did not refuse a lost-tail request: {expected}")
        finally:
            connection[0].close()
        restored = self.hook("restore_source_quorum", returns_json=True)
        if restored["restored_quorum_readable_lsn"] < max(ack["position"] for ack in prior) or not restored["source_write_refused"]:
            raise RuntimeError(f"The old gateway was not tested against a restored original journal: {restored}")
        connection = self.gateway.connect()
        try:
            continued = self.gateway.put(connection, self.args.clients * 2 + 1, 1)
            if continued["incarnation"] != successor:
                raise RuntimeError("The successor must continue serving after the previous quorum returns")
        finally:
            connection[0].close()
        return {"retained_read_floor": kept["position"], "unknown_read_floor": lost["position"],
                "retained_receipt_key": kept["key"], "unknown_receipt_key": lost["key"],
                "successor_position_after_source_quorum_restored": continued["position"], **restored}

    def run(self):
        first = self.gateway.connect()
        try:
            seed = self.gateway.put(first, 0, 1)
        finally:
            first[0].close()
        if seed["incarnation"] != self.source:
            raise RuntimeError("The gateway did not serve the planned source incarnation")
        self.acknowledgements.append({**seed, "at": self.now()})
        self.hook("checkpoint")
        baseline = self.sample_until(lambda sample: all(
            row["readable_lsn"] is not None and row["readable_lsn"] >= seed["position"]
            for row in sample["probe"]["keepers"].values() if row["is_voter"]
        ) and sum(row["is_voter"] is True for row in sample["probe"]["keepers"].values()) == 3)
        voters = voter_ids(baseline)
        if self.survivor not in voters:
            raise RuntimeError("The planned survivor is outside the verified source ensemble")
        lost = sorted(voters - {self.survivor})
        self.environment["RTDB_RECOVERY_DRILL_LOST_KEEPERS"] = json.dumps(lost)

        first_successor = None
        healed_after = None
        fault_cut = None
        require_complete_readback = REAPER_CASES.get(self.args.case) in POST_PUBLICATION | UNINTERRUPTED_REAPER
        with ThreadPoolExecutor(max_workers=self.args.clients + (self.args.case in REAPER_CASES)) as pool:
            workers = []
            try:
                if self.args.case in PARTITIONED_CASES:
                    self.hook("partition_survivor")
                workers = [pool.submit(self.worker, worker + 1) for worker in range(self.args.clients)]
                sample = self.sample_until(self.enough_writes)
                if require_complete_readback:
                    self.stop.set()
                    for worker in workers:
                        worker.result()
                    self.stop.clear()
                    frontier = max(ack["position"] for ack in self.acknowledgements)
                    sample = self.sample_until(lambda sample: (
                        sample["probe"]["keepers"].get(self.survivor, {}).get("readable_lsn") or 0
                    ) >= frontier)
                if self.args.case == "reconnected":
                    with self.condition:
                        goal = max(ack["position"] for ack in self.acknowledgements)
                    self.hook("reconnect_survivor")
                    sample = self.sample_until(lambda sample: (
                        sample["probe"]["keepers"].get(self.survivor, {}).get("readable_lsn") or 0
                    ) >= goal)
                    healed_after = sample["finished_at"] - self.commands.timings["reconnect_survivor"][1]

                if voter_ids(sample) != voters:
                    raise RuntimeError("The source ensemble changed during load")
                floor = self.publish_lineage_floor(sample) if self.args.case == "below-floor" else None
                loss = self.hook("lose_quorum", returns_json=True)
                if loss.get("incarnation") != self.source or sorted(loss.get("lost_keepers", [])) != lost:
                    raise RuntimeError("Fault confirmation does not name the planned source and two keeper identities")
                if self.args.case == UNKNOWN_TAIL_FENCE:
                    fault_probe = self.probe()["probe"]
                    readable = [keeper["readable_lsn"] for keeper in fault_probe["keepers"].values()
                                if keeper["readable_lsn"] is not None]
                    survivor = fault_probe["keepers"][self.survivor]
                    fault_cut = survivor["readable_lsn"]
                    if fault_probe["published_head_lsn"] is not None or not fault_cut or readable != [fault_cut]:
                        raise RuntimeError(f"The source fault must leave exactly one readable certified cut: {fault_probe}")
                if require_complete_readback:
                    workers = [pool.submit(self.worker, worker + 1 + self.args.clients) for worker in range(self.args.clients)]
                result = self.recover(floor, pool)
                if result["outcome"] == "published":
                    successor = result["successor"]
                    with self.condition:
                        def successor_observed():
                            return self.worker_error is not None or any(
                                ack["incarnation"] == successor for ack in self.acknowledgements
                            )
                        if not self.condition.wait_for(successor_observed, timeout=self.args.wait_timeout):
                            raise TimeoutError("The gateway never acknowledged a successor write")
                        if self.worker_error:
                            raise self.worker_error
                        first_successor = min(
                            ack["at"] for ack in self.acknowledgements if ack["incarnation"] == successor
                        )
                if self.recovery_observer is not None:
                    self.finish_reaped_recovery(result, self.recovery_observer.result())
            finally:
                self.stop.set()
                try:
                    for worker in workers:
                        worker.result()
                finally:
                    if self.recovery_observer is not None:
                        wait((self.recovery_observer,))
                    self.save("acknowledgements.json", self.acknowledgements)
                    self.save("keeper-samples.json", self.samples)
                    self.save("steps.json", self.commands.timings)

        recovered = result["outcome"] == "published"
        if result.get("recovery_attempts"):
            profile = result["recovery_attempts"][0]
        else:
            profile = attempt_profile(self.args.output, self.commands.timings, stage_succeeded=recovered)
        result.update(
            case=self.args.case, source=self.source, survivor=self.survivor, loss_policy=LOSS_POLICY,
            source_tail="unknown", sealed_source_end_lsn=None,
            retried_gateway_calls=dict(self.failures),
            staging_phases=profile["staging_phases"],
            acquisition_phases=profile["acquisition_phases"],
            recovery_commands_seconds=command_seconds(self.commands.timings) | profile["commands_seconds"],
        )
        if recovered:
            if any(ack["incarnation"] not in (self.source, successor) for ack in self.acknowledgements):
                raise RuntimeError("The gateway acknowledged a write in an unexpected incarnation")
            latest_successor = max(
                (ack for ack in self.acknowledgements if ack["incarnation"] == successor),
                key=lambda ack: ack["position"],
            )
            rows = self.read_successor(latest_successor)
            result.update(assess_recovery(self.acknowledgements, self.source, result["restored_source_position"], rows))
            if self.args.case == UNKNOWN_TAIL_FENCE:
                if result["restored_source_lsn"] != fault_cut:
                    raise RuntimeError("The successor must restore the greatest readable certified cut")
                result["unknown_tail_verification"] = self.verify_unknown_tail(result["restored_source_position"], successor)
            if require_complete_readback and result["source_acknowledged_writes_lost"]:
                raise RuntimeError("The post-publication drill lost an acknowledged source write")
            result.update(
                fault_start_to_gateway_write_seconds=first_successor - self.commands.timings["lose_quorum"][0],
                confirmed_loss_to_gateway_write_seconds=first_successor - self.commands.timings["lose_quorum"][1],
                observed_reconnect_catch_up_seconds=healed_after,
            )
        self.save("report.json", result)
        return result

    def enough_writes(self, sample):
        with self.condition:
            count = len(self.acknowledgements) - 1
        if count < self.args.writes_before_loss:
            return False
        if self.args.case not in PARTITIONED_CASES:
            return True
        lag = sample["lag"].get(self.survivor, {}).get("acknowledged_writes_beyond_cut")
        return lag is not None and lag >= self.args.writes_before_loss


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--plan", type=Path, required=True)
    parser.add_argument("--output", type=Path, required=True)
    parser.add_argument("--case", choices=CASES, required=True)
    parser.add_argument("--clients", type=int, default=8)
    parser.add_argument("--writes-before-loss", type=int, default=256)
    parser.add_argument("--poll-interval", type=float, default=0.25)
    parser.add_argument("--request-timeout", type=float, default=2.0)
    parser.add_argument("--command-timeout", type=float, default=300)
    parser.add_argument("--wait-timeout", type=float, default=60)
    args = parser.parse_args()
    if min(args.clients, args.writes_before_loss, args.poll_interval,
           args.request_timeout, args.command_timeout, args.wait_timeout) <= 0:
        parser.error("Client counts and time budgets must be positive")
    plan = json.loads(args.plan.read_text())
    if plan.get("disposable") is not True:
        parser.error("The plan must identify a disposable staging deployment")
    if uuid.UUID(plan["source"]["cell"]) == uuid.UUID(plan["destination"]["cell"]):
        parser.error("The source and destination must be different cells")
    required_hooks = {"checkpoint", "lose_quorum"}
    if args.case in PARTITIONED_CASES:
        required_hooks.add("partition_survivor")
    if args.case == "reconnected":
        required_hooks.add("reconnect_survivor")
    if args.case == UNKNOWN_TAIL_FENCE:
        required_hooks.update(("route_successor", "restore_source_quorum"))
    if args.case in REAPER_CASES:
        required_hooks.update(("resume_recovery", "wait_recovery", "restore_broker", "route_successor"))
    if args.case in REGIONAL_CASES:
        required_hooks.add("prepare_standby")
    if required_hooks - plan["hooks"].keys():
        parser.error("The plan does not define every hook for this case")
    if args.case == "lost-publish-response" and not {"drop_publish_socket", "dropped_publish_reply"} <= plan["activation"].keys():
        parser.error("The lost publication case requires a socket to drop the reply and a path to observe it")
    for command in plan["hooks"].values():
        if not isinstance(command, list) or not command or not all(isinstance(arg, str) for arg in command):
            parser.error("Each hook must be a nonempty argument vector")
    args.output = args.output.resolve()
    args.output.mkdir(mode=0o700)
    print(json.dumps(Drill(plan, args).run(), indent=2))


if __name__ == "__main__":
    if sys.argv[1:2] == ["recovery-worker"]:
        _, _, plan, output, operation, timeout, action = sys.argv
        commands = Commands(json.loads(Path(plan).read_text()), Path(output), float(timeout), os.environ)
        result = recover(commands, operation, resume=action == "resume", stop_after_record=action == "seed-reaper",
                         interrupt_after=None if action in ("resume", "seed-reaper") else action)
        print(json.dumps({"result": result, "timings": commands.timings}))
    else:
        main()

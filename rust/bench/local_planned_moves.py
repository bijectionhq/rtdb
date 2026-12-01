#!/usr/bin/env python3
"""Verify planned RTDB cell moves using disposable loopback services."""

import argparse
from concurrent.futures import ThreadPoolExecutor
from contextlib import ExitStack
from copy import copy
from http.client import HTTPConnection
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
import json
import os
import signal
import socketserver
import subprocess
from pathlib import Path
import tempfile
import threading
import time
from urllib.parse import parse_qs, urlsplit
import uuid

from gateway_recovery_drill import (
    Commands, Gateway, assess_recovery, encode_basis, node_arguments, published_result, recovery_phases, retryable_gateway_error,
)
from local_gateway_recovery import (
    REGION, LocalCase, LoopbackLink, directory, endpoint, exchange, interrupt_reaper_directory, listener, reaper_event,
    reaper_event_time,
    start_minio, stop, wait_until, write_document,
)
from planned_move_load import WINDOW, planned_load
from v1_transact_commits import delete_op, put_op


RETIREMENT_CASE = "unattended-load-predecessor-retirement"
UPGRADE_CASE = "activation-reader-upgrade"
CONCURRENT_CASE = "unattended-concurrent-custody"
SATURATED_CASE = "unattended-saturated-custody"
BOUNDED_DELTA_CASE = "bounded-prepared-delta"
DURABLE_MOVE_CASES = ("durable-prepared-move-restarts", "durable-prepared-move-expiry")
PREPARED_DRAIN_CASES = ("durable-move-healthy", "durable-move-source-loss")
LOAD_CASES = ("unattended-load", "unattended-load-broker-restart", RETIREMENT_CASE)
PREPARED_REPLAY_CASES = {"unattended-prepared-replay": 1, "unattended-prepared-replay-restart": 65}
UNATTENDED_CASES = (
    "unattended-source-release", "unattended-source-restart", "unattended-source-expiry",
    *LOAD_CASES, *PREPARED_REPLAY_CASES,
)
INDEPENDENT_CASES = (
    "independent-custody", "independent-custody-source-expiry", "independent-custody-broker-restart", *UNATTENDED_CASES,
)
CASES = (*INDEPENDENT_CASES, CONCURRENT_CASE, SATURATED_CASE, BOUNDED_DELTA_CASE, *DURABLE_MOVE_CASES,
         *PREPARED_DRAIN_CASES, "source-release", "grant-expiry")
WRITE_GRANT_EXPIRY = "RTDB_ACTIVATION_WRITE_GRANT_EXPIRY"
SCALE_TAIL_WRITES = 8
SCALE_TAIL_WRITES_PER_SECOND = 10
GRANT_WINDOW_MS = 5000
JSON_LOGS = {
    "XTDB_LOG_FORMAT": "json", "XTDB_LOGGING_LEVEL": "info", "XTDB_LOGGING_LEVEL_RECOVERY": "info",
    "XTDB_LOG_JSON_TEMPLATE": "classpath:xtdb/logging/AwsCloudWatchLayout.json",
}
FULL_RECOVERY_EVENTS = ("Read prepared checkpoint image", "Folded full prepared checkpoint")
RUN_READ_EVENT = "Read prepared SQL run bytes"
POINT_PAGE_EVENT = "Read point event page"
SEALED_FRAME_BYTES = 64 * 1024 + 28


def open_gateway(gateway):
    def connect():
        try:
            return gateway.connect()
        except Exception as error:
            if not retryable_gateway_error(error, gateway.plan["database"], handshaking=True):
                raise
            return None

    return wait_until(connect, "Flight gateway session")


def read_rows(gateway, after):
    def read():
        try:
            return (gateway.read_rows(after),)
        except Exception as error:
            if not retryable_gateway_error(error, gateway.plan["database"], handshaking=True):
                raise
            return None

    rows, = wait_until(read, "Flight gateway readback")
    return rows


def put(gateway, sequence):
    connection = open_gateway(gateway)
    try:
        return gateway.put(connection, 0, sequence)
    finally:
        connection[0].close()


def load_history(gateway, count, *, null_payload_row=None):
    connection = None
    writes = []
    try:
        for sequence in range(1, count + 1):
            interrupted = False

            def acknowledge():
                nonlocal connection, interrupted
                if connection is None:
                    connection = open_gateway(gateway)
                try:
                    operation = (put_op(gateway.table, sequence, sequence ^ 0x5A5A, payload=None)
                                 if sequence == null_payload_row else None)
                    result = gateway.transact(connection, 0, sequence, operation=operation)
                except Exception as error:
                    if not retryable_gateway_error(error, gateway.plan["database"], handshaking=False):
                        raise
                    connection[0].close()
                    connection = None
                    interrupted = True
                    return None
                if result.pop("replayed") and not interrupted:
                    raise RuntimeError(f"Initial history write {sequence} reused a receipt")
                return result

            writes.append(wait_until(acknowledge, f"prepared history write {sequence}"))
    finally:
        if connection is not None:
            connection[0].close()
    return writes


def prepare_cells(fixture, shared, install_capacity=1):
    fixture.case = "planned-move"
    fixture.configure_journals()
    fixture.tls_and_broker()
    source, destination = (fixture.cells[name] for name in ("source", "destination"))
    fixture.provision_cell("source")
    destination_binding = fixture.bindings["destination"]
    if shared:
        destination.update(bucket=source["bucket"], vault=source["vault"])
        fixture.initialize_directory("destination")
        destination_binding = fixture.writer_binding
    else:
        fixture.provision_cell("destination")
    for cell in (source, destination):
        cell.update(pgwire=endpoint(), flight=endpoint(), installer=endpoint())
    source_node, _ = fixture.start_node("source", fixture.writer_binding)
    destination_node, _ = fixture.start_node("destination", destination_binding)
    source_gateway = fixture.start_gateway("source", fixture.writer_binding, install_capacity=install_capacity)
    destination_gateway = fixture.start_gateway("destination", destination_binding, install_capacity=install_capacity)
    fixture.admit_source()
    return source_node, source_gateway, destination_gateway, destination_node


def flight_pair(fixture, *, payload_bytes=0):
    run = uuid.uuid4()
    return tuple(Gateway(fixture.gateway_plan(fixture.cells[name]["flight"]), 10, run, payload_bytes=payload_bytes)
                 for name in ("source", "destination"))


def pause_object_custody(fixture, blocked_prefixes, waiting, release):
    endpoint = urlsplit(fixture.object_endpoint)
    observed = set()
    lock = threading.Lock()

    class Proxy(BaseHTTPRequestHandler):
        protocol_version = "HTTP/1.1"

        def log_message(self, format, *args):
            pass

        def forward(self):
            path = urlsplit(self.path)
            blocked = None
            if self.command == "PUT" and "legal-hold" in parse_qs(path.query, keep_blank_values=True):
                blocked = next((prefix for prefix in blocked_prefixes if path.path.startswith(prefix)), None)
            if blocked is not None:
                with lock:
                    observed.add(blocked)
                    if len(observed) == len(blocked_prefixes):
                        waiting.set()
                if not release.wait(50):
                    self.send_error(504)
                    return

            backend = HTTPConnection(endpoint.hostname, endpoint.port, timeout=30)
            try:
                body = self.rfile.read(int(self.headers.get("Content-Length", 0)))
                backend.request(self.command, self.path, body or None, dict(self.headers.items()))
                reply = backend.getresponse()
                payload = reply.read()
                self.send_response_only(reply.status)
                for name, value in reply.getheaders():
                    if name.lower() not in ("connection", "transfer-encoding", "content-length"):
                        self.send_header(name, value)
                length = reply.getheader("Content-Length") if self.command == "HEAD" else str(len(payload))
                if length is not None:
                    self.send_header("Content-Length", length)
                self.send_header("Connection", "close")
                self.end_headers()
                self.close_connection = True
                self.wfile.write(payload)
            except (BrokenPipeError, ConnectionResetError):
                pass
            finally:
                backend.close()

        do_DELETE = do_GET = do_HEAD = do_POST = do_PUT = forward

    server = ThreadingHTTPServer(("127.0.0.1", 0), Proxy)
    thread = threading.Thread(target=server.serve_forever, kwargs={"poll_interval": 0.1}, daemon=True)
    thread.start()
    fixture.stack.callback(server.server_close)
    fixture.stack.callback(server.shutdown)
    fixture.stack.callback(release.set)
    fixture.object_endpoint = f"http://127.0.0.1:{server.server_port}/"


def seed_attachment(fixture, helper, label, retained=()):
    source = fixture.cells["source"]
    return fixture.command(
        label, helper, fixture.bindings["source"], source["vault"], fixture.name,
        source["bucket"], fixture.object_endpoint, label, *retained,
        environment=fixture.cell_environment(source),
    ).decode().strip()


def provider_versions(fixture, candidate, label, prefix):
    listing = json.loads(fixture.command(
        label, "aws", "--no-cli-pager", "--endpoint-url", fixture.object_endpoint,
        "--region", REGION, "s3api", "list-object-versions", "--bucket", fixture.cells["destination"]["bucket"],
        "--prefix", f"multi/db/{candidate}/{prefix}",
    ))
    return {(entry["Key"], entry["VersionId"]): entry["Size"] for entry in listing.get("Versions", [])}


def versions(fixture, candidate, label):
    return set(provider_versions(fixture, candidate, label, "file/"))


def holds(fixture, file_versions, label="legal-hold"):
    held = set()
    for index, (key, version) in enumerate(sorted(file_versions)):
        args = ["aws", "--no-cli-pager", "--endpoint-url", fixture.object_endpoint, "--region", REGION,
                "s3api", "get-object-legal-hold", "--bucket", fixture.cells["destination"]["bucket"],
                "--key", key, "--version-id", version]
        reply = subprocess.run(args, env=fixture.environment, capture_output=True, timeout=30)
        if reply.returncode == 254 and b"(NoSuchObjectLockConfiguration)" in reply.stderr:
            status = "absent"
        else:
            reply.check_returncode()
            status = json.loads(reply.stdout)["LegalHold"]["Status"]
            if status not in ("ON", "OFF"):
                raise RuntimeError(f"Unknown status for the exact object hold: {status}")
        write_document(fixture.output / f"{label}-{index}.json", {"key": key, "version": version, "status": status})
        if status == "ON":
            held.add((key, version))
    return held


def source_slot(fixture):
    return directory(fixture.cells["source"]["directory"], {
        "deployment_by_name": {"name": fixture.name},
    })["optional_deployment"]


def restart_broker(fixture):
    fixture.broker_process.kill()
    if fixture.broker_process.wait(timeout=10) != -signal.SIGKILL:
        raise RuntimeError("The original activation broker did not crash at the requested boundary")
    fixture.broker.unlink(missing_ok=True)
    fixture.start_broker("broker-after-crash")


def activation_reader_upgrade(fixture, legacy):
    prepare_cells(fixture, shared=False)
    operation = str(uuid.uuid4())
    exact = ("--operation-id", operation, "--expected-incarnation", fixture.incarnation, "--expected-revision", "1")
    reader_socket = fixture.root / "reader.sock"
    commands = Commands({"rtdb": str(fixture.rtdb)}, fixture.output, 20, fixture.environment)

    def control(label, command, *args, socket=fixture.broker, **kwargs):
        return commands.operator(label, "multi-activation", command, fixture.name,
                                 "--authority-socket", socket, *exact, *args, **kwargs)

    def reader(binary, label, socket=reader_socket):
        process = fixture.process(label, binary, "multi-activation", "serve", "--authority-socket", socket,
                                  "--broker-config", fixture.broker_config)
        wait_until(lambda: exchange(socket), f"{label} activation socket")
        return process

    old = reader(legacy, "legacy-reader")
    control("begin", "begin-recovery", "--loss-policy", "accept-unknown-tail",
            "--cell-id", fixture.cells["destination"]["id"])
    frozen = control("freeze-disabled", "freeze-recovery")
    if not frozen["grants_closed"] or control("legacy-read", "recovery-status", socket=reader_socket) != frozen:
        raise RuntimeError("The legacy reader must see the exact closed recovery while expiry writes are disabled")
    stop(old)
    reader_socket.unlink(missing_ok=True)
    reader(fixture.rtdb, "upgraded-reader")
    if control("upgraded-read", "recovery-status", socket=reader_socket) != frozen:
        raise RuntimeError("The upgraded reader must see the same recovery before expiry writes are enabled")

    stop(fixture.broker_process)
    fixture.broker.unlink(missing_ok=True)
    fixture.environment[WRITE_GRANT_EXPIRY] = "1"
    fixture.start_broker("expiry-writer")
    control("freeze-enabled", "freeze-recovery")
    if control("read-after-enable", "recovery-status", socket=reader_socket) != frozen:
        raise RuntimeError("The upgraded reader must preserve the recovery identity after an expiry record is written")

    legacy_socket = fixture.root / "legacy-probe.sock"
    reader(legacy, "legacy-probe", legacy_socket)
    control("legacy-after-enable", "recovery-status", socket=legacy_socket, expected_error="rtdb/activation-state")
    return {"operation_id": operation, "legacy_read_before_enable": True,
            "upgraded_read_before_and_after_enable": True, "legacy_rejected_new_record": True}


def unattended_cutover(fixture, operation, source_node, destination_node, control, case, write_successor):
    source, destination = (fixture.cells[name] for name in ("source", "destination"))
    expiry = case == "unattended-source-expiry"
    restart = case == "unattended-source-restart"
    broker_restart = case == "unattended-load-broker-restart"
    restart_destination = case == "unattended-prepared-replay-restart"
    destination_directory = destination["directory"]
    if broker_restart or restart_destination:
        can_install = threading.Event()
        armed = threading.Event() if restart_destination else None
        observed = fixture.output / "destination-installation-gated.json"
        mode = "record" if restart_destination else "warm-reaper"
        host, port = listener(
            fixture.stack, socketserver.ThreadingTCPServer, ("127.0.0.1", 0),
            lambda connection: interrupt_reaper_directory(
                connection, destination["directory"], fixture.name, mode, observed, can_install, armed=armed,
            ),
        )
        destination_directory = f"{host}:{port}"
    fixture.configure_hosted_recovery()
    initial_slot = source_slot(fixture)
    if initial_slot["holder"] is None or len(initial_slot["serving_residences"]) != 1:
        raise RuntimeError(f"The test requires one registered source holder before cutover: {initial_slot}")

    if expiry:
        source_node.kill()
        source_node.wait(timeout=10)
    else:
        source_reaper, source_log = fixture.start_reaper("source-reaper", source["directory"], "source")
    destination_reaper, destination_log = fixture.start_reaper("destination-reaper", destination_directory)
    previous_phases = []
    initial_pickup = seal = None

    if case in PREPARED_REPLAY_CASES:
        wait_until(lambda: reaper_event(destination_reaper, destination_log, "Prepared recovery warmed", operation),
                   "the destination reaper and serving member to warm the exact checkpoint")
        if control("warmed-source-status", "recovery-status")["grants_closed"]:
            raise RuntimeError("The destination must warm up while the source grants remain open")
    if restart_destination:
        armed.set()
    started = time.monotonic()
    freeze_at = time.time()
    if restart:
        source_node.send_signal(signal.SIGSTOP)
    try:
        control("freeze", "freeze-recovery")
        if restart:
            fenced = wait_until(
                lambda: reaper_event(source_reaper, source_log, "Source drain fenced enrollment", operation),
                "source enrollment fence with a paused residence",
            )
            interrupted_slot = source_slot(fixture)
            if (not interrupted_slot["recovery_enrollment_closed"] or fenced["context"]["outstanding"] != "1"
                    or interrupted_slot["serving_residences"] != initial_slot["serving_residences"]):
                raise RuntimeError("The fence did not preserve the outstanding original residence")
            source_reaper.kill()
            source_reaper.wait(timeout=10)
            source_reaper, resumed_log = fixture.start_reaper("source-reaper-restarted", source["directory"], "source")
        if restart_destination:
            wait_until(observed.exists, "sealed recovery waiting for destination placement")
            seal = wait_until(lambda: reaper_event(destination_reaper, destination_log, "recovery phase", operation,
                                                   phase="record_source_seal", succeeded="true"),
                              "the durable source seal before killing the destination")
            initial_pickup = reaper_event(destination_reaper, destination_log, "Hosted recovery work picked up", operation)
            pending = control("before-destination-restart", "recovery-status")
            if pending["stage"] != "pending" or pending["sealed_source"] is None or pending["installation"] is not None:
                raise RuntimeError(f"The destination restart missed the sealed replay boundary: {pending}")
            destination_reaper.kill()
            if destination_reaper.wait(timeout=10) != -signal.SIGKILL:
                raise RuntimeError("The destination reaper exited before it could be killed")
            destination_node.kill()
            if destination_node.wait(timeout=10) != -signal.SIGKILL:
                raise RuntimeError("The warmed destination node exited before it could be killed")
            destination["control"] = endpoint()
            destination_node, _ = fixture.start_node("destination", fixture.bindings["destination"], label="destination-node-after-seal")
            previous_phases = recovery_phases(destination_log, operation)
            destination_reaper, destination_log = fixture.start_reaper("destination-reaper-restarted", destination["directory"])
        if broker_restart:
            wait_until(observed.exists, "the destination reaper's gated installation check")
            wait_until(lambda: reaper_event(destination_reaper, destination_log, "recovery phase", operation,
                                            phase="record_source_seal", succeeded="true"),
                       "the permanent source seal before broker crash")
            pending = control("before-crash", "recovery-status")
            standby = fixture.require_regional_placement("restoring")
            if (pending["stage"] != "pending" or not pending["grants_closed"]
                    or pending["installation"] is not None or not pending["sealed_source"]):
                raise RuntimeError("The broker crash requires a durable seal and a pending installation")
            restart_broker(fixture)
            if (control("restarted-status", "recovery-status") != pending
                    or fixture.require_regional_placement("restoring") != standby
                    or directory(destination["directory"], "deployment_occupancy")["deployment_occupancy"] != 1):
                raise RuntimeError("Broker restart changed the sealed cut, candidate, or charged standby")
    finally:
        if restart:
            source_node.send_signal(signal.SIGCONT)
        if broker_restart:
            can_install.set()

    ready = wait_until(lambda: reaper_event(destination_reaper, destination_log, "Hosted recovery work acknowledged", operation),
                       "unattended publication and destination installation")
    published = control("published", "recovery-status")
    if restart_destination:
        if published["stage"] != "published":
            raise RuntimeError("The successor must publish before the final destination crash")
        fixture.keeper_command("lose-quorum")
        fixture.link.set_paused(True)
        source["vault"].rename(source["vault"].with_name("withdrawn-source-vault"))
        destination_node.kill()
        if destination_node.wait(timeout=10) != -signal.SIGKILL:
            raise RuntimeError("The destination node exited before the publication interruption")
        destination["control"] = endpoint()
        cold_start_at = time.time()
        fixture.start_node("destination", fixture.bindings["destination"], label="destination-node-after-publication")
    successor, successor_ack_at, successor_ack_monotonic, queries = write_successor()
    cutover_seconds = successor_ack_monotonic - started
    fixture.require_regional_placement("live")
    final_slot = source_slot(fixture)
    if (expiry and final_slot["epoch"] != initial_slot["epoch"]
            or not expiry and final_slot["epoch"] <= initial_slot["epoch"]
            or restart and final_slot["epoch"] != interrupted_slot["epoch"]
            or final_slot.get("recovery_enrollment_closed", False) != (not expiry)
            or bool(final_slot["serving_residences"]) != expiry
            or (final_slot["holder"] is None) != (not expiry)
            or final_slot["lifecycle"] != "live"
            or directory(source["directory"], "deployment_occupancy")["deployment_occupancy"] != 1):
        raise RuntimeError(f"The source slot did not preserve custody and the exact enrollment result: {final_slot}")

    report = {"source_reaper_restarted": restart}
    if case in PREPARED_REPLAY_CASES:
        report["destination_reaper_restarted"] = restart_destination
        report["destination_warmed_before_freeze"] = True
        if restart_destination:
            if successor["position"] <= published["installation"]["source_cut"]["position"]:
                raise RuntimeError(f"The cold write did not advance the restored logical position: {successor}")
            report["destination_node_restarted_after_seal"] = True
            report["destination_node_reopened_after_publication"] = True
            report["source_vault_unavailable_on_reopen"] = True
            report["cold_start_to_first_ack_seconds"] = successor_ack_at - cold_start_at
        report.update(prepared_cutover_phases(destination_reaper, destination_log, operation,
                                             freeze_at, ready, successor_ack_at, initial_pickup, seal))
        report.update(checkpoint_cutover_io(fixture.output, freeze_at, successor_ack_at))
        report["prepared_sql_readback"] = prepared_sql_readback(fixture.output, freeze_at, queries)
        if report["cutover_checkpoint_reads"] or report["cutover_full_checkpoint_folds"]:
            raise RuntimeError(f"The prepared cutover opened or folded a full checkpoint before first write: {report}")
        if report["cutover_writer_page_bytes_by_process_role"]["node"] <= 0:
            raise RuntimeError(f"The successor must decide its first write using authenticated writer pages: {report}")
    if case in LOAD_CASES:
        report.update(broker_restarted=broker_restart, freeze_at_monotonic=started)
    queued = reaper_event(destination_reaper, destination_log, "Source drain queued", operation)
    if queued is None or queued["context"]["serving_cell"] != source["id"]:
        raise RuntimeError("The destination did not queue a drain at the signed serving cell")
    if not expiry:
        if not restart:
            fenced = reaper_event(source_reaper, source_log, "Source drain fenced enrollment", operation)
            resumed_log = source_log
        with resumed_log.open() as log:
            census = [json.loads(line) for line in log if line.startswith("{") and '"record_recovery_source_grants"' in line]
        drained = next((event for event in census if event["context"].get("operation_id") == operation
                        and event["context"].get("drained") == "true"), None)
        if not fenced or not drained:
            raise RuntimeError("The source worker did not certify the drained census")
        report["freeze_to_source_drain_observed_seconds"] = reaper_event_time(drained) - freeze_at
        report["notification_to_enrollment_fence_seconds"] = reaper_event_time(fenced) - reaper_event_time(queued)
    with destination_log.open() as log:
        events = [json.loads(line) for line in log if line.startswith("{")]
    replayed = [event["context"] for event in events if event.get("message") == "Replayed prepared recovery tail"]
    if replayed:
        [replay] = replayed
        report["prepared_replay"] = {name: int(replay[name]) for name in ("base_lsn", "sealed_lsn", "replayed_records")}
        report["seal_certificate_bytes"] = int(replay["certificate_bytes"])
        report["prepared_replay_bytes"] = {name: int(replay[name]) for name in ("source_tail_bytes", "tail_package_bytes")}
        report["prepared_replay_bytes"]["destination_replay_metadata_read_bytes"] = sum(
            int(event["context"]["bytes"]) for event in events
            if event.get("message") == "Read prepared replay metadata" and event["context"].get("operation_id") == operation
        )
        report["prepared_replay_image_bytes"] = int(replay["replay_base_bytes"])
        report["sealed_tail_package_bytes"] = int(replay["tail_package_bytes"])
    if case == RETIREMENT_CASE:
        stop(source_reaper)
    return published, successor, cutover_seconds, previous_phases + recovery_phases(destination_log, operation), report


def prepared_cutover_phases(reaper, log, operation, freeze_at, ready, ack_at, pickup=None, seal=None):
    pickup = pickup or reaper_event(reaper, log, "Hosted recovery work picked up", operation)
    seal = seal or reaper_event(reaper, log, "recovery phase", operation, phase="record_source_seal", succeeded="true")
    stage = reaper_event(reaper, log, "recovery phase", operation, phase="stage_total", succeeded="true")
    publication = reaper_event(reaper, log, "Hosted recovery publication started", operation)
    if not all((pickup, seal, stage, publication)):
        raise RuntimeError(f"Incomplete prepared cutover timings for {operation}. See {log}")
    return {
        "freeze_to_queue_pickup_seconds": reaper_event_time(pickup) - freeze_at,
        "freeze_to_seal_seconds": reaper_event_time(seal) - freeze_at,
        "final_stage_seconds": float(stage["context"]["elapsed_ms"]) / 1000,
        "seal_to_placement_ready_seconds": reaper_event_time(ready) - reaper_event_time(seal),
        "publication_and_rearm_seconds": reaper_event_time(ready) - reaper_event_time(publication),
        "placement_ready_to_first_ack_seconds": ack_at - reaper_event_time(ready),
    }


def checkpoint_cutover_io(output, freeze_at, successor_ack_at):
    phases = {"Read prepared checkpoint image": 0, "Wrote prepared restore root": 0}
    custody_checks = 0
    serving_reads = 0
    reads = {"reaper": 0, "node": 0}
    page_bytes = {"reaper": 0, "node": 0}
    catalog_bytes = {"reaper": 0, "node": 0}
    full_folds = 0
    logs = [*output.glob("destination-reaper*.log"), *output.glob("destination-node*.log")]
    for path in logs:
        role = "reaper" if path.name.startswith("destination-reaper") else "node"
        for line in path.read_text().splitlines():
            if not line.startswith("{"):
                continue
            try:
                event = json.loads(line)
            except json.JSONDecodeError:
                continue
            message = event.get("message")
            if message not in (*phases, "Verified prepared restore custody from metadata",
                               "Read prepared writer pages", "Opened prepared writer catalog", "Folded full prepared checkpoint"):
                continue
            if not freeze_at <= reaper_event_time(event) <= successor_ack_at:
                continue
            if message in phases:
                size = int(event["context"]["bytes"])
                phases[message] += size
                if message == "Read prepared checkpoint image":
                    reads[role] += 1
                    if role == "node":
                        serving_reads += size
            elif message == "Read prepared writer pages":
                page_bytes[role] += int(event["context"]["bytes"])
            elif message == "Opened prepared writer catalog":
                catalog_bytes[role] += int(event["context"]["bytes"])
            elif message == "Folded full prepared checkpoint":
                full_folds += 1
            else:
                custody_checks += 1
    return {
        "cutover_writer_page_bytes_by_process_role": page_bytes,
        "cutover_writer_catalog_bytes_by_process_role": catalog_bytes,
        "cutover_checkpoint_reads": sum(reads.values()),
        "cutover_full_checkpoint_folds": full_folds,
        "cutover_checkpoint_reads_by_process_role": reads,
        "cutover_checkpoint_read_bytes": phases["Read prepared checkpoint image"],
        "cutover_serving_checkpoint_read_bytes": serving_reads,
        "cutover_restore_root_written_bytes": phases["Wrote prepared restore root"],
        "prepared_custody_metadata_checks": custody_checks,
    }


def readback_log_sizes(output):
    return {path: path.stat().st_size for path in output.glob("destination-node*.log")}


def prepared_sql_readback(output, freeze_at, queries):
    events = []
    for path in output.glob("destination-node*.log"):
        offset = 0
        for line in path.read_bytes().splitlines(keepends=True):
            offset += len(line)
            if not line.startswith(b"{"):
                continue
            try:
                event = json.loads(line)
            except json.JSONDecodeError:
                continue
            message = event.get("message")
            if message in (*FULL_RECOVERY_EVENTS, RUN_READ_EVENT, POINT_PAGE_EVENT):
                events.append((reaper_event_time(event), path, offset, message, event.get("context", {})))
    events.sort(key=lambda event: event[0])

    def in_query(label, path, offset):
        start, end = queries[label][1].get(path, (0, 0))
        return start < offset <= end

    cold_end = queries["full_recovery"][1]
    for timestamp, path, offset, message, _ in events:
        if freeze_at <= timestamp and offset <= cold_end.get(path, (0, 0))[0] and message in FULL_RECOVERY_EVENTS:
            phase = next((label for label in queries if in_query(label, path, offset)), "between queries")
            raise RuntimeError(f"The prepared successor rebuilt its writer state {phase}: {message}")
    recovered = [(message, fields) for _, path, offset, message, fields in events
                 if in_query("full_recovery", path, offset) and message in FULL_RECOVERY_EVENTS]
    full_replays = {kind: sum(message == kind for message, _ in recovered) for kind in FULL_RECOVERY_EVENTS}
    if any(count != 1 for count in full_replays.values()):
        raise RuntimeError(f"Expected one full recovery from destination custody, observed {full_replays}")
    report = {}
    for label, (seconds, _) in queries.items():
        ranges = []
        pages = []
        for _, path, offset, message, fields in events:
            if not in_query(label, path, offset):
                continue
            if message == RUN_READ_EVENT:
                ranges.append({name: int(fields[name]) if name != "extent" else fields[name]
                               for name in ("extent", "start", "end", "bytes") if name in fields})
            elif message == POINT_PAGE_EVENT:
                pages.append({"extent": fields["extent"], "page": int(fields["page"]), "requested_columns": fields["columns"]})
        report[label] = {"latency_ms": seconds * 1000, "run_ranges": len(ranges),
                         "run_bytes": sum(span["bytes"] for span in ranges), "ranges": ranges, "point_pages": pages}
    point = report["first_point"]
    if point["run_bytes"] == 0:
        raise RuntimeError("The cold SQL point must read the prepared run")
    if "extent" in point["ranges"][0] and len(point["point_pages"]) != 1:
        raise RuntimeError(f"The cold SQL point must visit one prepared page: {point}")
    report["full_checkpoint_reads_before_recovery"] = 0
    report["full_checkpoint_folds_before_recovery"] = 0
    report["full_checkpoint_bytes"] = sum(int(fields["bytes"]) for message, fields in recovered
                                          if message == "Read prepared checkpoint image")
    return report


def retire_predecessor(fixture, operation, publication, workload):
    source, destination = (fixture.cells[name] for name in ("source", "destination"))
    handoff = {
        **fixture.recovery_order(operation), "successor": publication["binding"],
        "destination_cell": destination["id"],
    }

    def request(cell, action):
        return fixture.regional_request(cell, action, cell=source["id"], handoff=handoff)

    def storage(label, command):
        inventory = fixture.command(
            label, "aws", "--no-cli-pager", "--endpoint-url", fixture.object_endpoint, "--region", REGION,
            "s3api", command, "--bucket", source["bucket"], "--prefix", f"multi/db/{fixture.incarnation}/",
        )
        return json.loads(inventory) if inventory.strip() else {}

    if not storage("predecessor-versions-before", "list-object-versions").get("Versions"):
        raise RuntimeError("The predecessor must have provider versions before retirement")
    key_prefix = uuid.UUID(fixture.incarnation).hex
    generations = sorted(source["vault"].glob(f"{key_prefix}-*.key"))
    if not generations or any(slot.stat().st_size <= 1 for slot in generations):
        raise RuntimeError("The predecessor must have readable generation slots before retirement")
    started = time.monotonic()
    if request("source", "settle_predecessor") != {"outcome": "deferred"}:
        raise RuntimeError("The first settlement request must queue custody work")
    vacant = source_slot(fixture)
    if (vacant["lifecycle"] != "vacant" or not vacant.get("application_retirement_requested")
            or directory(source["directory"], "deployment_occupancy")["deployment_occupancy"] != 0):
        raise RuntimeError(f"Drained predecessor custody should remain queued without occupying a serving slot: {vacant}")
    capacity_available = time.monotonic()
    fresh_id = str(uuid.uuid4())
    fresh = fixture.regional_request("source", "admit_install", name="reclaimed-slot", authority=fresh_id,
                                    cell=source["id"], attempt=1)
    if fresh["outcome"] != "admitted" or fresh["authority"] != fresh_id:
        raise RuntimeError(f"Could not reuse the predecessor's serving capacity: {fresh}")

    deleted = fixture.output / "predecessor-deleted-before-receipt.json"
    host, port = listener(
        fixture.stack, socketserver.ThreadingTCPServer, ("127.0.0.1", 0),
        lambda connection: interrupt_reaper_directory(
            connection, source["directory"], fixture.name, "predecessor-deleted", deleted,
        ),
    )
    reaper, _ = fixture.start_reaper("source-retirement-reaper", f"{host}:{port}", "source")
    wait_until(deleted.exists, "committed predecessor deletion before its signed receipt", timeout=60)
    reaper.kill()
    if reaper.wait(timeout=10) != -signal.SIGKILL:
        raise RuntimeError("The retirement reaper did not crash at the requested boundary")
    if request("destination", "inspect_predecessor") != {"outcome": "deferred"}:
        raise RuntimeError("The signed settlement receipt became visible before the interruption")
    tombstone = json.loads(deleted.read_bytes())
    if (not tombstone.get("disposal") or not tombstone.get("application_retirement_requested")
            or tombstone["lifecycle"] != "deleted"):
        raise RuntimeError("The predecessor tombstone must retain durable receipt publication work")
    inventory = storage("predecessor-versions-after", "list-object-versions")
    if inventory.get("Versions") or inventory.get("DeleteMarkers") or storage(
        "predecessor-uploads-after", "list-multipart-uploads",
    ).get("Uploads"):
        raise RuntimeError("Retirement left fenced predecessor objects or uploads")
    if (sorted(source["vault"].glob(f"{key_prefix}-*.key")) != generations
            or any(slot.stat().st_size != 1 or slot.read_bytes() != b"\x02" for slot in generations)):
        raise RuntimeError("Retirement must tombstone every predecessor generation slot")

    fixture.start_reaper("source-retirement-restarted", source["directory"], "source")

    def signed_receipt():
        reply = request("destination", "inspect_predecessor")
        return reply if reply["outcome"] == "predecessor_settled" else None

    receipt = wait_until(signed_receipt, "signed predecessor receipt from the restarted reaper", timeout=40)
    if (request("source", "settle_predecessor") != receipt or receipt["handoff"] != handoff
            or not receipt["permanently_fenced"] or not receipt["duties_settled_or_transferred"]
            or len(bytes.fromhex(receipt["receipt_id"])) != 32):
        raise RuntimeError("The predecessor retry changed the exact signed settlement")
    final = source_slot(fixture)
    if (final.get("application_retirement_requested") or final.get("disposal") != tombstone["disposal"]
            or directory(source["directory"], "deployment_occupancy")["deployment_occupancy"] != 1):
        raise RuntimeError("Predecessor settlement changed the disposal evidence or reclaimed capacity twice")
    settled = time.monotonic()
    workload.wait_warm("destination", 4, after=settled)
    return {
        "retirement_receipt": receipt,
        "predecessor_key_tombstones": len(generations),
        "settle_request_to_capacity_available_seconds": capacity_available - started,
        "settle_request_to_signed_receipt_seconds": settled - started,
        "predecessor_reaper_restarted": True,
    }


def verify_held_history(fixture, commands, candidate, prefix, base, sealed, report, *, source_unavailable=False):
    after = provider_versions(fixture, candidate, "published-lineage-prefix", "lineage-prefix/")
    suffix = provider_versions(fixture, candidate, "published-lineage-suffix", "lineage/")
    if after != prefix or len(suffix) != 1 or holds(fixture, prefix.keys() | suffix.keys(), "lineage-hold") != prefix.keys() | suffix.keys():
        raise RuntimeError("Publication must hold the original prefix version and one sealed suffix version")
    [prefix_bytes] = prefix.values()
    [suffix_bytes] = suffix.values()
    variable = 40 * (sealed - base) + 32 * base.bit_count()
    receipt_bytes = suffix_bytes - report["seal_certificate_bytes"] - variable
    if not 0 < receipt_bytes <= 2048:
        raise RuntimeError(f"The sealed lineage includes unexpected bytes beyond its seal, frontier and tail: {suffix_bytes}")
    report.update(prepared_prefix_bytes=prefix_bytes, sealed_lineage_bytes=suffix_bytes,
                  lineage_receipt_bytes=receipt_bytes)

    if not source_unavailable:
        fixture.keeper_command("lose-quorum")
        fixture.link.set_paused(True)
    source = json.loads(fixture.bindings["source"].read_text())
    target = fixture.cells["destination"]
    for label, position in (("prefix", 1), ("suffix", sealed)):
        proof = commands.operator(
            f"held-{label}-inclusion", "multi-backup", "lineage-inclusion-held", "--database", fixture.name,
            "--authority-id", fixture.authority, "--authority-journal", fixture.activation_profile,
            "--expected-incarnation", fixture.incarnation, "--expected-revision", "1",
            "--application-anchor", source["anchor"], "--application-stream", fixture.incarnation.replace("-", ""),
            "--position", str(position), "--bucket", target["bucket"], "--region", REGION, "--s3-endpoint", fixture.object_endpoint,
        )
        if not isinstance(proof, str) or not proof:
            raise RuntimeError(f"The held lineage did not prove position {position}")
    report["lineage_verified_without_source_quorum"] = True


def move_commands(fixture, operation):
    source, destination = (fixture.cells[name] for name in ("source", "destination"))
    plan = {"rtdb": str(fixture.rtdb)}
    for name, cell in fixture.cells.items():
        plan[name] = {
            "journal": str(fixture.bindings[name]), "key_vault": str(cell["vault"]),
            "bucket": cell["bucket"], "region": REGION, "s3_endpoint": fixture.object_endpoint,
        }
    plan["source"].update(incarnation=fixture.incarnation, revision=1)
    environment = {
        **fixture.environment, **JSON_LOGS, "RTDB_ACTIVATION_AUTHORITY_ID": fixture.authority,
        "RTDB_ACTIVATION_JOURNAL": str(fixture.activation_profile),
    }
    output = fixture.output / "operator"
    output.mkdir()
    commands = Commands(plan, output, 120, environment)
    exact = ["--operation-id", operation, "--expected-incarnation", fixture.incarnation, "--expected-revision", "1"]
    target = ["--database", fixture.name, *node_arguments(plan["destination"])]
    stage_args = [*target, *exact, "--source-cell-id", source["id"], *node_arguments(plan["source"], "source-")]

    def control(label, command, *args, **kwargs):
        return commands.operator(label, "multi-activation", command, fixture.name,
                                 "--authority-socket", fixture.broker, *exact, *args, **kwargs)

    return plan, commands, control, stage_args


def export_move(fixture, commands, source, plan, archive, *, label="export"):
    commands.operator(label, "multi-backup", "export-hosted", "--database", fixture.name,
                      "--archive", archive, "--incarnation", fixture.incarnation, "--authority-id", fixture.authority,
                      "--authority-journal", fixture.activation_profile, *node_arguments(plan["source"]), "--cell-id", source["id"])


def prepared_first_write(gateway, connection, candidate, writes):
    original = writes[0]
    retried = gateway.transact(connection, 0, original["row"])
    if (not retried["replayed"] or retried["incarnation"] != candidate
            or any(retried[field] != original[field] for field in ("key", "position", "system_time"))):
        raise RuntimeError(f"The successor changed the prepared receipt: {retried}")
    return gateway.put(connection, 0, len(writes) + 1, requires_written={**original, "incarnation": candidate})


def concurrent_custody(fixture, helper, blocked_count=1):
    waiting, release = threading.Event(), threading.Event()
    blocked_prefixes = []
    pause_object_custody(fixture, blocked_prefixes, waiting, release)
    prepare_cells(fixture, shared=False, install_capacity=blocked_count + 1)
    source, destination = (fixture.cells[name] for name in ("source", "destination"))

    def named_deployment(label):
        move = copy(fixture)
        move.name = f"local-recovery-{label}"
        move.deployment = str(uuid.uuid4())
        move.output = fixture.output / label
        move.output.mkdir()
        move.admit_source()
        return move

    def prepare(move, base_writes):
        source_gateway, target_gateway = flight_pair(move)
        operation = str(uuid.uuid4())
        plan, commands, control, stage_args = move_commands(move, operation)
        if blocked_count == 1:
            seed_attachment(move, helper, "early-attachment")
        writes = load_history(source_gateway, base_writes)
        control("begin", "begin-recovery", "--loss-policy", "lossless", "--cell-id", destination["id"])
        archive = move.root / f"{move.name}.backup"
        export_move(move, commands, source, plan, archive)
        staged = commands.operator("prestage", "multi-backup", "prestage",
                                   *stage_args, "--archive", archive, cell=destination["id"])
        selected = control("prestage-status", "recovery-status")
        if (selected["grants_closed"] or staged["replay_base"] != staged["source_cut"]
                or not staged["prepared_checkpoint"]):
            raise RuntimeError(f"Expected a pre-staged replay base with source grants open: {staged}")
        move.prepare_destination(operation)
        writes.append(put(source_gateway, len(writes) + 1))
        return operation, control, selected["candidate"], target_gateway, writes, plan["source"]

    blocked_deployments = [fixture, *(named_deployment(f"blocked-{index}") for index in range(1, blocked_count))]
    blocked_moves = [prepare(move, 12 if blocked_count == 1 else 3) for move in blocked_deployments]
    healthy_move = prepare(named_deployment("healthy"), 16)
    blocked_prefixes.extend(f"/{destination['bucket']}/multi/db/{move[2]}/" for move in blocked_moves)
    fixture.configure_hosted_recovery()
    fixture.start_reaper("source-reaper", source["directory"], "source")
    reaper, log = fixture.start_reaper("destination-reaper", destination["directory"])

    def finish(move, freeze_at):
        operation, control, candidate, gateway, writes, predecessor = move
        try:
            ready = wait_until(lambda: reaper_event(reaper, log, "Hosted recovery work acknowledged", operation),
                               f"destination installation for {gateway.plan['database']} ({operation})", timeout=20)
        except RuntimeError as error:
            observed = control("after-installation-timeout", "recovery-status")
            raise RuntimeError(f"{error}. Signed recovery status is {observed['stage']}. See {log}") from error
        published = control("published", "recovery-status")
        result = published_result(published, operation, predecessor, candidate)
        connection = open_gateway(gateway)
        try:
            successor = prepared_first_write(gateway, connection, candidate, writes)
            ack_at = time.time()
        finally:
            connection[0].close()
        if successor["incarnation"] != candidate or successor["position"] <= result["restored_source_position"]:
            raise RuntimeError(f"The new receipt did not advance the exact published binding: {successor}")
        stream = f"StreamId({uuid.UUID(predecessor['incarnation']).int})"
        replay = reaper_event(reaper, log, "Replayed prepared recovery tail", None, stream=stream)
        if not replay or int(replay["context"]["replayed_records"]) <= 0:
            raise RuntimeError(f"The destination must replay the tail of the prepared base for {operation}")
        return result, successor, ack_at, prepared_cutover_phases(reaper, log, operation, freeze_at, ready, ack_at)

    blocked_freezes = []
    for _, control, *_ in blocked_moves:
        blocked_freezes.append(time.time())
        control("freeze", "freeze-recovery")
    try:
        if not waiting.wait(35):
            raise RuntimeError(f"Expected {blocked_count} moves to reach the object custody gate")
        gate_entered_at = time.time()
        healthy_freeze = time.time()
        healthy_move[1]("freeze", "freeze-recovery")
        healthy_finished = finish(healthy_move, healthy_freeze)
        for operation, control, *_ in blocked_moves:
            pending = control("while-healthy-serves", "recovery-status")
            if (pending["stage"] != "pending" or not pending["sealed_source"] or pending["installation"] is not None
                    or reaper_event(reaper, log, "Hosted recovery work acknowledged", operation)):
                raise RuntimeError(f"A move advanced past object custody while the gate was closed: {pending}")
    finally:
        gate_released_at = time.time()
        release.set()
    blocked_finished = [finish(move, frozen) for move, frozen in zip(blocked_moves, blocked_freezes)]
    io = checkpoint_cutover_io(fixture.output, blocked_freezes[0], max(finished[2] for finished in blocked_finished))
    if (io["cutover_checkpoint_reads"] or io["cutover_full_checkpoint_folds"]
            or not io["cutover_writer_page_bytes_by_process_role"]["node"]):
        raise RuntimeError(f"The prepared cutovers must use authenticated writer pages: {io}")

    def readback(move, finished):
        result, successor, _, timings = finished
        gateway, writes, predecessor = move[3:]
        recovered = assess_recovery([*writes, successor], predecessor["incarnation"], result["restored_source_position"],
                                    read_rows(gateway, successor))
        if recovered["source_acknowledged_writes_lost"]:
            raise RuntimeError(f"{move[0]} lost an acknowledged write: {recovered}")
        return {**result, **recovered, **timings}

    blocked_reports = [readback(move, finished) for move, finished in zip(blocked_moves, blocked_finished)]
    return {
        **io, "blocked": blocked_reports[0], "healthy": readback(healthy_move, healthy_finished),
        "blocked_moves": blocked_reports, "activation_shards": 1, "moves_at_custody_gate": blocked_count,
        "healthy_ack_before_custody_release_seconds": gate_released_at - healthy_finished[2],
        "custody_pause_seconds": gate_released_at - gate_entered_at,
    }


def independent_move(fixture, helper, case, history_writes=None, *, payload_bytes=0):
    broker_restart = case == "independent-custody-broker-restart"
    expiry = case.endswith("-expiry") or broker_restart
    unattended = case in UNATTENDED_CASES
    loaded = case in LOAD_CASES
    base_writes = history_writes or PREPARED_REPLAY_CASES.get(case)
    if base_writes:
        fixture.environment = {**fixture.environment, **JSON_LOGS, "XTDB_LOGGING_LEVEL_QUERY_POINT": "debug"}
    source_node, _, _, destination_node = prepare_cells(fixture, shared=False)
    source, destination = (fixture.cells[name] for name in ("source", "destination"))
    broker = json.loads(fixture.broker_config.read_bytes())
    broker["source"] = {
        "incarnation": fixture.incarnation, "cell": source["id"], "journal_binding": str(fixture.bindings["source"]),
    }
    stop(fixture.broker_process)
    fixture.broker.unlink(missing_ok=True)
    fixture.broker_config = fixture.root / "broker-with-source.json"
    write_document(fixture.broker_config, broker)
    fixture.start_broker("broker-with-source")

    source_gateway, target_gateway = flight_pair(fixture, payload_bytes=payload_bytes)
    first = seed_attachment(fixture, helper, "early-attachment")
    null_payload_row = 2 if payload_bytes and base_writes >= 2 else None
    writes = load_history(source_gateway, base_writes or 1, null_payload_row=null_payload_row)
    operation = str(uuid.uuid4())
    plan, commands, control, stage_args = move_commands(fixture, operation)
    if loaded:
        source_gateway.timeout = target_gateway.timeout = 2
        workload = fixture.stack.enter_context(planned_load(fixture, operation, (source_gateway, target_gateway), writes[0]))
    control("begin", "begin-recovery", "--loss-policy", "lossless", "--cell-id", destination["id"])
    archive = fixture.root / "early.backup"
    export_move(fixture, commands, source, plan, archive)
    if loaded:
        workload.wait_warm("source", WINDOW)
        prestage_started = time.monotonic()
        early = commands.operator("prestage", "multi-backup", "prestage",
                                  *stage_args, "--archive", archive, cell=destination["id"])
        prestage_finished = time.monotonic()
        concurrent = sum(prestage_started <= event["end"] <= prestage_finished
                         for event in workload.successes("write", "source"))
    else:
        acknowledgements = []
        with ThreadPoolExecutor(max_workers=1) as pool:
            staging = pool.submit(commands.operator, "prestage", "multi-backup", "prestage",
                                  *stage_args, "--archive", archive, cell=destination["id"])
            for sequence in range(len(writes) + 1, len(writes) + (2 if base_writes else 17)):
                if staging.done():
                    break
                writes.append(put(source_gateway, sequence))
                acknowledgements.append(commands.now())
            early = staging.result()
        start, end = commands.timings["prestage"]
        concurrent = sum(start <= at <= end for at in acknowledgements)
    selected = control("prestage-status", "recovery-status")
    candidate = selected["candidate"]
    if selected["grants_closed"] or early["staged_files"] != 1 or concurrent == 0:
        raise RuntimeError(f"Expected a pre-staged file and continued source writes, got {early}")
    if base_writes and early["replay_base"] != early["source_cut"]:
        raise RuntimeError(f"Expected a durable replay base at the verified export cut, got {early}")
    all_staged = versions(fixture, candidate, "prestage-versions")
    base_key = early.get("prepared_checkpoint")
    checkpoint_versions = {item for item in all_staged if item[0] == f"multi/{base_key}"}
    if base_writes and len(checkpoint_versions) != 1:
        raise RuntimeError("The destination must prepare one exact checkpoint object version before fencing")
    staged_versions = all_staged - checkpoint_versions
    resumed = commands.operator("prestage-retry", "multi-backup", "prestage",
                               *stage_args, "--archive", archive, cell=destination["id"])
    if early != resumed or len(staged_versions) != 1 or versions(fixture, candidate, "retry-versions") != all_staged:
        raise RuntimeError("Pre-stage retry changed the durable provider version")

    if base_writes:
        lineage_prefix = provider_versions(fixture, candidate, "prestage-lineage-prefix", "lineage-prefix/")
        if len(lineage_prefix) != 1:
            raise RuntimeError("Pre-stage must choose one exact lineage prefix version")

    busy_name, busy_id = "occupied-slot", str(uuid.uuid4())
    busy = fixture.regional_request("destination", "admit_install", name=busy_name, authority=busy_id,
                                    cell=destination["id"], attempt=1)
    if busy["outcome"] != "admitted":
        raise RuntimeError(f"Expected the last destination capacity slot to be charged, got {busy}")
    deferred = fixture.regional_request("destination", "prepare_recovery", cell=destination["id"],
                                        recovery=fixture.recovery_order(operation))
    if deferred["outcome"] != "deferred" or fixture.destination_record() is not None:
        raise RuntimeError(f"A full destination unexpectedly admitted the standby, got {deferred}")
    control("freeze-refused", "freeze-recovery", expected_error="rtdb/recovery-standby-required")
    if loaded:
        checkpoint = fixture.hook({"hook": "checkpoint", "incarnation": fixture.incarnation})["manifest"]
        if not checkpoint:
            raise RuntimeError("Maintenance did not advance the live source checkpoint after pre-staging")
        workload.wait_warm("source", 4, after=time.monotonic())
    elif unattended and not base_writes:
        writes.append(put(source_gateway, len(writes) + 1))
        source_node.terminate()
        if source_node.wait(timeout=55) != 0:
            raise RuntimeError("The initial source node did not shut down cleanly")
        parked_source = source_slot(fixture)
        if parked_source["holder"] is not None or parked_source["serving_residences"] != []:
            raise RuntimeError(f"The initial source node did not release its residence: {parked_source}")
    elif history_writes is None:
        writes.append(put(source_gateway, len(writes) + 1))
        if not base_writes:
            stop(source_node)
    if not loaded and not base_writes:
        seed_attachment(fixture, helper, "late-attachment", [first])
        source["control"] = endpoint()
        source_node, _ = fixture.start_node("source", fixture.writer_binding, label="source-restarted")

    busy_binding = fixture.regional_request("destination", "active_binding", name=busy_name, authority=busy_id)
    parked = fixture.regional_request("destination", "park_regional", name=busy_name, authority=busy_id,
                                      cell=destination["id"], park={
        "operation_id": str(uuid.uuid4()), "binding": {"incarnation": busy_binding["active_incarnation"], "revision": 1},
        "cell": destination["id"], "serving_epoch": 0,
    })
    if parked["outcome"] != "regional_parked":
        raise RuntimeError(f"The capacity holder was not parked, got {parked}")
    prepared = fixture.prepare_destination(operation)
    standby = fixture.require_regional_placement("restoring")
    if (standby.get("recovery_standby", {}).get("operation") != operation
            or fixture.prepare_destination(operation) != prepared or fixture.destination_record() != standby
            or directory(destination["directory"], "deployment_occupancy")["deployment_occupancy"] != 1):
        raise RuntimeError("The exact holderless standby was not charged once")

    scale_workload = {}
    if loaded:
        source_probe = workload.probe("source")
    elif history_writes is not None:
        connection = open_gateway(source_gateway)
        try:
            started = time.monotonic()
            sent_at = []
            for index in range(SCALE_TAIL_WRITES):
                scheduled = started + index / SCALE_TAIL_WRITES_PER_SECOND
                time.sleep(max(0, scheduled - time.monotonic()))
                sent_at.append(time.monotonic() - started)
                writes.append(source_gateway.put(connection, 0, len(writes) + 1))
        finally:
            connection[0].close()
        scale_workload = {"history_writes": history_writes, "payload_bytes_per_row": payload_bytes, "post_stage_writes": SCALE_TAIL_WRITES,
                          "target_writes_per_second": SCALE_TAIL_WRITES_PER_SECOND, "write_offsets_seconds": sent_at}
    else:
        writes.append(put(source_gateway, len(writes) + 1))

    ordinary_rows = read_rows(source_gateway, writes[-1]) if base_writes and not loaded else None

    def write_successor():
        if loaded:
            successor = workload.wait_warm("destination", 1)[0]["receipt"]
            return successor, time.time(), time.monotonic(), {}
        if not base_writes:
            successor = put(target_gateway, len(writes) + 1)
            return successor, time.time(), time.monotonic(), {}
        connection = open_gateway(target_gateway)
        queries = {}

        def query(label, sql, **scope):
            before = readback_log_sizes(fixture.output)
            started = time.monotonic()
            rows = target_gateway.query(connection, sql, **scope)
            seconds = time.monotonic() - started
            after = readback_log_sizes(fixture.output)
            queries[label] = (seconds, {path: (before.get(path, 0), end) for path, end in after.items()})
            return rows

        try:
            table = f"public.{target_gateway.table}"
            original = writes[0]
            original_restored = {**original, "incarnation": candidate}
            prepared_cut = {**writes[base_writes - 1], "incarnation": candidate}

            def point(acknowledgement, *, wide=False):
                payload = ", payload" if wide else ""
                return (f"SELECT _id, v, _rtdb_written_basis{payload} FROM {table} "
                        f"WHERE _id = {acknowledgement['row']}")

            def row(acknowledgement):
                identity = acknowledgement["row"]
                return [{"_id": identity, "v": identity ^ 0x5A5A, "_rtdb_written_basis": encode_basis(acknowledgement)}]

            historical_sql = f"SELECT count(*) AS n, sum(v) AS checksum FROM {table}"
            historical_expected = [{"n": base_writes, "checksum": sum(write["row"] ^ 0x5A5A for write in writes[:base_writes])}]
            if query("first_point", point(original), after=original) != row(original_restored):
                raise RuntimeError("Cold SQL returned the wrong pre-staged row or written basis")
            if query("missing_point", point({"row": 0}), exactly=prepared_cut):
                raise RuntimeError("Cold SQL found a row outside the prepared history")
            if payload_bytes:
                full_point = point(original, wide=True)
                full_row = [{**row(original_restored)[0], "payload": target_gateway.row_payload(original["row"])}]
                if query("wide_point", full_point, exactly=prepared_cut) != full_row:
                    raise RuntimeError("Cold SQL returned the wrong wide payload")
                if null_payload_row is not None:
                    prepared_null = {**writes[null_payload_row - 1], "incarnation": candidate}
                    if query("prepared_null_payload", point(prepared_null, wide=True), exactly=prepared_cut) != [{**row(prepared_null)[0], "payload": None}]:
                        raise RuntimeError("Cold SQL returned payload bytes for a prepared null")
            if query("historical_scan", historical_sql, exactly=prepared_cut) != historical_expected:
                raise RuntimeError("Cold SQL returned the wrong prepared historical cut")
            sealed_tail = {**writes[-1], "incarnation": candidate}
            if query("sealed_tail", point(sealed_tail), after=writes[-1]) != row(sealed_tail):
                raise RuntimeError("Cold SQL omitted the certified tail")
            if payload_bytes:
                tail_row = [{**row(sealed_tail)[0], "payload": target_gateway.row_payload(sealed_tail["row"])}]
                if query("sealed_tail_payload", point(sealed_tail, wide=True), after=writes[-1]) != tail_row:
                    raise RuntimeError("Cold SQL omitted the payload from the certified tail")
            successor = prepared_first_write(target_gateway, connection, candidate, writes)
            acknowledged_at, acknowledged_monotonic = time.time(), time.monotonic()
            if query("read_after_write", point(successor), after=successor) != row(successor):
                raise RuntimeError("Cold SQL omitted the successor's guarded write")
            if payload_bytes:
                entity = original["row"]
                null = target_gateway.transact(connection, 0, len(writes) + 2, row=entity,
                                               operation=put_op(target_gateway.table, entity, entity ^ 0x5A5A, payload=None))
                if query("null_payload", full_point, after=null) != [{**row(null)[0], "payload": None}]:
                    raise RuntimeError("Cold SQL returned the earlier payload for the new null version")
                if query("historical_payload", full_point, exactly=prepared_cut) != full_row:
                    raise RuntimeError("Cold SQL lost the prepared payload after a newer null version")
                tombstone = target_gateway.transact(connection, 0, len(writes) + 3, row=entity,
                                                    operation=delete_op(target_gateway.table, entity))
                if query("deleted_payload", full_point, after=tombstone):
                    raise RuntimeError("Cold SQL returned a payload for a deleted row")
                target_gateway.transact(connection, 0, len(writes) + 4, row=entity)
            if query("full_recovery", "SELECT 1 AS one", exactly={"incarnation": candidate, "position": 0}) != [{"one": 1}]:
                raise RuntimeError("The successor could not recover the complete historical state")
            if (query("point_after_recovery", point(successor), after=successor) != row(successor)
                    or query("scan_after_recovery", historical_sql, exactly=prepared_cut) != historical_expected):
                raise RuntimeError("SQL readback changed after full writer recovery")
            if payload_bytes and query("wide_point_after_recovery", full_point, exactly=prepared_cut) != full_row:
                raise RuntimeError("The prepared payload changed after full writer recovery")
            return successor, acknowledged_at, acknowledged_monotonic, queries
        finally:
            connection[0].close()

    if unattended:
        published, successor, cutover_seconds, timings, report = unattended_cutover(
            fixture, operation, source_node, destination_node, control, case, write_successor,
        )
        if (base_writes, payload_bytes) == (512, 4096):
            readback = report["prepared_sql_readback"]
            point = readback["first_point"]
            data_extents = [span["extent"] for span in point["ranges"] if "/data/" in span.get("extent", "")]
            if not (len(data_extents) == 1 and data_extents[0].endswith(".scan.arrow")):
                raise RuntimeError(f"The wide fixture's narrow point must use one compact data range: {point}")
            wide = readback["wide_point"]
            compact = [span for span in wide["ranges"] if span["extent"].endswith(".scan.arrow")]
            payload = [span for span in wide["ranges"] if "/data/" in span["extent"] and not span["extent"].endswith(".scan.arrow")]
            if not (wide["run_ranges"] == 2 and len(compact) == len(payload) == 1 and 0 < payload[0]["bytes"] <= 2 * SEALED_FRAME_BYTES):
                raise RuntimeError(f"The wide point must use a compact page and one payload range: {wide}")
            for name in ("prepared_null_payload", "sealed_tail_payload", "null_payload", "deleted_payload"):
                if any("/data/" in span["extent"] and not span["extent"].endswith(".scan.arrow") for span in readback[name]["ranges"]):
                    raise RuntimeError(f"{name} fetched a payload from the prepared base: {readback[name]}")
        staged = None
        final_versions = versions(fixture, candidate, "sealed-versions")
        installation = published["installation"]
        cut = installation["source_cut"]["lsn"]
        if (cut <= early["source_cut"]["through"] or cut != published["sealed_segment_end"]
                or not installation["key_hold"] or not installation["hold"] or not installation["objects_sha256"]):
            raise RuntimeError("The unattended installer did not publish custody of the exact final cut")
        held_files = holds(fixture, final_versions)
        if loaded:
            if held_files or final_versions != all_staged:
                raise RuntimeError(f"The live checkpoint dropped the seed attachment but final staging used {held_files}")
            report["excluded_stale_file_versions"] = sorted(staged_versions)
        elif (not staged_versions < held_files or len(held_files - all_staged) != (1 if base_writes else 2)
              or held_files & checkpoint_versions != (checkpoint_versions if base_writes else set())
              or final_versions - checkpoint_versions != held_files - checkpoint_versions):
            raise RuntimeError("Unattended staging must reuse the pre-staged version and copy the exact final delta")
        if base_writes:
            base = early["replay_base"]["through"]
            if report.get("prepared_replay") != {"base_lsn": base, "sealed_lsn": cut, "replayed_records": cut - base}:
                raise RuntimeError(f"The reaper did not replay exactly the sealed journal tail: {report}")
            report["writes_in_prepared_base"] = base_writes
        elif "prepared_replay" in report:
            raise RuntimeError("A trimmed source must install from the newer retained checkpoint")
    else:
        enrolled = source_slot(fixture)
        if enrolled["holder"] is None or not enrolled["serving_residences"]:
            raise RuntimeError("The cutover requires a live, enrolled source holder")
        if expiry:
            source_node.kill()
            source_node.wait()
        cutover_started = commands.now()
        control("freeze", "freeze-recovery")
        order = fixture.recovery_order(operation)

        def drain_source():
            started = time.monotonic()
            reply = fixture.regional_request("source", "drain_recovery_source",
                                             cell=source["id"], recovery=order, discard_reply=not expiry)
            return reply, time.monotonic() - started

        with ThreadPoolExecutor(max_workers=1) as pool:
            drain = pool.submit(drain_source)
            sealed = control("seal", "seal-source")["sealed_source"]
            if sealed["through"] <= early["source_cut"]["through"]:
                raise RuntimeError("The final seal did not advance beyond the pre-stage cut")
            staged = commands.operator("stage", "multi-backup", "stage", *stage_args, cell=destination["id"])
            if staged["source_lsn"] != sealed["through"] or staged["destination_incarnation"] != candidate:
                raise RuntimeError("Final staging changed the certified source cut or candidate")
            custody = [*target, "--authority-id", fixture.authority, "--cell-id", destination["id"],
                       "--incarnation", candidate, "--stage-receipt", output / "stage.stdout"]
            acquired = commands.operator("acquire", "multi-backup", "acquire-object-holds", *custody)
            held_files = {(entry["key"], entry["version"]) for entry in acquired["held_versions"]
                          if entry["key"].startswith(f"multi/db/{candidate}/file/")}
            if (not acquired["object_holds_verified"] or not staged_versions < held_files
                    or len(held_files - staged_versions) != 2 or held_files & checkpoint_versions
                    or versions(fixture, candidate, "sealed-versions") - checkpoint_versions != held_files):
                raise RuntimeError("Final custody must retain the pre-staged version and hold one late file and its relocation index")
            if broker_restart:
                if drain.result()[0] != {"outcome": "deferred"}:
                    raise RuntimeError("The source holder must remain outstanding at the broker crash")
                pending = control("before-crash", "recovery-status")
                if (pending["stage"] != "pending" or not pending["grants_closed"] or pending["installation"] is not None
                        or pending["sealed_source"] != sealed or pending["candidate"] != candidate):
                    raise RuntimeError("The broker crash must occur after the permanent seal and before installation is recorded")
                before_restart = commands.now()
                restart_broker(fixture)
                commands.timings["restart_broker"] = [before_restart, commands.now()]
                if (control("restarted-status", "recovery-status") != pending
                        or control("seal-retry", "seal-source") != pending
                        or fixture.destination_record() != standby
                        or directory(destination["directory"], "deployment_occupancy")["deployment_occupancy"] != 1):
                    raise RuntimeError("Restart changed the signed source cut, candidate, or exact charged standby")
                if (commands.operator("stage-retry", "multi-backup", "stage", *stage_args, cell=destination["id"]) != staged
                        or commands.operator("acquire-retry", "multi-backup", "acquire-object-holds", *custody) != acquired
                        or versions(fixture, candidate, "restart-versions") - checkpoint_versions != held_files):
                    raise RuntimeError("Restart changed staging, object custody, or the physical file versions")
            commands.operator("attest", "multi-backup", "attest", *custody, "--readback", output / "acquire.stdout",
                              "--attestation-signing-key", fixture.signing_key)
            control("record", "record-install", "--cell-id", destination["id"], "--manifest-sha256", staged["manifest_sha256"],
                    "--installation-proof", output / "attest.stdout")
            published = control("publish", "publish-recovery")
            drain_reply, drain_seconds = drain.result()
        if expiry and drain_reply != {"outcome": "deferred"}:
            raise RuntimeError(f"A crashed holder must stay outstanding, got {drain_reply}")
        retry = fixture.regional_request("source", "drain_recovery_source", cell=source["id"], recovery=order)
        if retry != {"outcome": "recovery_source_drained", "cell": source["id"], "recovery": order}:
            raise RuntimeError(f"The drain retry must observe the published operation, got {retry}")
        slot = source_slot(fixture)
        if (not slot.get("recovery_enrollment_closed") or slot["holder"] is not None
                or slot["lifecycle"] != "live" or bool(slot["serving_residences"]) != expiry
                or directory(source["directory"], "deployment_occupancy")["deployment_occupancy"] != 1):
            raise RuntimeError(f"Recovery must fence enrollment and preserve custody and the source charge, got {slot}")
        report = {"drain_request_seconds": drain_seconds, "broker_restarted": broker_restart}
        timings = recovery_phases(fixture.output / "broker-with-source.log", operation)
        open_started = commands.now()
        fixture.prepare_destination(operation)
        commands.timings["open_destination"] = [open_started, commands.now()]
    result = published_result(published, operation, plan["source"], candidate, staged)
    fixture.regional_binding("source", published["binding"], operation)
    if not unattended:
        write_started = commands.now()
        successor = put(target_gateway, len(writes) + 1)
        first_write = commands.now()
        commands.timings["first_successor_write"] = [write_started, first_write]
        cutover_seconds = first_write - cutover_started
    if any(ack["incarnation"] != fixture.incarnation for ack in writes):
        raise RuntimeError("The live writes did not name the original source incarnation")
    if loaded:
        report["post_prestage_source_checkpoint"] = checkpoint
        def predecessor_head(label):
            return commands.operator(
                label, "multi-backup", "recovery-lag", "--journal", fixture.bindings["source"],
                "--incarnation", fixture.incarnation, "--cell-id", source["id"], "--authority-id", fixture.authority,
                "--authority-journal", fixture.activation_profile, "--database", fixture.name,
            )
        predecessor = predecessor_head("sealed-source-head")
        if predecessor["published_head_lsn"] != result["restored_source_lsn"]:
            raise RuntimeError("The source journal head changed after its certified close")
        report["final_source_head_lsn"] = predecessor["published_head_lsn"]
        if case == RETIREMENT_CASE:
            report.update(retire_predecessor(fixture, operation, published, workload))
            retired = predecessor_head("retired-source-head")
            if retired["published_head_error"] != "Deleted":
                raise RuntimeError(f"The predecessor stream is still present: {retired}")
        recovered = workload.finish(writes, source_probe, report["freeze_at_monotonic"], result)
        cutover_seconds = recovered.pop("freeze_to_successor_write_seconds")
    else:
        rows = read_rows(target_gateway, successor)
        recovered = assess_recovery([*writes, successor], fixture.incarnation, result["restored_source_position"],
                                    rows)
        if ordinary_rows is not None:
            ordinary_rows[successor["row"]] = successor["row"] ^ 0x5A5A
            if rows != ordinary_rows:
                raise RuntimeError("Ordinary and restored views differ at the same transferred history")
            report["ordinary_and_restored_rows_match"] = True
    if not unattended:
        report["freeze_to_verified_readback_seconds"] = commands.now() - cutover_started
        report["cutover_timeline_seconds"] = {
            label: {"start": start - cutover_started, "end": end - cutover_started}
            for label, (start, end) in commands.timings.items() if start >= cutover_started
        }
    if recovered["source_acknowledged_writes_lost"] or successor["incarnation"] != candidate:
        raise RuntimeError("The signed lossless move did not retain every acknowledged write")
    live = fixture.require_regional_placement("live")
    occupancy = directory(destination["directory"], "deployment_occupancy")["deployment_occupancy"]
    if live.get("recovery_standby") != standby["recovery_standby"] or occupancy != 1:
        raise RuntimeError("Publication changed the destination's standby selection or charged capacity again")
    if broker_restart:
        resumed = recovery_phases(fixture.output / "broker-after-crash.log", operation)
        waited = [phase for phase in resumed
                  if phase["phase"] == "wait_out_recovery_grants" and phase["succeeded"]]
        if (len(waited) != 1 or waited[0].get("evidence") not in ("quorum_clock", "elapsed_clock")
                or waited[0]["evidence"] == "elapsed_clock" and waited[0]["elapsed_ms"] < GRANT_WINDOW_MS
                or any(phase["phase"] == "wait_out_recovery_grants" for phase in timings)
                or any(phase["phase"] == "record_source_seal" for phase in resumed)):
            raise RuntimeError(f"The fresh broker must establish grant expiry and reuse the seal, got {resumed}")
        timings.extend(resumed)
    elif not unattended and not expiry:
        census = []
        for line in (fixture.output / "source-gateway.log").read_text().splitlines():
            if not line.startswith("{"):
                continue
            event = json.loads(line)
            fields = event.get("context", {})
            if event.get("message") == "Recovery source census recorded" and fields.get("operation_id") == operation:
                census.append(fields["drained"])
        if not census or census[0] != "false" or census[-1] != "true":
            raise RuntimeError(f"Expected a signed release of an outstanding source residence, got {census}")
    phases = {phase["phase"] for phase in timings if phase["succeeded"]}
    if (not {"fence_application_prefix", "record_source_seal"} <= phases
            or ("wait_out_recovery_grants" in phases) != expiry):
        raise RuntimeError(f"The lossless move used the wrong grant-drain path, got {timings}")
    if base_writes:
        verify_held_history(fixture, commands, candidate, lineage_prefix, base, cut, report,
                            source_unavailable=case == "unattended-prepared-replay-restart")
        if report["prepared_custody_metadata_checks"] < 3:
            raise RuntimeError("Both hold checks and the attester must verify prepared checkpoint metadata")
        if report["cutover_restore_root_written_bytes"] <= 0:
            raise RuntimeError("The restored checkpoint did not record its compact root write")
    return {
        **result, **recovered, **report, **scale_workload, "standby_occupancy": occupancy, "staged_file_versions": sorted(staged_versions),
        "final_file_versions": sorted(held_files), "freeze_to_successor_write_seconds": cutover_seconds,
        "writes_during_prestage": concurrent, "seal_phases": timings,
        "grant_drain": "expiry" if expiry else "source_release",
    }


def bounded_delta_move(fixture):
    source_node, _, _, _ = prepare_cells(fixture, shared=False)
    source, destination = (fixture.cells[name] for name in ("source", "destination"))
    source_gateway, target_gateway = flight_pair(fixture)
    writes = load_history(source_gateway, 4)
    operation = str(uuid.uuid4())
    plan, commands, control, stage_args = move_commands(fixture, operation)
    control("begin", "begin-recovery", "--loss-policy", "lossless", "--cell-id", destination["id"])
    record_budget = 16
    byte_budget = 64 << 10

    def prepare(label):
        archive = fixture.root / f"{label}.backup"
        export_move(fixture, commands, source, plan, archive, label=f"{label}-export")
        return commands.operator(label, "multi-backup", "prestage", *stage_args, "--archive", archive,
                                 "--delta-records", str(record_budget), "--delta-bytes", str(byte_budget),
                                 cell=destination["id"])

    def reserve(label, **expectation):
        return commands.operator(label, "multi-backup", "reserve-delta", *stage_args,
                                 cell=destination["id"], **expectation)

    initial = prepare("prestage")
    fixture.prepare_destination(operation)
    control("freeze-without-reservation", "freeze-recovery", expected_error="rtdb/recovery-delta-required")
    for _ in range(record_budget + 1):
        writes.append(put(source_gateway, len(writes) + 1))
    reserve("reserve-too-many-records", expected_error="rtdb/recovery-delta-unavailable")
    refused = control("refused-status", "recovery-status")
    if refused["grants_closed"] or refused["prepared_move"]["admission"] is not None:
        raise RuntimeError(f"Budget refusal must leave the exact source writable: {refused}")
    writes.append(put(source_gateway, len(writes) + 1))

    refreshed = prepare("refresh")
    selected = control("refreshed-status", "recovery-status")["prepared_move"]["watermark"]
    if (refreshed["replay_base"]["through"] <= initial["replay_base"]["through"]
            or selected["cut"] != refreshed["replay_base"]
            or selected["version"] == refused["prepared_move"]["watermark"]["version"]):
        raise RuntimeError("The destination did not pin the newer prepared cut and provider version")
    writes.append(put(source_gateway, len(writes) + 1))
    reserved = reserve("reserve")
    reservation = reserved["admission"]["reserved"]
    usage = reservation["usage"]
    if reserved["watermark"] != refreshed["replay_base"] or reserved["budget"] != {
        "records": record_budget, "bytes": byte_budget, "objects": 0,
    } or not (1 <= usage["records"] <= record_budget and 0 < usage["bytes"] <= byte_budget and usage["objects"] == 0):
        raise RuntimeError(f"The reservation must cover the exact refreshed tail: {reserved}")

    source_node.kill()
    if source_node.wait(timeout=10) != -signal.SIGKILL:
        raise RuntimeError("The original source writer exited before replacement")
    source["control"] = endpoint()
    replacement, _ = fixture.start_node("source", fixture.writer_binding, label="bounded-source-replacement")
    if reserve("reserve-after-replacement") != reserved or replacement.poll() is not None:
        raise RuntimeError("Replacing the source writer changed the durable reservation")
    status = control("reserved-status", "recovery-status")
    if status["grants_closed"] or status["prepared_move"]["admission"] != reserved["admission"]:
        raise RuntimeError("Freeze must consume the exact signed reservation")

    fixture.configure_hosted_recovery()
    fixture.start_reaper("source-reaper", source["directory"], "source")
    destination_reaper, log = fixture.start_reaper("destination-reaper", destination["directory"])
    control("freeze", "freeze-recovery")
    wait_until(lambda: reaper_event(destination_reaper, log, "Hosted recovery work acknowledged", operation),
               "publication of the bounded move")
    published = control("published", "recovery-status")
    if published["stage"] != "published" or published["installation"]["signed_authentication"]["source"] != reservation["cut"]:
        raise RuntimeError(f"The final close must use the reserved source cut: {published}")

    candidate = status["candidate"]
    fixture.regional_binding("source", published["binding"], operation)
    successor = put(target_gateway, len(writes) + 1)
    result = published_result(published, operation, plan["source"], candidate, None)
    recovered = assess_recovery([*writes, successor], fixture.incarnation, result["restored_source_position"],
                                target_gateway.read_rows(successor))
    if (recovered["source_acknowledged_writes"] != len(writes)
            or recovered["source_acknowledged_writes_lost"]
            or successor["incarnation"] != candidate):
        raise RuntimeError(f"The successor did not preserve the complete acknowledgement set: {recovered}")
    if usage["records"] != result["restored_source_lsn"] - refreshed["replay_base"]["through"]:
        raise RuntimeError(f"The installation replayed more than the reserved tail: {result}")
    return {**result, **recovered, "initial_watermark": initial["replay_base"],
            "refreshed_watermark": refreshed["replay_base"], "reservation": reserved, "source_writer_replaced": True}


def durable_prepared_move(fixture, *, expire):
    waiting, release = threading.Event(), threading.Event()
    blocked_prefixes = []
    pause_object_custody(fixture, blocked_prefixes, waiting, release)
    prepare_cells(fixture, shared=False)
    source, destination = (fixture.cells[name] for name in ("source", "destination"))
    gateways = flight_pair(fixture)
    writes = load_history(gateways[0], 4)
    operation = str(uuid.uuid4())
    plan, _, control, _ = move_commands(fixture, operation)
    fixture.configure_hosted_recovery(planned_move_capacity=1)
    record_budget = 256 if expire else 96

    def kill(process):
        process.kill()
        if process.wait(timeout=10) != -signal.SIGKILL:
            raise RuntimeError("The reaper exited before it could be killed")

    with planned_load(fixture, operation, gateways, writes[0], exact_reads=True) as load:
        load.wait_warm("source", WINDOW)
        first_probe = load.probe("source")
        deadline = int(time.time() * 1_000) + (30_000 if expire else 60_000)
        submit_args = ["--cell-id", destination["id"], "--delta-records", str(record_budget), "--delta-bytes", str(8 << 20),
                       "--expires-at-unix-ms", str(deadline)]
        accepted = control("plan", "plan-recovery", *submit_args)
        if accepted["grants_closed"] or control("plan-repeat", "plan-recovery", *submit_args) != accepted:
            raise RuntimeError(f"Submission did not retain a single live-source plan: {accepted}")
        if expire:
            reaper, log = fixture.start_reaper("destination-reaper", destination["directory"])
        else:
            observed = fixture.output / "planned-standby-admission.json"
            permit_update = threading.Event()
            host, port = listener(fixture.stack, socketserver.ThreadingTCPServer, ("127.0.0.1", 0),
                                  lambda connection: interrupt_reaper_directory(connection, destination["directory"],
                                                                                fixture.name, "planned-standby", observed,
                                                                                permit_update))
            reaper, log = fixture.start_reaper("destination-reaper", f"{host}:{port}")
            try:
                wait_until(observed.exists, "the pending standby admission", timeout=25)
                initial = control("initial-watermark", "recovery-status")["prepared_move"]["watermark"]
                load.wait_warm("source", record_budget + 1, after=json.loads(observed.read_text())["at"])
            finally:
                permit_update.set()
        pause = wait_until(lambda: reaper_event(reaper, log, "Prepared recovery paused source grants", operation),
                           "the durable pre-freeze pause", timeout=25)
        paused_at = reaper_event_time(pause) - (time.time() - time.monotonic())
        pending = control("paused", "recovery-status")
        if pending["grants_closed"] or "checking" not in pending["prepared_move"]["admission"]:
            raise RuntimeError(f"Expected a durable reservation check before freeze: {pending}")
        standby = fixture.destination_record()
        if (standby["lifecycle"] != "restoring" or standby["recovery_standby"]["operation"] != operation
                or directory(destination["directory"], "deployment_occupancy")["deployment_occupancy"] != 1):
            raise RuntimeError(f"The source paused without its exact charged standby: {standby}")
        if not expire and pending["prepared_move"]["watermark"]["cut"]["through"] <= initial["cut"]["through"]:
            raise RuntimeError(f"The reaper paused grants without refreshing the expired tail: {pending}")
        if expire:
            wait_until(lambda: reaper_event(reaper, log, "Source drain queued", operation), "the prepared source work item")
        kill(reaper)

        if expire:
            if not provider_versions(fixture, pending["candidate"], "staged-candidate-versions", ""):
                raise RuntimeError("The expired plan must have staged destination objects to clean up")
            source_reaper, source_log = fixture.start_reaper("source-reaper", source["directory"], "source")
            wait_until(lambda: reaper_event(source_reaper, source_log, "Prepared source grants drained", operation),
                       "the source drain after destination reaper loss")
            drained = control("drained", "recovery-status")
            check = drained["prepared_move"]["admission"]["checking"]
            if (drained["grants_closed"] or not check["is_drained"]
                    or check["attempt"] != pending["prepared_move"]["admission"]["checking"]["attempt"]):
                raise RuntimeError(f"Expected a drained source with a reversible pause: {drained}")
            time.sleep(max(0, deadline / 1_000 - time.time()) + 0.1)
        else:
            blocked_prefixes.append(f"/{destination['bucket']}/multi/db/{pending['candidate']}/")
        reaper, log = fixture.start_reaper("destination-reaper-after-pause", destination["directory"])
        if expire:
            expired = wait_until(lambda: reaper_event(reaper, log, "Planned recovery expired before freeze", operation),
                                 "expiry of the interrupted reservation")
            resumed_at = reaper_event_time(expired) - (time.time() - time.monotonic())
            load.wait_warm("source", 1, after=resumed_at)
            wait_until(lambda: reaper_event(reaper, log, "Abandoned planned recovery settled", operation),
                       "release of the standby and staged custody")
            active = fixture.regional_request("source", "active_binding")
            if (load.successor.done() or active["active_incarnation"] != fixture.incarnation
                    or directory(destination["directory"], "deployment_occupancy")["deployment_occupancy"] != 0):
                raise RuntimeError("Expiry stranded the source pause or destination capacity")
            if provider_versions(fixture, pending["candidate"], "expired-candidate-versions", ""):
                raise RuntimeError("Expiry left staged files in the destination")
            return {"operation_id": operation, "source_drained_before_expiry": True,
                    "source_resumed": True, "standby_released": True,
                    "pause_to_source_resume_authorization_seconds": resumed_at - paused_at}

        try:
            if not waiting.wait(30):
                raise RuntimeError("The restarted reaper did not reach destination custody")
            sealed = control("sealed", "recovery-status")
            reserved = sealed["prepared_move"]["admission"]["reserved"]
            if not sealed["grants_closed"] or sealed["sealed_source"] != reserved["cut"]:
                raise RuntimeError(f"The restarted reaper did not close the exact reserved cut: {sealed}")
            kill(reaper)
        finally:
            release.set()
        sealed_reaper_stopped_at = time.monotonic()
        time.sleep(max(0, deadline / 1_000 - time.time()) + 0.1)
        post_seal_downtime = time.monotonic() - sealed_reaper_stopped_at
        replacement, log = fixture.start_reaper("destination-reaper-after-seal", destination["directory"])
        wait_until(lambda: reaper_event(replacement, log, "Hosted recovery work acknowledged", operation),
                   "publication and directory activation after the seal")
        published = control("published", "recovery-status")
        if (published["installation"]["signed_authentication"]["source"] != reserved["cut"]
                or control("plan-after-publish", "plan-recovery", *submit_args)["binding"] != published["binding"]):
            raise RuntimeError(f"Restart changed the signed cut or published binding: {published}")
        live = fixture.require_regional_placement("live")
        if (live["recovery_standby"] != standby["recovery_standby"]
                or directory(destination["directory"], "deployment_occupancy")["deployment_occupancy"] != 1):
            raise RuntimeError(f"Publication replaced the original standby charge: {live}")
        result = published_result(published, operation, plan["source"], pending["candidate"], None)
        load.wait_warm("destination", 1)
        report = load.finish(writes, first_probe, paused_at, result)
        for field in tuple(report):
            if field.startswith("freeze_to_"):
                report[f"source_pause_to_{field[len('freeze_to_'):]}"] = report.pop(field)
        return {**result, **report, "reservation": reserved, "reaper_restarts": 2, "exact_basis_reads": True,
                "initial_watermark": initial["cut"], "refreshed_watermark": pending["prepared_move"]["watermark"]["cut"],
                "post_seal_reaper_downtime_seconds": post_seal_downtime}


def prepared_source_drain(fixture, *, lose_source, baseline):
    fixture.environment = {**fixture.environment, "XTDB_LOGGING_LEVEL_MULTI_FAILOVER": "debug"}
    source_node, _, _, _ = prepare_cells(fixture, shared=False)
    source, destination = (fixture.cells[name] for name in ("source", "destination"))
    link = LoopbackLink(fixture.stack, source["flight"])
    gateway = Gateway(fixture.gateway_plan(link.endpoint), 10, uuid.uuid4())
    writes = load_history(gateway, 4)
    operation = str(uuid.uuid4())
    plan, _, control, _ = move_commands(fixture, operation)
    fixture.configure_hosted_recovery(planned_move_capacity=1)

    def redirect():
        link.redirect(destination["flight"])

    with planned_load(fixture, operation, (gateway, gateway), writes[0], exact_reads=True, route_successor=redirect) as load:
        load.wait_warm("source", WINDOW)
        first_probe = load.probe("source")
        if not baseline and not lose_source:
            fixture.start_reaper("source-reaper", source["directory"], "source")
        deadline = int(time.time() * 1_000) + 60_000
        control("plan", "plan-recovery", "--cell-id", destination["id"], "--delta-records", "256",
                "--delta-bytes", str(8 << 20), "--expires-at-unix-ms", str(deadline))
        reaper, log = fixture.start_reaper("destination-reaper", destination["directory"])
        if lose_source:
            wait_until(lambda: reaper_event(reaper, log, "Source drain queued", operation), "the prepared source work item")
            source_node.kill()
            if source_node.wait(timeout=10) != -signal.SIGKILL:
                raise RuntimeError("The source process exited before the fault")
            fixture.start_reaper("source-reaper", source["directory"], "source")
        acknowledged = wait_until(lambda: reaper_event(reaper, log, "Hosted recovery work acknowledged", operation),
                                  "publication of the prepared move")
        pause = reaper_event(reaper, log, "Prepared recovery paused source grants", operation)
        if pause is None:
            raise RuntimeError("The move skipped the durable source pause")
        paused_at = reaper_event_time(pause) - (time.time() - time.monotonic())
        publication = reaper_event(reaper, log, "Hosted recovery publication started", operation)
        directory_update = reaper_event(reaper, log, "Hosted recovery directory update started", operation)
        published = control("published", "recovery-status")
        result = published_result(published, operation, plan["source"], published["binding"]["incarnation"], None)
        load.wait_warm("destination", 1)
        report = load.finish(writes, first_probe, paused_at, result)
        phases = recovery_phases(log, operation)
        drains = [phase for phase in phases if phase["phase"] == "drain_prepared_source_grants"]
        if not baseline or drains:
            expires = lose_source or baseline
            evidence = ("elapsed_clock", "quorum_clock") if expires else ("source_release",)
            if (len(drains) != 1 or drains[0].get("evidence") not in evidence
                    or (drains[0]["elapsed_ms"] >= GRANT_WINDOW_MS) != expires):
                raise RuntimeError(f"Expected the {evidence} drain path: {drains}")
        for field in tuple(report):
            if field.startswith("freeze_to_"):
                report[f"source_pause_to_{field[len('freeze_to_'):]}"] = report.pop(field)
        with (fixture.output / "destination-node.log").open() as node_log:
            startup = next((event["context"] for event in map(json.loads, (line for line in node_log if line.startswith("{")))
                            if event.get("message") == "Installed a serving writer"
                            and event["context"].get("deployment") == fixture.deployment), None)
        if startup is None:
            raise RuntimeError("The destination node did not report writer startup")
        writer_startup = {key: float(startup[key]) for key in ("prepare_ms", "signed_writer_ms", "attach_ms")}
        return {**result, **report, "pause_to_activation_seconds": reaper_event_time(acknowledged) - reaper_event_time(pause),
                "activation_publication_seconds": reaper_event_time(directory_update) - reaper_event_time(publication),
                "directory_activation_seconds": reaper_event_time(acknowledged) - reaper_event_time(directory_update),
                "destination_writer_startup_ms": writer_startup,
                "phases": phases, "baseline": baseline, "source_lost": lose_source}


def source_drain(fixture, expiry):
    source_node, _, _, _ = prepare_cells(fixture, shared=True)
    source, destination = (fixture.cells[name] for name in ("source", "destination"))
    source_gateway, target_gateway = flight_pair(fixture)
    early = [put(source_gateway, seq) for seq in (1, 2)]
    holder = directory(source["directory"], {"deployment_by_name": {"name": fixture.name}})["optional_deployment"]
    if holder["epoch"] != 1 or holder["holder"] is None:
        raise RuntimeError("The release fixture requires the exact first source holder")
    park = {"operation_id": str(uuid.uuid4()), "cell": source["id"], "serving_epoch": 0,
            "binding": {"incarnation": fixture.incarnation, "revision": 1}}
    wake = {"operation_id": str(uuid.uuid4()), "attempt": 1, "park": park, "cell": destination["id"]}
    if expiry:
        source_node.kill()
        source_node.wait()
    move_started_at = time.time()
    with ThreadPoolExecutor(max_workers=1) as pool:
        move = pool.submit(fixture.regional_request, "destination", "move_regional", cell=destination["id"], wake=wake)

        def closing():
            state = fixture.regional_request("source", "park_state")
            return state.get("closing") is True and state.get("selected_wake") == wake and "through" not in state

        wait_until(closing, "the exact planned source fence", timeout=10)
        parked = fixture.regional_request("source", "park_regional", cell=source["id"], park=park)
        result = move.result()
    if result != {"outcome": "regional_awake", "order": wake, "serving_epoch": 1}:
        raise RuntimeError(f"The destination did not open the selected wake, got {result}")
    if parked["outcome"] != "regional_parked":
        raise RuntimeError(f"The source park could not be reconciled, got {parked}")
    active = fixture.regional_request("source", "active_binding")
    if (active.get("active_incarnation") != fixture.incarnation or active.get("cell") != destination["id"]
            or active.get("serving_epoch") != 1 or active.get("serving_operation") != wake["operation_id"]
            or directory(source["directory"], "deployment_occupancy")["deployment_occupancy"] != 0):
        raise RuntimeError(f"Expected the exact signed wake and a vacant source slot, got {active}")
    new = put(target_gateway, 3)
    rows = read_rows(target_gateway, new)
    if (any(ack["incarnation"] != fixture.incarnation for ack in [*early, new])
            or rows != {ack["row"]: ack["row"] ^ 0x5A5A for ack in [*early, new]}):
        raise RuntimeError(f"The same-domain move lost acknowledged writes, got {rows}")
    reason = "expiry" if expiry else "source_release"
    drain, census = [], []
    for cell in ("source", "destination"):
        for line in (fixture.output / f"{cell}-gateway.log").read_text().splitlines():
            if not line.startswith("{"):
                continue
            row = json.loads(line)
            fields = row.get("context", {})
            if fields.get("park_operation") != park["operation_id"]:
                continue
            if row.get("message") == "Regional source grants drained":
                drain.append({"cell": cell, "reason": fields["reason"], "evidence": fields["evidence"],
                              "elapsed_ms": float(fields["drain_elapsed_ms"]),
                              "since_move_started_ms": (reaper_event_time(row) - move_started_at) * 1000})
            if row.get("message") == "Regional source cohort recorded":
                census.append({"enrolled": int(fields["enrolled"]), "remaining": int(fields["remaining"])})
    if {event["reason"] for event in drain} != {reason} or not census or census[0] != {"enrolled": 1, "remaining": 1}:
        raise RuntimeError(f"Expected {reason} after an exact one-residence census, got {drain} and {census}")
    if census[-1]["remaining"] != int(expiry):
        raise RuntimeError(f"The census did not account for the original source residence, got {census}")
    if expiry and min(event["since_move_started_ms"] for event in drain) < GRANT_WINDOW_MS:
        raise RuntimeError(f"The source was sealed before its five-second grant window expired, got {drain}")
    return {"park": parked, "wake": result, "source_acknowledged_writes": len(early),
            "source_acknowledged_writes_lost": 0, "drain": drain, "census": census}


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--target-dir", type=Path, required=True, help="Directory holding the compiled binaries")
    parser.add_argument("--output", type=Path, required=True)
    parser.add_argument("--object-store-scratch", type=Path, required=True)
    parser.add_argument("--case", choices=(*CASES, UPGRADE_CASE), action="append", dest="cases")
    parser.add_argument("--prepared-drain-baseline", action="store_true", help="Run the healthy move with the source reaper stopped")
    parser.add_argument("--legacy-rtdb", type=Path, help="Pre-expiry Multi binary for the reader-first upgrade case")
    parser.add_argument("--history-writes", type=int, action="append", help="Run the cutover scaling profile at this prepared history size")
    parser.add_argument("--wide-row-bytes", type=int, default=0, help="Add a deterministic binary payload of this size to each scaling-profile row")
    parser.add_argument("--cold-restart", action="store_true", help="Restart the destination and withdraw source custody in the scaling profile")
    args = parser.parse_args()
    cases = args.cases or CASES
    if args.prepared_drain_baseline and cases != ["durable-move-healthy"]:
        parser.error("--prepared-drain-baseline requires --case durable-move-healthy")
    sizes = args.history_writes
    if sizes and (args.cases or len(set(sizes)) != len(sizes) or min(sizes) < 1):
        parser.error("Provide distinct positive history sizes without --case")
    if args.cold_restart and not sizes:
        parser.error("Use --cold-restart with --history-writes")
    if args.wide_row_bytes < 0 or args.wide_row_bytes and not sizes:
        parser.error("Use a positive --wide-row-bytes with --history-writes")
    if (args.legacy_rtdb is not None) != (UPGRADE_CASE in cases and not sizes):
        parser.error("Use --legacy-rtdb with --case activation-reader-upgrade")
    jobs = [(case, case, None) for case in cases]
    if sizes:
        case = "unattended-prepared-replay-restart" if args.cold_restart else "unattended-prepared-replay"
        jobs = [(case, f"history-{size}", size) for size in sorted(sizes)]
    target = args.target_dir.resolve()
    binaries = tuple(target / name for name in ("rtdb", "rtdb-multi", "examples/recovery-keeper-fixture"))
    helper = target / "examples/recovery-attachment-fixture"
    required = list(binaries)
    if any(case in (*INDEPENDENT_CASES, CONCURRENT_CASE, SATURATED_CASE) for case, _, _ in jobs):
        required.append(helper)
    legacy = args.legacy_rtdb.resolve() if args.legacy_rtdb else None
    if legacy:
        required.append(legacy)
    for binary in required:
        if not os.access(binary, os.X_OK):
            parser.error(f"Missing executable {binary}")
    output = args.output.resolve()
    output.mkdir(mode=0o700)
    report = {}
    with ExitStack() as services:
        objects = Path(services.enter_context(tempfile.TemporaryDirectory(prefix="planned-moves-", dir=args.object_store_scratch)))
        storage, environment = start_minio(services, objects, output, os.environ)
        for case, label, size in jobs:
            path = output / label
            path.mkdir(mode=0o700)
            with tempfile.TemporaryDirectory(prefix="rtdb-pm-", dir="/tmp") as work, ExitStack() as processes:
                case_environment = {**environment, **JSON_LOGS}
                if case != UPGRADE_CASE:
                    case_environment[WRITE_GRANT_EXPIRY] = "1"
                fixture = LocalCase(Path(work).resolve(), path, binaries, storage, case_environment, processes)
                if case == UPGRADE_CASE:
                    result = activation_reader_upgrade(fixture, legacy)
                elif case == CONCURRENT_CASE:
                    result = concurrent_custody(fixture, helper)
                elif case == SATURATED_CASE:
                    result = concurrent_custody(fixture, helper, blocked_count=9)
                elif case == BOUNDED_DELTA_CASE:
                    result = bounded_delta_move(fixture)
                elif case in DURABLE_MOVE_CASES:
                    result = durable_prepared_move(fixture, expire=case == "durable-prepared-move-expiry")
                elif case in PREPARED_DRAIN_CASES:
                    result = prepared_source_drain(fixture, lose_source=case == "durable-move-source-loss",
                                                   baseline=args.prepared_drain_baseline)
                elif case in INDEPENDENT_CASES:
                    result = independent_move(fixture, helper, case, size, payload_bytes=args.wide_row_bytes)
                else:
                    result = source_drain(fixture, case == "grant-expiry")
                write_document(path / "result.json", result)
                report[label] = result
    if PREPARED_REPLAY_CASES.keys() <= report.keys():
        small, large = (report[case] for case in PREPARED_REPLAY_CASES)
        if (large["prepared_prefix_bytes"] <= small["prepared_prefix_bytes"]
                or abs(large["lineage_receipt_bytes"] - small["lineage_receipt_bytes"]) > 256):
            raise RuntimeError("The lineage proof must grow with the suffix and frontier while the prepared prefix grows")
    if sizes:
        report = {"runs": report, "rereads_prepared_base_after_freeze": any(
            result["cutover_checkpoint_read_bytes"] > 0 for result in report.values()
        )}
    write_document(output / "comparison.json", report)
    print(json.dumps(report, indent=2))


if __name__ == "__main__":
    main()

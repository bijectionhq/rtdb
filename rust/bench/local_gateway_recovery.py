#!/usr/bin/env python3
"""Provision and run sequential native gateway recovery drills on loopback."""

import argparse
from contextlib import ExitStack, suppress
from datetime import datetime
import http.client
import json
import os
from pathlib import Path
import re
import resource
import secrets
import select
import shutil
import signal
import socket
import socketserver
import ssl
import statistics
import subprocess
import sys
import tempfile
import threading
import time
import uuid

from pyarrow import flight

from gateway_recovery_drill import (
    CASES, Gateway, POST_PUBLICATION, REAPER_CASES, REGIONAL_CASES, RETRYABLE, UNINTERRUPTED_REAPER,
    UNKNOWN_TAIL_FENCE, recovery_phases,
)

HERE = Path(__file__).resolve().parent
REGION = "us-east-1"
INSTALL_ORG = "drill"
INSTALL_ATTEMPT = 1


def endpoint():
    with socket.socket() as sock:
        sock.bind(("127.0.0.1", 0))
        return f"127.0.0.1:{sock.getsockname()[1]}"


def address(value):
    host, port = value.rsplit(":", 1)
    if host != "127.0.0.1":
        raise ValueError("The recovery fixture requires a loopback endpoint")
    return host, int(port)


def wait_until(test, label, timeout=45):
    end = time.monotonic() + timeout
    error = None
    while time.monotonic() < end:
        try:
            result = test()
            if result:
                return result
        except OSError as caught:
            error = caught
        time.sleep(0.1)
    raise RuntimeError(f"Timed out waiting for {label}" + (f" ({error})" if error else ""))


def exchange(endpoint, payload=None, tls=None, *, discard_reply=False):
    with ExitStack() as stack:
        if isinstance(endpoint, Path):
            sock = stack.enter_context(socket.socket(socket.AF_UNIX))
            sock.settimeout(75)
            sock.connect(str(endpoint))
        else:
            sock = stack.enter_context(socket.create_connection(address(endpoint), timeout=20))
        if tls is not None:
            sock = stack.enter_context(tls.wrap_socket(sock, server_hostname="127.0.0.1"))
        if payload is None:
            return True
        sock.sendall(json.dumps(payload).encode() + b"\n")
        with sock.makefile("rb") as response:
            if discard_reply:
                if not response.read(1):
                    raise RuntimeError("The installer closed without replying")
                return None
            return json.loads(response.readline())


def directory(endpoint, operation):
    result = exchange(endpoint, {"id": 1, "op": operation})["result"]
    if "Ok" not in result:
        raise RuntimeError(result)
    return result["Ok"]


def broker_frame(stream):
    header = stream.read(4)
    size = int.from_bytes(header, "big")
    if len(header) != 4 or not 1 <= size <= 16 << 10:
        raise ValueError("Invalid activation broker frame")
    body = stream.read(size)
    if len(body) != size:
        raise ValueError("Incomplete activation broker frame")
    return header + body


def lose_publish_reply(connection, broker, observed):
    connection.settimeout(75)
    with connection.makefile("rb") as request:
        outgoing = broker_frame(request)
    action = json.loads(outgoing[4:])["action"]["Recovery"]
    if action["action"] != "Publish":
        raise ValueError("The fault connection accepts only a publication request")
    with socket.socket(socket.AF_UNIX) as backend:
        backend.settimeout(75)
        backend.connect(str(broker))
        backend.sendall(outgoing)
        with backend.makefile("rb") as reply:
            received = json.loads(broker_frame(reply)[4:])
    published = received.get("Ok")
    if (published is None or published["stage"] != "published"
            or published["intent"]["operation"] != action["operation"]):
        raise RuntimeError("The activation broker did not publish the requested recovery")
    write_document(observed.with_suffix(".tmp"), published).replace(observed)
    connection.recv(1)


def interrupt_reaper_directory(connection, destination, database, after, observed, permit_update=None, stalled_probe=None, armed=None):
    connection.settimeout(45)
    with (connection.makefile("rb") as requests,
          socket.create_connection(address(destination), timeout=30) as backend,
          backend.makefile("rb") as replies):
        for request in requests:
            message = json.loads(request)
            operation = message["op"] if isinstance(message["op"], dict) else {}
            if stalled_probe is not None and "take_application_checkpoint_probes" in operation:
                if not stalled_probe.exists():
                    write_document(stalled_probe.with_suffix(".tmp"), {"at": time.monotonic()}).replace(stalled_probe)
                continue
            standby = operation.get("admit_deployment", {}).get("record", {})
            if (after == "planned-standby" and standby.get("name") == database and standby.get("recovery_standby")
                    and not permit_update.is_set()):
                write_document(observed.with_suffix(".tmp"), {"at": time.monotonic()}).replace(observed)
                if not permit_update.wait(30):
                    raise TimeoutError("The drill did not permit standby admission")
            if operation.get("deployment_by_name", {}).get("name") == database:
                if after == "record" and (armed is None or armed.is_set()):
                    write_document(observed.with_suffix(".tmp"), {"database": database}).replace(observed)
                    connection.recv(1)
                    return
                if after == "warm-reaper" and not permit_update.is_set():
                    if not observed.exists():
                        write_document(observed.with_suffix(".tmp"), {"database": database}).replace(observed)
                    reply = {"id": message["id"], "result": {"Ok": {"optional_deployment": None}}}
                    connection.sendall(json.dumps(reply).encode() + b"\n")
                    continue
            update = operation.get("replace_deployment", {})
            record = update.get("record", {})
            if (after == "predecessor-deleted" and record.get("name") == database
                    and record.get("lifecycle") == "deleted" and record.get("application_retirement_requested")):
                backend.sendall(request)
                reply = replies.readline()
                applied = json.loads(reply)["result"].get("Ok", {}).get("deployment_replace", {}).get("Applied")
                if applied is None:
                    connection.sendall(reply)
                    continue
                write_document(observed.with_suffix(".tmp"), applied).replace(observed)
                connection.recv(1)
                return
            revision = record.get("application_checkpoint_recovery_revision") if record.get("name") == database else None
            if revision is not None and after == "directory-retry":
                if not observed.exists():
                    error = {"category": "unavailable", "code": "test/checkpoint-directory-refused",
                             "message": "Injected failure before committing the checkpoint assessment", "context": {}}
                    write_document(observed.with_suffix(".tmp"), {"revision": revision, "applied": False}).replace(observed)
                    refusal = {"id": message["id"], "result": {"Ok": {"deployment_replace": {"Refused": error}}}}
                    connection.sendall(json.dumps(refusal).encode() + b"\n")
                    continue
            if revision is not None and after != "publication" and permit_update is not None and not permit_update.wait(20):
                raise TimeoutError("The drill did not permit the checkpoint update")
            applied = None
            if revision is None or after != "publication":
                backend.sendall(request)
                reply = replies.readline()
                if not reply:
                    return
                if revision is not None and after == "checkpoint-assessment":
                    applied = json.loads(reply)["result"].get("Ok", {}).get("deployment_replace", {}).get("Applied")
                if applied is None:
                    connection.sendall(reply)
                    continue
                if applied["application_checkpoint_recovery_revision"] != revision:
                    raise RuntimeError("The directory applied a different checkpoint revision")
            write_document(observed.with_suffix(".tmp"), {"revision": revision, "applied": applied is not None}).replace(observed)
            connection.recv(1)
            return


def reaper_event(process, log, message, operation, **context):
    if process.poll() is not None:
        raise RuntimeError(f"The reaper exited. See {log}")
    for line in log.read_text().splitlines():
        if not line.startswith("{"):
            continue
        try:
            event = json.loads(line)
        except json.JSONDecodeError:
            continue
        fields = event.get("context", {})
        if (event.get("logger") == "xtdb.recovery" and event.get("message") == message
                and (operation is None or fields.get("operation_id") == operation)
                and all(fields.get(key) == value for key, value in context.items())):
            return event
    return None


def reaper_event_time(event):
    return datetime.fromisoformat(event["timestamp"].replace("Z", "+00:00")).timestamp()


def write_private(path, value):
    with open(path, "xb", opener=lambda name, flags: os.open(name, flags, 0o600)) as target:
        target.write(value)
    return path


def write_document(path, value):
    return write_private(path, json.dumps(value).encode())


def run_command(args, environment, log, *, timeout=120):
    with log.open("xb") as output:
        result = subprocess.run(args, env=environment, stdout=subprocess.PIPE, stderr=output, timeout=timeout)
    if result.returncode:
        raise RuntimeError(f"{args[0]} exited {result.returncode}. See {log}")
    return result.stdout


def stop(process):
    if process is not None and process.poll() is None:
        process.terminate()
        try:
            process.wait(4)
        except subprocess.TimeoutExpired:
            process.kill()
            process.wait()


def run_process(stack, command, environment, log, **streams):
    with log.open("xb") as output:
        process = subprocess.Popen(command, env=environment, stderr=output,
                                   stdout=streams.pop("stdout", output), **streams)
    stack.callback(stop, process)
    return process


def listener(stack, server_type, location, handle):
    class Handler(socketserver.BaseRequestHandler):
        def handle(self):
            handle(self.request)

    server = server_type(location, Handler)
    server.daemon_threads = True
    thread = threading.Thread(target=server.serve_forever, kwargs={"poll_interval": 0.1}, daemon=True)
    thread.start()
    stack.callback(server.server_close)
    stack.callback(server.shutdown)
    return server.server_address


class LoopbackLink:
    def __init__(self, stack, target):
        self.target = address(target)
        self.lock = threading.Lock()
        self.paused = False
        self.links = set()
        host, port = listener(stack, socketserver.ThreadingTCPServer, ("127.0.0.1", 0), self.forward)
        self.endpoint = f"{host}:{port}"
        stack.callback(self.set_paused, True)

    def forward(self, incoming):
        try:
            with ExitStack() as stack:
                with self.lock:
                    if self.paused:
                        return
                    outgoing = stack.enter_context(socket.create_connection(self.target, timeout=2))
                    self.links.add((incoming, outgoing))
                try:
                    peers = {incoming: outgoing, outgoing: incoming}
                    while True:
                        readable, _, _ = select.select(tuple(peers), (), (), 0.2)
                        for source in readable:
                            data = source.recv(65536)
                            if not data:
                                return
                            peers[source].sendall(data)
                finally:
                    with self.lock:
                        self.links.discard((incoming, outgoing))
        except OSError:
            return

    def set_paused(self, paused):
        with self.lock:
            self.paused = paused
            if paused:
                self._disconnect()

    def redirect(self, target):
        with self.lock:
            self.target = address(target)
            self._disconnect()

    def _disconnect(self):
        for link in self.links:
            for connection in link:
                with suppress(OSError):
                    connection.shutdown(socket.SHUT_RDWR)


def read_keeper_reply(process):
    ready, _, _ = select.select([process.stdout], (), (), 30)
    if not ready:
        raise TimeoutError("The local keeper fixture did not reply")
    reply = process.stdout.readline()
    if not reply:
        raise RuntimeError("The local keeper fixture closed its output")
    return reply


def start_minio(stack, root, output, environment):
    api, console = endpoint(), endpoint()
    url = f"http://{api}/"
    environment = {key: value for key, value in environment.items() if not key.startswith("MINIO_")}
    environment.update(
        MINIO_ROOT_USER=secrets.token_hex(12), MINIO_ROOT_PASSWORD=secrets.token_hex(24),
        MINIO_BROWSER="off",
    )
    process = run_process(stack, ["minio", "server", root / "objects", "--address", api,
                                 "--console-address", console], environment, output / "minio.log")

    def ready():
        if process.poll() is not None:
            raise RuntimeError(f"MinIO exited. See {output / 'minio.log'}")
        conn = http.client.HTTPConnection(*address(api), timeout=1)
        try:
            conn.request("GET", "/minio/health/ready")
            return conn.getresponse().status == 200
        finally:
            conn.close()

    wait_until(ready, "local MinIO")
    child_environment = {
        key: value for key, value in environment.items()
        if not key.startswith(("AWS_", "XTDB_", "RTDB_", "MINIO_"))
    }
    child_environment.update(
        AWS_ACCESS_KEY_ID=environment["MINIO_ROOT_USER"], AWS_SECRET_ACCESS_KEY=environment["MINIO_ROOT_PASSWORD"],
        AWS_REGION=REGION, AWS_DEFAULT_REGION=REGION, AWS_CONFIG_FILE=os.devnull,
        AWS_SHARED_CREDENTIALS_FILE=os.devnull, AWS_EC2_METADATA_DISABLED="true",
        NO_PROXY="127.0.0.1,localhost", no_proxy="127.0.0.1,localhost",
        TOKIO_WORKER_THREADS="4",
    )
    return url, child_environment


class LocalCase:
    def __init__(self, root, output, binaries, object_endpoint, environment, stack):
        self.root = root
        self.output = output
        self.rtdb, self.multi, self.keeper_fixture = binaries
        self.object_endpoint = object_endpoint
        self.environment = environment
        self.stack = stack
        self.name = "local-recovery"
        self.deployment = str(uuid.uuid4())
        self.password = write_private(root / "password", secrets.token_hex(24).encode())
        self.token = write_private(root / "token", secrets.token_hex(32).encode())
        self.disposal_token = write_private(root / "disposal-token", secrets.token_hex(32).encode())
        self.secret = write_private(root / "cell-secret", secrets.token_bytes(32))
        self.certificate = root / "certificate.pem"
        self.keystore = root / "gateway.p12"
        self.broker = root / "authority.sock"
        self.gateway = None
        self.pgwire, self.flight, self.installer = (endpoint() for _ in range(3))
        self.cells = {
            name: {"id": str(uuid.uuid4()), "directory": endpoint(), "control": endpoint(),
                   "bucket": f"rtdb-drill-{uuid.uuid4().hex}", "vault": root / f"{name}-keys"}
            for name in ("source", "destination")
        }

    def command(self, name, *command, timeout=120, environment=None):
        return run_command(command, self.environment if environment is None else environment,
                           self.output / f"{name}.log", timeout=timeout)

    def keeper_command(self, command):
        self.keepers.stdin.write(command.encode() + b"\n")
        self.keepers.stdin.flush()
        if read_keeper_reply(self.keepers) != b"ok\n":
            raise RuntimeError(f"The keeper fixture did not confirm {command}")

    def process(self, name, *command, environment=None, **streams):
        return run_process(self.stack, command, environment or self.environment,
                           self.output / f"{name}.log", cwd=self.root, **streams)

    def configure_journals(self):
        self.keepers = self.process("keepers", self.keeper_fixture, self.root / "keepers",
                                    stdin=subprocess.PIPE, stdout=subprocess.PIPE)
        self.stack.callback(self.keepers.stdout.close)
        self.stack.callback(self.keepers.stdin.close)
        profiles = json.loads(read_keeper_reply(self.keepers))
        self.bindings = {}
        for name, profile in profiles.items():
            binding = write_document(self.root / f"{name}.json", {k: v for k, v in profile.items() if k != "keepers"})
            operation = "init-activation" if name == "authority" else "init"
            self.command(f"{name}-journal", self.rtdb, "multi-journal", operation, "--journal", binding)
            self.bindings[name] = binding
        self.activation_profile = write_document(self.root / "activation.json", {
            "shards": [str(self.bindings["authority"])],
        })
        identity = json.loads(self.command("activation-profile-id", self.rtdb, "multi-activation", "profile-id",
                                           "--authority-journal", self.activation_profile))
        self.authority = str(uuid.UUID(identity["authority_id"]))
        self.control_digest = identity["control_connection_sha256"]
        self.survivor, *self.lost = profiles["source"]["keepers"]
        profile = json.loads(self.bindings["source"].read_text())
        route = re.search(rf"{self.survivor}@(127\.0\.0\.1:[0-9]+)", profile["url"])
        if route is None:
            raise RuntimeError("The local source has no named loopback route for the survivor")
        self.link = LoopbackLink(self.stack, route[1])
        profile["url"] = profile["url"].replace(route[0], f"{self.survivor}@{self.link.endpoint}")
        self.writer_binding = write_document(self.root / "source-writer.json", profile)

    def tls_and_broker(self):
        key = self.root / "certificate-key.pem"
        self.command("tls", "openssl", "req", "-x509", "-newkey", "rsa:2048", "-nodes", "-keyout", key,
                     "-out", self.certificate, "-days", "2", "-subj", "/CN=127.0.0.1",
                     "-addext", "subjectAltName=IP:127.0.0.1")
        self.command("keystore", "openssl", "pkcs12", "-export", "-inkey", key, "-in", self.certificate,
                     "-out", self.keystore, "-passout", "pass:local-recovery")
        self.signing_key = self.root / "attester.pkcs8"
        self.command("attester", "openssl", "genpkey", "-algorithm", "ED25519", "-outform", "DER",
                     "-out", self.signing_key)
        self.signing_key.chmod(0o600)
        public = self.command("attester-public", "openssl", "pkey", "-inform", "DER", "-in", self.signing_key,
                              "-pubout", "-outform", "DER")[-32:]
        destination = self.cells["destination"]
        self.broker_config = write_document(self.root / "broker.json", {
            "authority_id": self.authority, "authority_journal": str(self.activation_profile),
            "operator_uids": [os.getuid()], "destination_attestors": {destination["id"]: list(public)},
            "destination_journal_readers": {destination["id"]: {
                "journal_binding": str(self.bindings["destination"]), "require_object_custody": True,
                "object_namespace": {"bucket": destination["bucket"], "endpoint": self.object_endpoint,
                                     "region": REGION},
            }},
        })
        self.start_broker("broker")

    def start_broker(self, name):
        self.broker_process = self.process(name, self.rtdb, "multi-activation", "serve",
                                           "--authority-socket", self.broker, "--broker-config", self.broker_config)
        wait_until(lambda: exchange(self.broker), "activation broker")

    def start_reaper(self, name, directory_endpoint, cell_name="destination"):
        cell = self.cells[cell_name]
        recovery = ("--application-recovery-config", self.recovery_config) if cell_name == "destination" else ()
        process = self.process(
            name, self.multi, "reaper", "--directory", directory_endpoint,
            "--storage-root", self.storage(cell), "--config", self.root / f"{cell_name}-node.yaml",
            "--cell-secret", self.secret, *recovery,
            environment={
                **self.cell_environment(cell), "XTDB_LOGGING_LEVEL_RECOVERY": "info", "XTDB_LOG_FORMAT": "json",
                "XTDB_LOG_JSON_TEMPLATE": "classpath:xtdb/logging/AwsCloudWatchLayout.json",
            },
        )
        return process, self.output / f"{name}.log"

    def configure_hosted_recovery(self, *, planned_move_capacity=None):
        source, destination = self.cells["source"], self.cells["destination"]
        self.recovery_config = write_document(self.root / "hosted-recovery.json", {
            "activation_broker": str(self.broker_config), "source_cell": source["id"], "destination_cell": destination["id"],
            "source_journal": str(self.bindings["source"]), "source_key_vault": str(source["vault"]),
            "source_objects": {"bucket": source["bucket"], "endpoint": self.object_endpoint,
                               "region": REGION, "path_style_access_enabled": True},
            "attester_journal": str(self.bindings["destination"]), "attestation_signing_key": str(self.signing_key),
            **({"planned_move_capacity": planned_move_capacity} if planned_move_capacity is not None else {}),
        })

    def start_warm_reaper(self):
        observed = self.output / "first-reaper-placement-lookup.json"
        self.pickup_allowed = threading.Event()
        destination = self.cells["destination"]["directory"]
        host, port = listener(self.stack, socketserver.ThreadingTCPServer, ("127.0.0.1", 0),
                              lambda connection: interrupt_reaper_directory(
                                  connection, destination, self.name, "warm-reaper", observed,
                                  self.pickup_allowed, self.stalled_probe))
        self.reaper = self.start_reaper("reaper", f"{host}:{port}")
        wait_until(observed.exists, "running reaper's first placement lookup", timeout=25)

    def resume_recovery(self, operation):
        after = REAPER_CASES[self.case]
        destination = self.cells["destination"]["directory"]
        report = {}
        if after == "record":
            observed = self.output / "interrupted-placement-lookup.json"
            host, port = listener(self.stack, socketserver.ThreadingTCPServer, ("127.0.0.1", 0),
                                  lambda connection: interrupt_reaper_directory(
                                      connection, destination, self.name, after, observed))
            original, log = self.start_reaper("reaper-interrupted", f"{host}:{port}")
            wait_until(lambda: observed.exists() or original.poll() is not None, "reaper placement lookup", timeout=30)
            if not observed.exists():
                raise RuntimeError(f"The reaper exited before checking placement. See {log}")
            pending = json.loads(self.command(
                "paused-publication", self.rtdb, "multi-activation", "recovery-status", self.name,
                "--authority-socket", self.broker, "--expected-incarnation", self.incarnation,
                "--expected-revision", "1", "--operation-id", operation, timeout=5,
            ))
            if pending["stage"] != "pending" or pending["installation"] is None:
                raise RuntimeError("The reaper was not interrupted before publication of the recorded installation")
            original.kill()
            if original.wait(timeout=10) != -signal.SIGKILL:
                raise RuntimeError("The first reaper exited before its pending publish was interrupted")
            report["interrupted_publication"] = pending["intent"]["operation"]
        if after in UNINTERRUPTED_REAPER:
            self.broker_process.terminate()
            self.expected_broker_exit = 0
        else:
            self.broker_process.kill()
            self.expected_broker_exit = -signal.SIGKILL
        if self.broker_process.wait(timeout=10) != self.expected_broker_exit:
            raise RuntimeError("The operator broker did not stop as planned")
        if after == "warm-reaper":
            if self.stalled_probe is not None:
                self.start_warm_reaper()
                wait_until(self.stalled_probe.exists, "stalled checkpoint probe")
            self.pickup_ready_at = time.time()
            self.pickup_allowed.set()
        elif after == "no-crash":
            self.reaper = self.start_reaper("reaper", destination)
        else:
            self.checkpoint_interrupt = self.output / "interrupted-checkpoint-request.json"
            self.permit_checkpoint_update = threading.Event()
            mode = after if after in POST_PUBLICATION | {"directory-retry"} else "verify-custody"
            host, port = listener(self.stack, socketserver.ThreadingTCPServer, ("127.0.0.1", 0),
                                  lambda connection: interrupt_reaper_directory(
                                      connection, destination, self.name, mode, self.checkpoint_interrupt,
                                      self.permit_checkpoint_update, self.stalled_probe))
            self.reaper = self.start_reaper("reaper-interrupted" if after in POST_PUBLICATION else "reaper", f"{host}:{port}")
        return {**report, "broker_stopped": True, "reaper_restarted": after == "record"}

    def destination_record(self):
        return directory(self.cells["destination"]["directory"], {
            "deployment_by_name": {"name": self.name},
        })["optional_deployment"]

    def published_status(self, operation):
        return json.loads(self.command(
            "interrupted-published-status", self.rtdb, "multi-activation", "recovery-status", self.name,
            "--authority-id", self.authority, "--authority-journal", self.activation_profile,
            "--expected-incarnation", self.incarnation, "--expected-revision", "1", "--operation-id", operation,
            timeout=8,
        ))

    def wait_recovery(self, operation):
        after = REAPER_CASES[self.case]
        process, log = self.reaper
        report = {}
        if after in POST_PUBLICATION:
            wait_until(self.checkpoint_interrupt.exists, "interrupted checkpoint update", timeout=35)
            process.send_signal(signal.SIGSTOP)
            request = json.loads(self.checkpoint_interrupt.read_bytes())
            published = self.published_status(operation)
            committed = after == "checkpoint-assessment"
            expected = request["revision"] if committed else None
            if (published["stage"] != "published" or published["binding"]["revision"] != request["revision"]
                    or request["applied"] != committed
                    or self.destination_record().get("application_checkpoint_recovery_revision") != expected
                    or reaper_event(process, log, "Hosted recovery work acknowledged", operation) is not None):
                raise RuntimeError("The first reaper did not stop at the requested post-publication boundary")
            if self.case in REGIONAL_CASES:
                report["regional_standby"] = self.observe_published_standby(operation, published["binding"])
            process.kill()
            if process.wait(timeout=10) != -signal.SIGKILL:
                raise RuntimeError("The first reaper exited before it could be killed")
            report.update(interrupted_publication=published, interrupted_checkpoint_revision=expected, reaper_restarted=True)
            if not self.permit_checkpoint_update.wait(20):
                raise TimeoutError("The drill did not finish the staged custody readback")
            if self.case == "regional-standby-installer-retry":
                if self.broker_process.poll() != -signal.SIGKILL:
                    raise RuntimeError("Installer retry requires the broker to stay stopped")
                report["regional_standby"]["installer_retry"] = self.prepare_destination(operation)
                report["directory_activation_monotonic"] = self.observe_directory_activation(published["binding"]["revision"])
            process, log = self.start_reaper("reaper-replacement", self.cells["destination"]["directory"])
            if self.case == "regional-standby-reaper":
                report["directory_activation_monotonic"] = self.observe_directory_activation(published["binding"]["revision"])

        if after == "directory-retry":
            wait_until(self.checkpoint_interrupt.exists, "directory update refusal", timeout=25)
            deferred = wait_until(lambda: reaper_event(process, log, "Application recovery deferred", operation),
                                  "reaper deferral after the directory refusal", timeout=10)
            request = json.loads(self.checkpoint_interrupt.read_bytes())
            published = self.published_status(operation)
            if (request != {"revision": 2, "applied": False} or published["stage"] != "published"
                    or deferred["context"]["code"] != "test/checkpoint-directory-refused"
                    or published["binding"]["revision"] != 2
                    or self.destination_record().get("application_checkpoint_recovery_revision") is not None
                    or reaper_event(process, log, "Hosted recovery work acknowledged", operation) is not None):
                raise RuntimeError("The directory refusal did not leave the published standby pending")
            report.update(regional_standby=self.observe_published_standby(operation, published["binding"]),
                          directory_failure_observed=True, interrupted_publication=published, reaper_restarted=False)
            self.permit_checkpoint_update.set()

        if after in UNINTERRUPTED_REAPER:
            report["directory_activation_monotonic"] = self.observe_directory_activation(2)
            report.setdefault("regional_standby", {})["live_placement"] = self.require_regional_placement("live")
            pickup = reaper_event(process, log, "Hosted recovery work picked up", operation)
            if pickup is None:
                raise RuntimeError("The reaper did not report pickup of the recorded installation")
            report["reaper_pickup_unix_seconds"] = reaper_event_time(pickup)
            if after == "warm-reaper":
                report["ready_work_to_reaper_pickup_seconds"] = report["reaper_pickup_unix_seconds"] - self.pickup_ready_at
            if after == "directory-retry":
                retry = reaper_event(process, log, "Hosted recovery directory update started", operation)
                if retry is None:
                    raise RuntimeError("The reaper did not report retry of the directory update")
                report["directory_refusal_to_retry_seconds"] = reaper_event_time(retry) - reaper_event_time(deferred)

        event = wait_until(lambda: reaper_event(process, log, "Hosted recovery work acknowledged", operation),
                           "recovery work acknowledgement", timeout=25)
        observed_at = time.monotonic()
        if self.stalled_probe is not None:
            stalled_at = json.loads(self.stalled_probe.read_bytes())["at"]
            if not 0 <= observed_at - stalled_at < 5:
                raise RuntimeError("The reaper did not acknowledge recovery while the first checkpoint probe was stalled")
            timing = ("ready_work_to_reaper_pickup_seconds" if after == "warm-reaper"
                      else "directory_refusal_to_retry_seconds")
            if not 0 <= report[timing] < 2:
                raise RuntimeError(f"The reaper exceeded the two-second recovery target for {timing}: {report[timing]}")
            report["acknowledged_while_checkpoint_stalled"] = True
        revision = self.destination_record().get("application_checkpoint_recovery_revision")
        if self.broker_process.poll() != self.expected_broker_exit:
            raise RuntimeError("The broker was running during reaper completion")
        event = event["context"]
        return {
            **report, "checkpoint_recovery_revision": revision, "observed_at_monotonic": observed_at,
            "queue_acknowledgement": {**event, "revision": int(event["revision"])},
        }

    def cell_environment(self, cell):
        return {
            **self.environment, "RTDB_V1_CHECKPOINT_KEY_VAULT": str(cell["vault"]),
            "RTDB_ACTIVATION_JOURNAL": str(self.activation_profile),
            "RTDB_ACTIVATION_AUTHORITY_ID": self.authority, "RTDB_ACTIVATION_CELL_ID": cell["id"],
        }

    def storage(self, cell):
        return f"s3://{cell['bucket']}?region={REGION}&endpoint={self.object_endpoint}&path_style=true"

    def initialize_directory(self, name):
        cell = self.cells[name]
        state = self.root / f"{name}-directory"
        state.mkdir(mode=0o700)
        self.command(f"{name}-directory-init", self.multi, "initialize-directory", "--state", state)
        self.process(f"{name}-directory", self.multi, "directory", "--state", state, "--listen", cell["directory"])
        wait_until(lambda: exchange(cell["directory"]), f"{name} directory")

    def provision_cell(self, name):
        cell = self.cells[name]
        cell["vault"].mkdir(mode=0o700)
        self.command(f"{name}-bucket", "aws", "--no-cli-pager", "--endpoint-url", self.object_endpoint,
                     "--region", REGION, "s3api", "create-bucket", "--bucket", cell["bucket"],
                     "--object-lock-enabled-for-bucket")
        self.initialize_directory(name)

    def start_cell(self, name, binding, *, node_options=()):
        self.provision_cell(name)
        _, member = self.start_node(name, binding, node_options=node_options)
        return member

    def start_node(self, name, binding, *, node_options=(), label=None, control=None):
        cell = self.cells[name]
        label = label or f"{name}-node"
        control = control or cell["control"]
        cache = self.root / f"{label}-cache"
        cache.mkdir(mode=0o700)
        config = write_private(self.root / f"{label}.yaml", f"""journal: {binding}
authn: !SingleRootUser
  password: "{self.password.read_text()}"
server:
  host: 127.0.0.1
  port: 0
flightSql:
  host: 127.0.0.1
  port: {address(endpoint())[1]}
""".encode())
        node = self.process(label, self.multi, "node", "--directory", cell["directory"],
                            "--storage-root", self.storage(cell), "--cache", cache,
                            "--config", config, "--control", control, "--cell-secret", self.secret,
                            "--zone", f"local-{name}", *node_options, environment=self.cell_environment(cell))

        def member():
            if node.poll() is not None:
                raise RuntimeError(f"{name} node exited. See {self.output / (label + '.log')}")
            return next((member for member in directory(cell["directory"], "members")["members"]
                         if member.get("control_address") == control), None)

        return node, wait_until(member, f"{name} node registration")

    def start_gateway(self, name, binding, *, install_capacity=None):
        cell = self.cells[name]
        pgwire = cell.get("pgwire", self.pgwire)
        flight_endpoint = cell.get("flight", self.flight)
        config = write_private(self.root / f"{name}-gateway.yaml", f"""journal: {binding}
server:
  ssl:
    keyStore: {self.keystore}
    keyStorePassword: "local-recovery"
""".encode())
        command = [self.multi, "gateway", "--directory", cell["directory"], "--listen", pgwire,
                   "--flight-listen", flight_endpoint, "--cell-secret", self.secret, "--config", config]
        installer = cell.get("installer", self.installer)
        if name == "source" or self.case in REGIONAL_CASES or install_capacity is not None:
            command.extend(["--install-listen", installer, "--install-token-file", self.token,
                            "--disposal-token-file", self.disposal_token,
                            "--install-org", INSTALL_ORG, "--storage-root", self.storage(cell)])
        if self.case in REGIONAL_CASES and install_capacity is None:
            install_capacity = 1
        if install_capacity is not None:
            command.extend(["--install-capacity", str(install_capacity)])
        process = self.process(f"{name}-gateway", *command, environment=self.cell_environment(cell))
        wait_until(lambda: exchange(flight_endpoint), f"{name} Flight gateway")
        return process

    def regional_request(self, cell_name, operation, *, discard_reply=False, **fields):
        installer = self.cells[cell_name]["installer"]
        wait_until(lambda: exchange(installer), f"{cell_name} regional installer")
        tls = ssl.create_default_context(cafile=str(self.certificate))
        token = self.disposal_token if operation in ("settle_predecessor", "inspect_predecessor") else self.token
        return exchange(installer, {
            "operation": operation, "token": token.read_text(), "name": self.name, "org": INSTALL_ORG,
            "authority": self.deployment, "incarnation": 1, "activation_authority": self.authority,
            "control_connection_sha256": self.control_digest, **fields,
        }, tls=tls, discard_reply=discard_reply)

    def regional_binding(self, installer, binding, operation=None):
        active = self.regional_request(installer, "active_binding")
        cell = self.cells["source" if operation is None else "destination"]["id"]
        expected = {
            "outcome": "active_binding", "name": self.name, "org": INSTALL_ORG, "authority": self.deployment,
            "active_incarnation": binding["incarnation"], "cell": cell, "revision": binding["revision"],
        }
        if operation is not None:
            expected["recovery_operation"] = operation
        if active != expected:
            raise RuntimeError(f"Regional installer did not report the expected signed binding: {active}")
        return active

    def admit_source(self):
        cell = self.cells["source"]["id"]
        expected = {"outcome": "admitted", "name": self.name, "org": INSTALL_ORG, "authority": self.deployment,
                    "incarnation": 1, "cell": cell, "attempt": INSTALL_ATTEMPT}

        def admit():
            reply = self.regional_request("source", "admit_install", cell=cell, attempt=INSTALL_ATTEMPT)
            if reply["outcome"] == "deferred":
                return None
            if reply != expected:
                raise RuntimeError(f"The source regional installation was not admitted: {reply}")
            return reply

        admitted = wait_until(admit, "source regional admission", timeout=60)
        active = json.loads(self.command("source-activation", self.rtdb, "multi-activation", "status", self.name,
                                         "--authority-socket", self.broker))
        self.incarnation = str(uuid.UUID(active["incarnation"]))
        if self.incarnation == self.deployment or active["revision"] != 1 or active["grants_closed"]:
            raise RuntimeError("Regional admission did not commission an independent source incarnation")
        write_document(self.output / "source-admission.json", {
            "receipt": admitted, "signed_binding": self.regional_binding("source", active),
        })

    def recovery_order(self, operation):
        return {"operation_id": operation, "predecessor": {"incarnation": self.incarnation, "revision": 1}}

    def prepare_destination(self, operation):
        cell = self.cells["destination"]["id"]
        order = self.recovery_order(operation)
        prepared = self.regional_request("destination", "prepare_recovery", cell=cell, recovery=order)
        if prepared != {"outcome": "recovery_prepared", "name": self.name, "org": INSTALL_ORG, "authority": self.deployment,
                        "incarnation": 1, "cell": cell, "recovery_operation": operation, "predecessor": order["predecessor"]}:
            raise RuntimeError(f"The destination regional standby was not prepared: {prepared}")
        return prepared

    def prepare_standby(self, operation):
        wrong = self.regional_request("destination", "prepare_recovery", cell=self.cells["destination"]["id"],
                                      recovery=self.recovery_order(str(uuid.uuid4())))
        if wrong != {"outcome": "refused"} or self.destination_record() is not None:
            raise RuntimeError("The regional installer admitted a standby for a different recovery operation")
        receipt = self.prepare_destination(operation)
        record = self.require_regional_placement("restoring")
        repeated = self.prepare_destination(operation)
        occupancy = directory(self.cells["destination"]["directory"], "deployment_occupancy")["deployment_occupancy"]
        if receipt != repeated or self.destination_record() != record or occupancy != 1:
            raise RuntimeError("Preparing the same recovery changed its standby or charged capacity again")
        if REAPER_CASES[self.case] == "warm-reaper" and self.stalled_probe is None:
            self.start_warm_reaper()
        return {"receipt": receipt, "standby": record, "occupancy": occupancy, "wrong_operation_refused": True}

    def require_regional_placement(self, lifecycle):
        record = self.destination_record()
        if (record is None or record["id"] != self.deployment or record["org"] != INSTALL_ORG
                or record["install_attempt"] != INSTALL_ATTEMPT or record["lifecycle"] != lifecycle
                or lifecycle == "restoring" and record["holder"] is not None):
            raise RuntimeError(f"Expected the exact regional placement in {lifecycle}")
        return record

    def observe_published_standby(self, operation, binding):
        signed = self.regional_binding("destination", binding, operation)
        record = self.require_regional_placement("restoring")
        gateway = Gateway(self.gateway_plan(self.cells["destination"]["flight"]), 4, uuid.uuid4())
        try:
            connection = gateway.connect()
            try:
                gateway.put(connection, 0, 1)
            finally:
                connection[0].close()
        except flight.FlightUnavailableError as error:
            if "The Flight SQL placement changed" not in str(error):
                raise
        else:
            raise RuntimeError("The regional standby acknowledged a write before directory activation")
        self.require_regional_placement("restoring")
        return {"signed_binding": signed, "standby": record, "write_refused_while_restoring": True}

    def observe_directory_activation(self, revision):
        def activated():
            record = self.destination_record()
            return record["lifecycle"] == "live" and record.get("application_checkpoint_recovery_revision") == revision

        wait_until(activated, "regional directory activation", timeout=25)
        observed_at = time.monotonic()
        self.require_regional_placement("live")
        return observed_at

    def gateway_plan(self, flight_endpoint):
        return {"endpoint": f"grpc+tls://{flight_endpoint}", "database": self.name,
                "user": "xtdb", "password_file": str(self.password), "ca_file": str(self.certificate)}

    def install(self, destination):
        wait_until(lambda: exchange(self.installer), "source installer")
        tls = ssl.create_default_context(cafile=str(self.certificate))
        installed = exchange(self.installer, {"operation": "install", "token": self.token.read_text(),
                             "name": self.name, "authority": self.deployment, "incarnation": 1}, tls=tls)
        if installed["outcome"] != "installed":
            raise RuntimeError(f"Source installation returned {installed['outcome']}")
        active = json.loads(self.command("source-activation", self.rtdb, "multi-activation", "status", self.name,
                                         "--authority-socket", self.broker))
        self.incarnation = str(uuid.UUID(active["incarnation"]))
        record = directory(self.cells["source"]["directory"], {"deployment_by_name": {"name": self.name}})
        record = record["optional_deployment"]
        record["storage_namespaces"] = destination["storage_namespaces"]
        directory(self.cells["destination"]["directory"], {"create_deployment": {"record": record}})

    def handle_hook(self, connection):
        with connection.makefile("rb") as request:
            try:
                response = {"ok": self.hook(json.loads(request.readline()))}
            except Exception as error:
                response = {"error": str(error)}
        connection.sendall(json.dumps(response).encode() + b"\n")

    def hook(self, request):
        name = request["hook"]
        if request["incarnation"] != self.incarnation:
            raise ValueError("The hook named a different disposable source")
        if name == "checkpoint":
            return json.loads(self.command("checkpoint-command", self.multi, "maintain-application",
                              "--deployment", self.name, "--node-control", self.cells["source"]["control"],
                              "--cell-secret", self.secret))
        if name == "resume_recovery":
            return self.resume_recovery(request["operation"])
        if name == "prepare_standby":
            return self.prepare_standby(request["operation"])
        if name == "wait_recovery":
            return self.wait_recovery(request["operation"])
        if name == "restore_broker":
            self.start_broker("broker-restarted")
            return {"broker_restarted": True}
        if name in ("partition_survivor", "reconnect_survivor"):
            self.link.set_paused(name == "partition_survivor")
        elif name == "lose_quorum":
            if sorted(request["lost_keepers"]) != sorted(self.lost):
                raise ValueError("The loss request named a different keeper set")
            self.keeper_command("stop-quorum" if self.case == UNKNOWN_TAIL_FENCE else "lose-quorum")
            return {"incarnation": self.incarnation, "lost_keepers": self.lost}
        elif name == "restore_source_quorum" and self.case == UNKNOWN_TAIL_FENCE:
            return self.restore_source_quorum(request["destination_incarnation"])
        elif name == "route_successor":
            if self.case in REAPER_CASES and REAPER_CASES[self.case] not in UNINTERRUPTED_REAPER:
                self.permit_checkpoint_update.set()
            if self.case in REGIONAL_CASES:
                signed = self.regional_binding("source", {
                    "incarnation": request["destination_incarnation"], "revision": 2,
                }, request["operation"])
                destination = next(cell for cell in self.cells.values() if cell["id"] == signed["cell"])
                self.flight_route.redirect(destination["flight"])
                return {"signed_binding": signed}
            if self.case == UNKNOWN_TAIL_FENCE:
                self.start_gateway("destination", self.bindings["destination"])
                self.flight_route.redirect(self.cells["destination"]["flight"])
            else:
                stop(self.gateway)
                self.gateway = self.start_gateway("destination", self.bindings["destination"])
        else:
            raise ValueError(f"Unknown recovery hook {name}")
        return {}

    def restore_source_quorum(self, successor):
        self.link.set_paused(False)
        self.keeper_command("restore-quorum")
        source = self.cells["source"]
        probe_index = 0

        def restored_head():
            nonlocal probe_index
            probe_index += 1
            if self.gateway.poll() is not None:
                raise RuntimeError("The original gateway exited before the restored quorum could be tested")
            label = f"restored-source-head-{probe_index}"
            report = json.loads(self.command(
                label, self.rtdb, "multi-backup", "recovery-lag", "--journal", self.bindings["source"],
                "--incarnation", self.incarnation, "--cell-id", source["id"], "--authority-id", self.authority,
                "--authority-journal", self.activation_profile, "--database", self.name,
            ))
            write_document(self.output / (label + ".json"), report)
            returned = [report["keepers"].get(keeper, {}) for keeper in self.lost]
            if all(keeper.get("is_voter") and keeper.get("readable_lsn") is not None for keeper in returned):
                return min(keeper["readable_lsn"] for keeper in returned)
            return None

        restored_through = wait_until(restored_head, "both returning voters' readable certified cuts")
        active = json.loads(self.command("post-heal-activation", self.rtdb, "multi-activation", "status", self.name,
                                         "--authority-socket", self.broker))
        if active["incarnation"] != successor or active["revision"] != 2 or active["grants_closed"]:
            raise RuntimeError(f"Restoring source quorum changed the active binding: {active}")
        gateway = Gateway(self.gateway_plan(source["flight"]), 5, uuid.uuid4())
        try:
            connection = gateway.connect()
            try:
                gateway.put(connection, 0, 1)
            finally:
                connection[0].close()
        except Exception as error:
            if not any(reason in str(error) for reason in (
                "The Flight SQL placement changed", "The Flight SQL deployment has no available writer",
                f"Unknown database: {self.name}", "rtdb/no-writer",
            )):
                raise
        else:
            raise RuntimeError("The previous source served a write after its quorum returned")
        return {"restored_quorum_readable_lsn": restored_through, "source_write_refused": True}

    def plan(self, case):
        hook_path = self.root / "hooks.sock"
        listener(self.stack, socketserver.ThreadingUnixStreamServer, str(hook_path), self.handle_hook)
        plan = {
            "disposable": True, "survivor": self.survivor, "rtdb": str(self.rtdb),
            "gateway": self.gateway_plan(self.flight),
            "activation": {"id": self.authority, "journal": str(self.activation_profile),
                           "socket": str(self.broker), "attestation_key": str(self.signing_key)},
            "hooks": {name: [sys.executable, str(Path(__file__).resolve()), "hook", str(hook_path), name] for name in
                      ("checkpoint", "partition_survivor", "reconnect_survivor", "lose_quorum", "route_successor")},
        }
        for name, cell in self.cells.items():
            plan[name] = {"journal": str(self.bindings[name]), "key_vault": str(cell["vault"]),
                          "cell": cell["id"], "bucket": cell["bucket"], "region": REGION,
                          "s3_endpoint": self.object_endpoint}
        plan["source"].update(incarnation=self.incarnation, revision=1)
        if case == "lost-publish-response":
            proxy = self.root / "drop.sock"
            observed = self.root / "published.json"
            listener(self.stack, socketserver.UnixStreamServer, str(proxy),
                     lambda connection: lose_publish_reply(connection, self.broker, observed))
            plan["activation"].update(drop_publish_socket=str(proxy), dropped_publish_reply=str(observed))
        if case in REAPER_CASES:
            self.configure_hosted_recovery()
            for name in ("resume_recovery", "wait_recovery", "restore_broker"):
                plan["hooks"][name] = [sys.executable, str(Path(__file__).resolve()), "hook", str(hook_path), name]
        if case in REGIONAL_CASES:
            plan["hooks"]["prepare_standby"] = [sys.executable, str(Path(__file__).resolve()), "hook", str(hook_path), "prepare_standby"]
        if case == UNKNOWN_TAIL_FENCE:
            plan["hooks"]["restore_source_quorum"] = [sys.executable, str(Path(__file__).resolve()), "hook", str(hook_path), "restore_source_quorum"]
        return plan

    def run(self, case, clients, writes, stall_checkpoint=False):
        self.case = case
        self.stalled_probe = self.output / "stalled-checkpoint-probe.json" if stall_checkpoint else None
        self.configure_journals()
        self.tls_and_broker()
        self.start_cell("source", self.writer_binding)
        destination = self.start_cell("destination", self.bindings["destination"])
        if case in REGIONAL_CASES:
            for cell in self.cells.values():
                cell.update(pgwire=endpoint(), flight=endpoint(), installer=endpoint())
            self.start_gateway("source", self.writer_binding)
            self.start_gateway("destination", self.bindings["destination"])
            self.flight_route = LoopbackLink(self.stack, self.cells["source"]["flight"])
            self.flight = self.flight_route.endpoint
            self.admit_source()
        else:
            if case == UNKNOWN_TAIL_FENCE:
                for cell in self.cells.values():
                    cell.update(pgwire=endpoint(), flight=endpoint())
            self.gateway = self.start_gateway("source", self.writer_binding)
            self.install(destination)
            if case == UNKNOWN_TAIL_FENCE:
                self.flight_route = LoopbackLink(self.stack, self.cells["source"]["flight"])
                self.flight = self.flight_route.endpoint
        plan = self.plan(case)

        def warmup():
            gateway = Gateway(plan["gateway"], 5, uuid.uuid4())
            try:
                connection = gateway.connect()
                try:
                    receipt = gateway.put(connection, 0, 1)
                finally:
                    connection[0].close()
                if receipt["incarnation"] != self.incarnation:
                    raise RuntimeError("The warmup did not serve the installed source")
                return True
            except RETRYABLE:
                return False

        wait_until(warmup, "source Flight transaction")
        receipt = self.command("drill", sys.executable, HERE / "gateway_recovery_drill.py",
                               "--plan", write_document(self.root / "plan.json", plan),
                               "--case", case, "--output", self.output / "evidence", "--clients", str(clients),
                               "--writes-before-loss", str(writes), timeout=480)
        return json.loads(receipt)


def summarize(runs):
    def distribution(values):
        return dict(count=len(values), median=statistics.median(values), min=min(values), max=max(values))

    summary = {}
    for case in CASES:
        selected = [run for run in runs if run["case"] == case]
        if not selected:
            continue
        phases = {}
        acquisition = {}
        commands = {}
        for run in selected:
            for phase in run["staging_phases"]:
                phases.setdefault(phase["phase"], []).append(phase["elapsed_ms"])
            for phase in run["acquisition_phases"]:
                acquisition.setdefault(phase["phase"], []).append(phase["elapsed_ms"])
            for name, elapsed in run["recovery_commands_seconds"].items():
                commands.setdefault(name, []).append(elapsed)
        entry = {"outcomes": [run["outcome"] for run in selected],
                 "staging_phases_ms": {name: distribution(values) for name, values in phases.items()},
                 "acquisition_phases_ms": {name: distribution(values) for name, values in acquisition.items()},
                 "recovery_commands_seconds": {name: distribution(values) for name, values in commands.items()}}
        seconds = [run["confirmed_loss_to_gateway_write_seconds"] for run in selected if run["outcome"] == "published"]
        if seconds:
            entry["recovery_seconds"] = distribution(seconds)
            entry["acknowledged_writes_lost"] = [run["source_acknowledged_writes_lost"] for run in selected]
        queue = [run["confirmed_loss_to_queue_acknowledgement_seconds"] for run in selected
                 if "confirmed_loss_to_queue_acknowledgement_seconds" in run]
        if queue:
            entry["queue_acknowledgement_seconds"] = distribution(queue)
        for name in ("recorded_installation_to_reaper_pickup_seconds", "ready_work_to_reaper_pickup_seconds",
                     "directory_refusal_to_retry_seconds"):
            values = [run[name] for run in selected if name in run]
            if values:
                entry[name] = distribution(values)
        if case in REGIONAL_CASES:
            for name in ("signed_publication", "directory_activation"):
                entry[f"{name}_seconds"] = distribution([
                    run[f"confirmed_loss_to_{name}_seconds"] for run in selected
                ])
        summary[case] = entry
    return summary


def release_profile(target, output, scratch):
    with ExitStack() as services:
        objects = services.enter_context(tempfile.TemporaryDirectory(prefix="rtdb-objects-", dir=scratch))
        storage, environment = start_minio(services, Path(objects), output, os.environ)
        environment.update(
            RTDB_BACKUP_HOLD_TEST_ENDPOINT=storage, XTDB_LOG_FORMAT="json", XTDB_LOGGING_LEVEL_RECOVERY="info",
            XTDB_LOG_JSON_TEMPLATE="classpath:xtdb/logging/AwsCloudWatchLayout.json",
        )
        log = output / "profile.stderr"
        transcript = run_command([
            "cargo", "test", "--release", "--locked", "--manifest-path", HERE.parent / "Cargo.toml",
            "--target-dir", target, "-p", "rtdb-server", "--features", "s3,backup-object-holds", "--lib",
            "signed_hosted_recovery_profiles_checkpoint_bytes_and_object_count", "--", "--ignored", "--nocapture",
        ], environment, log, timeout=3600)
    (output / "profile.stdout").write_bytes(transcript)
    runs = []
    for line in transcript.decode().splitlines():
        _, marker, data = line.partition("RECOVERY_PROFILE ")
        if marker:
            row = json.loads(data)
            row["phases"] = recovery_phases(log, row["operation_id"])
            runs.append(row)
    if len(runs) != 3 or any(not row["phases"] for row in runs):
        raise RuntimeError("Expected timings for all three release checkpoint profiles")
    write_document(output / "comparison.json", {"release_profiles": runs})
    print(json.dumps(runs, indent=2))


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--output", type=Path, required=True)
    parser.add_argument("--rounds", type=int, default=2)
    parser.add_argument("--case", choices=CASES, action="append", dest="cases")
    parser.add_argument("--clients", type=int, default=8)
    parser.add_argument("--writes-before-loss", type=int, default=32)
    parser.add_argument("--target-dir", type=Path, default=Path(os.environ.get("CARGO_TARGET_DIR", HERE.parent / "target")))
    parser.add_argument("--no-build", action="store_true")
    parser.add_argument("--release", action="store_true", help="Use release binaries for the loopback drill")
    parser.add_argument("--stall-checkpoint", action="store_true", help="Withhold checkpoint probe replies during recovery")
    parser.add_argument("--object-store-scratch", type=Path, help="Parent directory for disposable MinIO storage")
    parser.add_argument("--profile", action="store_true", help="Profile signed checkpoint recovery in a release build")
    args = parser.parse_args()
    if min(args.rounds, args.clients, args.writes_before_loss) < 1:
        parser.error("Round, client, and write counts must be positive")
    if args.stall_checkpoint and (not args.cases or not set(args.cases) <= {
        "regional-standby-warm-reaper", "regional-standby-directory-retry",
    }):
        parser.error("Checkpoint stalls require the warm reaper or directory retry cases")
    if args.profile:
        commands = ("minio", "aws", "cargo")
    else:
        commands = ("minio", "aws", "openssl") if args.no_build else ("minio", "aws", "openssl", "cargo")
    missing = [command for command in commands if shutil.which(command) is None]
    if missing:
        parser.error(f"Install the missing executables {', '.join(missing)}")
    soft, hard = resource.getrlimit(resource.RLIMIT_STACK)
    stack_size = 32 << 20
    if hard != resource.RLIM_INFINITY and hard < stack_size:
        parser.error("The debug recovery CLI requires a stack limit of at least 32 MiB")
    if soft != resource.RLIM_INFINITY and soft < stack_size:
        resource.setrlimit(resource.RLIMIT_STACK, (stack_size, hard))
    args.output = args.output.resolve()
    args.output.mkdir(mode=0o700)
    target = args.target_dir.resolve()
    if args.profile:
        release_profile(target, args.output, args.object_store_scratch)
        return
    if not args.no_build:
        build = ["cargo", "build", "--locked", "--manifest-path", HERE.parent / "Cargo.toml", "--target-dir", target]
        if args.release:
            build.append("--release")
        run_command([*build, "-p", "rtdb-server", "-p", "rtdb-multi", "--features", "rtdb-server/backup-object-holds",
                     "--bin", "rtdb", "--bin", "rtdb-multi"], os.environ, args.output / "build-rtdb.log", timeout=1800)
        run_command([*build, "-p", "rtdb-journal-logkeeper", "--features", "testing",
                     "--example", "recovery-keeper-fixture"], os.environ, args.output / "build-fixture.log", timeout=1800)
    profile = "release" if args.release else "debug"
    binaries = tuple(target / profile / binary for binary in ("rtdb", "rtdb-multi", "examples/recovery-keeper-fixture"))
    for binary in binaries:
        if not os.access(binary, os.X_OK):
            parser.error(f"Missing executable {binary}")

    runs = []
    with tempfile.TemporaryDirectory(prefix="rtdb-r-", dir="/tmp") as temp, ExitStack() as services:
        objects = services.enter_context(tempfile.TemporaryDirectory(
            prefix="rtdb-objects-", dir=args.object_store_scratch or temp,
        ))
        storage, environment = start_minio(services, Path(objects), args.output, os.environ)
        for index in range(1, args.rounds + 1):
            for case in args.cases or CASES:
                relative = Path(f"round-{index:02}") / case
                output = args.output / relative
                output.mkdir(mode=0o700, parents=True, exist_ok=False)
                with tempfile.TemporaryDirectory(prefix="case-", dir=temp) as work, ExitStack() as case_processes:
                    print(f"Round {index} {case}", flush=True)
                    fixture = LocalCase(Path(work).resolve(), output, binaries, storage, environment, case_processes)
                    result = fixture.run(case, args.clients, args.writes_before_loss, args.stall_checkpoint)
                if case == "lagging" and result["source_acknowledged_writes_lost"] == 0:
                    raise RuntimeError("The deliberately stale survivor did not lose any acknowledged writes")
                runs.append({**result, "round": index, "evidence": str(relative / "evidence")})
    report = {"runs": runs, "summary": summarize(runs)}
    write_document(args.output / "comparison.json", report)
    print(json.dumps(report["summary"], indent=2))


if __name__ == "__main__":
    if sys.argv[1:2] == ["hook"]:
        reply = exchange(Path(sys.argv[2]), {
            "hook": sys.argv[3], "incarnation": os.environ["RTDB_RECOVERY_DRILL_SOURCE_INCARNATION"],
            "lost_keepers": json.loads(os.environ.get("RTDB_RECOVERY_DRILL_LOST_KEEPERS", "[]")),
            "operation": os.environ.get("RTDB_RECOVERY_DRILL_OPERATION_ID"),
            "destination_incarnation": os.environ.get("RTDB_RECOVERY_DRILL_DESTINATION_INCARNATION"),
        })
        if "error" in reply:
            raise RuntimeError(reply["error"])
        print(json.dumps(reply["ok"]))
    else:
        main()

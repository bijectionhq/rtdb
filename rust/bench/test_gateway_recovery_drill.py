from contextlib import ExitStack
import json
from pathlib import Path
import socket
import socketserver
import sys
import tempfile
import threading
import unittest
import uuid

import pyarrow as pa
from pyarrow import flight

from gateway_recovery_drill import (
    Commands, Gateway, assess_recovery, decode_basis, measure_keeper_lag, published_result,
    recovery_phases, retryable_gateway_error, stage_phases,
)
from local_gateway_recovery import (
    LoopbackLink, address, broker_frame, interrupt_reaper_directory, listener, lose_publish_reply, summarize, wait_until,
)
from planned_move_load import WINDOW, verify_history, write_latency
from v1_transact_commits import fields, length_delimited


SOURCE = "10000000-0000-0000-0000-000000000001"
DESTINATION = "10000000-0000-0000-0000-000000000002"


class BasicToken(flight.ServerMiddleware):
    def sending_headers(self):
        return {"authorization": "Bearer drill"}


class BasicTokenFactory(flight.ServerMiddlewareFactory):
    def start_call(self, info, headers):
        authorization = headers.get("authorization")
        if authorization not in (["Basic ZHJpbGw6c2VjcmV0"], ["Bearer drill"]) or headers.get("x-xtdb-database") != ["drill"]:
            raise flight.FlightUnauthenticatedError("Missing drill identity")
        return BasicToken()


class HeaderAuthentication(flight.ServerAuthHandler):
    def authenticate(self, outgoing, incoming):
        pass

    def is_valid(self, token):
        return "drill"


class LoopbackFlight(flight.FlightServerBase):
    schema = pa.schema([("_id", pa.int64()), ("v", pa.int64())])

    def __init__(self):
        super().__init__(("127.0.0.1", 0), auth_handler=HeaderAuthentication(),
                         middleware={"auth": BasicTokenFactory()})
        self.rows = {}

    def do_action(self, context, action):
        if action.type != "rtdb.v1.Transact":
            raise NotImplementedError(action.type)
        key = dict(fields(action.body.to_pybytes()))[1]
        row = (int.from_bytes(key[-16:-8], "big") << 40) | int.from_bytes(key[-8:], "big")
        self.rows[row] = row ^ 0x5A5A
        basis = uuid.UUID(DESTINATION).bytes + len(self.rows).to_bytes(8, "big")
        body = length_delimited(1, key) + length_delimited(2, length_delimited(1, basis)) + length_delimited(4, b"")
        yield flight.Result(body)

    def do_get(self, context, ticket):
        ticket_fields = dict(fields(ticket.ticket))
        if ticket_fields[1] != b"type.googleapis.com/rtdb.v1.QueryRequest":
            raise ValueError("Expected a v1 query ticket")
        query = dict(fields(ticket_fields[2]))
        source = dict(fields(query[1]))
        at = dict(fields(source[2]))
        basis = dict(fields(at[2]))[1]
        if source[1] != b"main" or decode_basis(basis) != (DESTINATION, len(self.rows)):
            raise ValueError("Expected the latest acknowledgement as a read floor")
        if not query[2].startswith(b"SELECT _id, v FROM public.recovery_drill_"):
            raise ValueError("Expected the drill table")
        batch = pa.table({"_id": list(self.rows), "v": list(self.rows.values())}, schema=self.schema)
        return flight.RecordBatchStream(batch)


class GatewayRecoveryDrillTest(unittest.TestCase):
    def test_move_history_rejects_repeated_effects_and_source_acks_beyond_the_seal(self):
        acknowledged = {"row": 1, "incarnation": SOURCE, "position": 7}
        row = {"_id": 1, "v": 1 ^ 0x5A5A}
        self.assertEqual(verify_history([row], [acknowledged], {1}, SOURCE, DESTINATION, 7), 1)
        with self.assertRaisesRegex(RuntimeError, "duplicate write effects"):
            verify_history([row, row], [acknowledged], {1}, SOURCE, DESTINATION, 7)
        with self.assertRaisesRegex(RuntimeError, "missing acknowledged rows"):
            verify_history([], [acknowledged], {1}, SOURCE, DESTINATION, 7)
        with self.assertRaisesRegex(RuntimeError, "crossed the certified source cut"):
            verify_history([row], [acknowledged], {1}, SOURCE, DESTINATION, 6)

    def test_move_latency_keeps_ack_gap_distinct_from_warm_latency(self):
        pre_move = [{"start": tick - 0.125, "end": tick, "cell": "source"}
                    for tick in range(1, WINDOW + 1)]
        post_move = [{"start": tick - 0.125, "end": tick, "cell": "destination", "receipt": {"replayed": False}}
                     for tick in range(WINDOW + 5, WINDOW * 2 + 5)]
        post_move[0]["start"] -= 1
        report = write_latency(pre_move + post_move, WINDOW + 1)
        self.assertEqual(report["longest_write_ack_gap_seconds"], 5)
        self.assertEqual(report["pre_move_p95_seconds"], 0.125)
        self.assertEqual(report["post_move_p95_seconds"], 0.125)
        self.assertEqual(report["freeze_to_pre_move_p95_seconds"], WINDOW + 3)

    def test_gateway_redirect_disconnects_old_sessions_and_routes_new_ones(self):
        def respond(connection, reply):
            while connection.recv(1):
                connection.sendall(reply)

        with ExitStack() as stack:
            source = listener(stack, socketserver.ThreadingTCPServer, ("127.0.0.1", 0), lambda conn: respond(conn, b"s"))
            destination = listener(stack, socketserver.ThreadingTCPServer, ("127.0.0.1", 0), lambda conn: respond(conn, b"d"))
            route = LoopbackLink(stack, f"{source[0]}:{source[1]}")
            with socket.create_connection(address(route.endpoint), timeout=2) as first:
                first.sendall(b"?")
                self.assertEqual(first.recv(1), b"s")
                route.redirect(f"{destination[0]}:{destination[1]}")
                self.assertEqual(first.recv(1), b"")
                with socket.create_connection(address(route.endpoint), timeout=2) as next_session:
                    next_session.sendall(b"?")
                    self.assertEqual(next_session.recv(1), b"d")

    def test_regional_summary_keeps_all_four_milestones(self):
        case = "regional-standby-directory-retry"
        report = summarize([{
            "case": case, "outcome": "published", "staging_phases": [], "acquisition_phases": [],
            "recovery_commands_seconds": {}, "source_acknowledged_writes_lost": 0,
            "confirmed_loss_to_signed_publication_seconds": 5, "confirmed_loss_to_directory_activation_seconds": 7,
            "confirmed_loss_to_gateway_write_seconds": 8, "confirmed_loss_to_queue_acknowledgement_seconds": 10,
            "recorded_installation_to_reaper_pickup_seconds": 1, "directory_refusal_to_retry_seconds": 6,
        }])[case]
        self.assertEqual([report[step]["median"] for step in (
            "signed_publication_seconds", "directory_activation_seconds", "recovery_seconds", "queue_acknowledgement_seconds",
        )], [5, 7, 8, 10])
        self.assertEqual(report["recorded_installation_to_reaper_pickup_seconds"]["median"], 1)
        self.assertEqual(report["directory_refusal_to_retry_seconds"]["median"], 6)

    def test_profile_phases_belong_to_the_requested_operation(self):
        with tempfile.TemporaryDirectory() as directory:
            log = Path(directory) / "profile.stderr"
            events = [
                {"logger": "xtdb.recovery", "message": "recovery phase",
                 "context": {"operation_id": operation, "phase": "apply_object_holds",
                             "elapsed_ms": elapsed, "succeeded": "true"}}
                for operation, elapsed in ((SOURCE, "15"), (DESTINATION, "250"))
            ]
            log.write_text("\n".join(json.dumps(event) for event in events))
            self.assertEqual(recovery_phases(log, SOURCE), [
                {"phase": "apply_object_holds", "elapsed_ms": 15, "succeeded": True},
            ])

    def test_expected_refusal_requires_the_exact_cli_error(self):
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            commands = Commands({}, root, 2, None)
            for index, (code, status) in enumerate((("rtdb/lineage-floor", 1), ("rtdb/journal-unavailable", 1),
                                                    ("rtdb/lineage-floor", 0))):
                command = [sys.executable, "-c", f"import sys; print('{code}: detail', file=sys.stderr); sys.exit({status})"]
                if index == 0:
                    self.assertEqual(commands.invoke(f"stage-{index}", command, expected_error="rtdb/lineage-floor"), code)
                else:
                    with self.assertRaises(RuntimeError):
                        commands.invoke(f"stage-{index}", command, expected_error="rtdb/lineage-floor")

    def test_stage_uses_destination_cell_without_rebinding_other_operator_commands(self):
        with tempfile.TemporaryDirectory() as directory:
            commands = Commands({"rtdb": sys.executable}, Path(directory), 2,
                                {"RTDB_ACTIVATION_CELL_ID": SOURCE})
            report_cell = "import json, os; print(json.dumps(os.environ['RTDB_ACTIVATION_CELL_ID']))"
            self.assertEqual(commands.operator("stage", "-c", report_cell, cell=DESTINATION), DESTINATION)
            self.assertEqual(commands.operator("status", "-c", report_cell), SOURCE)

    def test_publish_fault_forwards_request_and_keeps_success_from_operator(self):
        def frame(value):
            body = json.dumps(value).encode()
            return len(body).to_bytes(4, "big") + body

        operation = {"operation_id": SOURCE}
        request = frame({"action": {"Recovery": {"action": "Publish", "operation": operation}}})
        published = {"stage": "published", "intent": {"operation": operation}}
        with tempfile.TemporaryDirectory(prefix="rtdb-publish-", dir="/tmp") as directory:
            root = Path(directory)
            observed = root / "observed.json"
            broker = root / "broker.sock"
            with socket.socket(socket.AF_UNIX) as listener:
                listener.bind(str(broker))
                listener.listen(1)
                listener.settimeout(2)
                operator, proxy = socket.socketpair()
                with operator, proxy:
                    fault = threading.Thread(target=lose_publish_reply, args=(proxy, broker, observed))
                    fault.start()
                    try:
                        operator.sendall(request)
                        connection, _ = listener.accept()
                        with connection, connection.makefile("rb") as reader:
                            connection.settimeout(2)
                            self.assertEqual(broker_frame(reader), request)
                            connection.sendall(frame({"Ok": published}))
                        wait_until(observed.exists, "published reply", timeout=2)
                        self.assertEqual(json.loads(observed.read_text()), published)
                        operator.settimeout(.1)
                        with self.assertRaises(socket.timeout):
                            operator.recv(4)
                    finally:
                        operator.shutdown(socket.SHUT_RDWR)
                        fault.join(2)
                    self.assertFalse(fault.is_alive())

    def test_checkpoint_fault_controls_which_side_of_the_directory_commit_is_observed(self):
        def line(message):
            return json.dumps(message).encode() + b"\n"

        record = {"name": "drill", "application_checkpoint_recovery_revision": 2}
        lookup = line({"id": 1, "op": {"deployment_by_name": {"name": "drill"}}})
        lookup_reply = line({"id": 1, "result": {"Ok": {"optional_deployment": None}}})
        update = line({"id": 2, "op": {"replace_deployment": {"record": record, "expected": 1}}})
        applied = line({"id": 2, "result": {"Ok": {"deployment_replace": {"Applied": record}}}})
        for boundary, commits in (("publication", False), ("checkpoint-assessment", True)):
            with self.subTest(boundary=boundary), tempfile.TemporaryDirectory() as root, socket.socket() as listener:
                observed = Path(root) / "interruption.json"
                listener.bind(("127.0.0.1", 0))
                listener.listen(1)
                listener.settimeout(2)
                reaper, proxy = socket.socketpair()
                with reaper, proxy:
                    destination = f"127.0.0.1:{listener.getsockname()[1]}"
                    fault = threading.Thread(target=interrupt_reaper_directory,
                                             args=(proxy, destination, "drill", boundary, observed))
                    fault.start()
                    try:
                        backend, _ = listener.accept()
                        with backend, backend.makefile("rb") as requests, reaper.makefile("rb") as replies:
                            backend.settimeout(2)
                            reaper.settimeout(2)
                            reaper.sendall(lookup)
                            self.assertEqual(requests.readline(), lookup)
                            backend.sendall(lookup_reply)
                            self.assertEqual(replies.readline(), lookup_reply)
                            reaper.sendall(update)
                            if commits:
                                self.assertEqual(requests.readline(), update)
                                backend.sendall(applied)
                            wait_until(observed.exists, "interrupted checkpoint update", timeout=2)
                            self.assertEqual(json.loads(observed.read_bytes()), {"revision": 2, "applied": commits})
                            if not commits:
                                backend.settimeout(.1)
                                with self.assertRaises(socket.timeout):
                                    backend.recv(1)
                            reaper.settimeout(.1)
                            with self.assertRaises(socket.timeout):
                                reaper.recv(1)
                    finally:
                        reaper.shutdown(socket.SHUT_RDWR)
                        fault.join(2)
                    self.assertFalse(fault.is_alive())

    def test_directory_refusal_forwards_the_retry_after_verification(self):
        record = {"name": "drill", "application_checkpoint_recovery_revision": 2}
        update = {"op": {"replace_deployment": {"record": record, "expected": 1}}}
        permit_retry = threading.Event()
        with tempfile.TemporaryDirectory() as root, socket.socket() as listener:
            observed = Path(root) / "refusal.json"
            listener.bind(("127.0.0.1", 0))
            listener.listen(1)
            listener.settimeout(2)
            reaper, proxy = socket.socketpair()
            with reaper, proxy:
                destination = f"127.0.0.1:{listener.getsockname()[1]}"
                fault = threading.Thread(target=interrupt_reaper_directory,
                                         args=(proxy, destination, "drill", "directory-retry", observed, permit_retry))
                fault.start()
                try:
                    backend, _ = listener.accept()
                    with backend, backend.makefile("rb") as requests, reaper.makefile("rb") as replies:
                        reaper.settimeout(2)
                        reaper.sendall(json.dumps({**update, "id": 1}).encode() + b"\n")
                        refused = json.loads(replies.readline())
                        self.assertEqual(refused["result"]["Ok"]["deployment_replace"]["Refused"]["code"],
                                         "test/checkpoint-directory-refused")
                        self.assertEqual(json.loads(observed.read_bytes()), {"revision": 2, "applied": False})
                        reaper.sendall(json.dumps({**update, "id": 2}).encode() + b"\n")
                        backend.settimeout(.1)
                        with self.assertRaises(socket.timeout):
                            backend.recv(1)
                        permit_retry.set()
                        backend.settimeout(2)
                        self.assertEqual(json.loads(requests.readline()), {**update, "id": 2})
                        applied = {"id": 2, "result": {"Ok": {"deployment_replace": {"Applied": record}}}}
                        backend.sendall(json.dumps(applied).encode() + b"\n")
                        self.assertEqual(json.loads(replies.readline()), applied)
                finally:
                    permit_retry.set()
                    reaper.shutdown(socket.SHUT_RDWR)
                    fault.join(2)
                self.assertFalse(fault.is_alive())

    def test_publication_requires_original_cut_generation_and_one_revision(self):
        source = {"incarnation": SOURCE, "revision": 3}
        staged = {"manifest_sha256": "00" * 32, "source_lsn": 8,
                  "source_position": 7, "key_hold": {"operation": SOURCE}}
        installation = {"manifest_digest": [0] * 32, "source_cut": {"lsn": 8, "position": 7},
                        "key_hold": staged["key_hold"]}
        published = {"stage": "published", "binding": {"incarnation": DESTINATION, "revision": 4},
                     "intent": {"operation": {"operation_id": SOURCE}}, "installation": installation}
        self.assertEqual(published_result(published, SOURCE, source, DESTINATION, staged)["restored_source_lsn"], 8)
        for invalid_stage in ({**staged, "source_lsn": 9}, {**staged, "key_hold": {}}):
            with self.assertRaises(RuntimeError):
                published_result(published, SOURCE, source, DESTINATION, invalid_stage)
        with self.assertRaises(RuntimeError):
            published_result(published, SOURCE, {**source, "revision": 4}, DESTINATION, staged)

    def test_gateway_retries_handshake_interruption_and_unmounted_database(self):
        closed = flight.FlightInternalError("Could not finish writing before closing")
        unmounted = pa.ArrowInvalid("Flight returned invalid argument error, with message: Unknown database: drill")
        for error in (closed, unmounted):
            self.assertTrue(retryable_gateway_error(error, "drill", handshaking=True))
            self.assertFalse(retryable_gateway_error(error, "drill", handshaking=False))
        self.assertFalse(retryable_gateway_error(unmounted, "other", handshaking=True))
        self.assertFalse(retryable_gateway_error(flight.FlightInternalError("Bad frame"), "drill", handshaking=True))

    def test_gateway_sends_authenticated_flight_writes_and_reads_back_sql(self):
        with tempfile.TemporaryDirectory() as directory:
            password = Path(directory) / "password"
            password.write_text("secret")
            with LoopbackFlight() as server:
                gateway = Gateway({
                    "endpoint": f"grpc://127.0.0.1:{server.port}", "database": "drill",
                    "user": "drill", "password_file": str(password),
                }, 2.0, uuid.uuid4())
                connection = gateway.connect()
                try:
                    ack = gateway.put(connection, 1, 1)
                finally:
                    connection[0].close()
                self.assertEqual(ack["incarnation"], DESTINATION)
                self.assertEqual(gateway.read_rows(ack), {ack["row"]: ack["row"] ^ 0x5A5A})

    def test_keeper_lag_uses_acknowledgements_observed_before_sampling(self):
        probe = {"keepers": {
            "caught_up": {"readable_lsn": 12},
            "lagging": {"readable_lsn": 8},
            "unknown": {"readable_lsn": None},
        }}
        receipts = [
            {"position": 8, "at": 1.0},
            {"position": 10, "at": 2.0},
            {"position": 12, "at": 2.5},
            {"position": 13, "at": 3.5},
        ]
        result = measure_keeper_lag(probe, receipts, 3.0)
        self.assertEqual(result, {
            "caught_up": {"acknowledged_writes_beyond_cut": 0, "oldest_uncovered_ack_seconds": 0.0},
            "lagging": {"acknowledged_writes_beyond_cut": 2, "oldest_uncovered_ack_seconds": 1.0},
            "unknown": {"acknowledged_writes_beyond_cut": None, "oldest_uncovered_ack_seconds": None},
        })

    def test_readback_checks_both_sides_of_the_restored_cut(self):
        receipts = [
            {"incarnation": SOURCE, "position": 3, "row": 1},
            {"incarnation": SOURCE, "position": 5, "row": 2},
            {"incarnation": DESTINATION, "position": 6, "row": 3},
        ]
        rows = {1: 1 ^ 0x5A5A, 3: 3 ^ 0x5A5A}
        self.assertEqual(assess_recovery(receipts, SOURCE, 4, rows), {
            "source_acknowledged_writes": 2, "source_acknowledged_writes_lost": 1,
            "last_acknowledged_source_position": 5, "last_recovered_acknowledged_position": 3,
        })
        with self.assertRaises(RuntimeError):
            assess_recovery(receipts, SOURCE, 4, {**rows, 2: 2 ^ 0x5A5A})
        with self.assertRaises(RuntimeError):
            assess_recovery(receipts, SOURCE, 4, {**rows, 3: 0})

    def test_basis_keeps_incarnation_and_unsigned_position(self):
        self.assertEqual(decode_basis(uuid.UUID(SOURCE).bytes + (2**63 + 2).to_bytes(8, "big")),
                         (SOURCE, 2**63 + 2))
        with self.assertRaises(ValueError):
            decode_basis(b"short")

    def test_stage_timings_require_a_completed_stage(self):
        with tempfile.TemporaryDirectory() as directory:
            log = Path(directory) / "stage.stderr"
            event = {
                "logger": "xtdb.recovery", "message": "recovery phase",
                "context": {"phase": "fetch_salvage_proof", "elapsed_ms": "14.5", "succeeded": "false"},
            }
            log.write_text(json.dumps(event) + "\n")
            with self.assertRaises(RuntimeError):
                stage_phases(log)
            with log.open("a") as output:
                event["context"] = {"phase": "stage_total", "elapsed_ms": "18.25", "succeeded": "true"}
                output.write(json.dumps(event) + "\n")
            self.assertEqual(stage_phases(log), [
                {"phase": "fetch_salvage_proof", "elapsed_ms": 14.5, "succeeded": False},
                {"phase": "stage_total", "elapsed_ms": 18.25, "succeeded": True},
            ])

    def test_stage_timings_can_record_a_refused_stage(self):
        with tempfile.TemporaryDirectory() as directory:
            log = Path(directory) / "stage.stderr"
            log.write_text(json.dumps({
                "logger": "xtdb.recovery", "message": "recovery phase",
                "context": {"phase": "stage_total", "elapsed_ms": "22", "succeeded": "false"},
            }) + "\n")
            self.assertEqual(stage_phases(log, succeeded=False), [
                {"phase": "stage_total", "elapsed_ms": 22, "succeeded": False},
            ])
            with self.assertRaises(RuntimeError):
                stage_phases(log)


if __name__ == "__main__":
    unittest.main()

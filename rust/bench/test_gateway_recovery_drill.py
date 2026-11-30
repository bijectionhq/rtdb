import json
from pathlib import Path
import sys
import tempfile
from types import SimpleNamespace
import unittest
import uuid

import pyarrow as pa
from pyarrow import flight

from gateway_recovery_drill import Drill, Gateway, assess_recovery, decode_basis, measure_keeper_lag, retryable_gateway_error, stage_phases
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
    def test_expected_refusal_requires_the_exact_cli_error(self):
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            password = root / "password"
            password.write_text("secret")
            drill = Drill({
                "source": {"incarnation": SOURCE}, "survivor": SOURCE,
                "activation": {"id": SOURCE, "journal": str(root / "journal")},
                "gateway": {"database": "drill", "password_file": str(password)},
            }, SimpleNamespace(output=root, request_timeout=2, command_timeout=2))
            for index, (code, status) in enumerate((("rtdb/lineage-floor", 1), ("rtdb/journal-unavailable", 1),
                                                    ("rtdb/lineage-floor", 0))):
                command = [sys.executable, "-c", f"import sys; print('{code}: detail', file=sys.stderr); sys.exit({status})"]
                if index == 0:
                    self.assertEqual(drill.invoke(f"stage-{index}", command, expected_error="rtdb/lineage-floor"), code)
                else:
                    with self.assertRaises(RuntimeError):
                        drill.invoke(f"stage-{index}", command, expected_error="rtdb/lineage-floor")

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

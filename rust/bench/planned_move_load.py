"""Client-side evidence for a planned cross-cell move."""

from collections import Counter
from concurrent.futures import Future, ThreadPoolExecutor
from contextlib import contextmanager
import json
import math
from queue import Queue
import threading
import time

from pyarrow import ArrowInvalid

from gateway_recovery_drill import retryable_gateway_error
from local_gateway_recovery import wait_until
from v1_transact_commits import key_for


WINDOW = 24
PROBE_ROW = (2 << 40) | 1


def p95_latency(events):
    durations = sorted(event["end"] - event["start"] for event in events)
    return durations[math.ceil(len(durations) * 0.95) - 1]


def write_latency(events, freeze_at):
    before = [event for event in events if event["end"] < freeze_at][-WINDOW:]
    after = [event for event in events if event["cell"] == "destination" and not event["receipt"]["replayed"]]
    if len(before) != WINDOW or len(after) < WINDOW:
        raise RuntimeError("The write ledger needs a full latency window on each side of cutover")
    baseline = p95_latency(before)
    regained = None
    for end in range(WINDOW, len(after) + 1):
        if p95_latency(after[end - WINDOW:end]) <= baseline:
            regained = after[end - 1]["end"] - freeze_at
            break
    across_cutover = [before[-1], *(event for event in events if event["end"] >= freeze_at)]
    longest_gap = max(right["end"] - left["end"] for left, right in zip(across_cutover, across_cutover[1:]))
    return {
        "window_writes": WINDOW,
        "pre_move_p95_seconds": baseline,
        "post_move_p95_seconds": p95_latency(after[-WINDOW:]),
        "freeze_to_pre_move_p95_seconds": regained,
        "longest_write_ack_gap_seconds": longest_gap,
    }


def verify_history(history, acknowledgements, attempted_rows, source, successor, cut):
    if any(ack["incarnation"] not in (source, successor)
           or ack["incarnation"] == source and ack["position"] > cut for ack in acknowledgements):
        raise RuntimeError("A write acknowledgement crossed the certified source cut or named an unselected incarnation")
    counts = Counter(row["_id"] for row in history)
    missing = {ack["row"] for ack in acknowledgements} - counts.keys()
    if missing:
        raise RuntimeError(f"The successor is missing acknowledged rows: {sorted(missing)}")
    if any(count != 1 for count in counts.values()):
        raise RuntimeError("The successor has duplicate write effects in its system-time history")
    if counts.keys() - attempted_rows or any(row["v"] != (row["_id"] ^ 0x5A5A) for row in history):
        raise RuntimeError("The successor history contains a row the client did not write")
    return len(counts)


class PlannedMoveLoad:
    def __init__(self, fixture, operation, gateways, exact_basis=None, route_successor=None):
        self.fixture = fixture
        self.operation = operation
        self.gateways = dict(zip(("source", "destination"), gateways, strict=True))
        self.stop = threading.Event()
        self.successor = Future()
        self.successor_basis = Future()
        self.incoming = Queue()
        self.events = []
        self.exact_basis = exact_basis
        self.route_successor = route_successor
        self.route_lock = threading.Lock()

    def follow_binding(self):
        while not self.stop.is_set():
            active = self.fixture.regional_request("source", "active_binding")
            if active["outcome"] == "active_binding" and active["revision"] != 1:
                if (active["revision"] != 2 or active["recovery_operation"] != self.operation
                        or active["cell"] != self.fixture.cells["destination"]["id"]
                        or active["active_incarnation"] == self.fixture.incarnation):
                    raise RuntimeError(f"The client discovered an unexpected published binding: {active}")
                self.incoming.put({"kind": "binding", "at": time.monotonic(), "signed_binding": active})
                with self.route_lock:
                    if self.route_successor is not None:
                        self.route_successor()
                    self.successor.set_result(active["active_incarnation"])
                return
            if (active["outcome"] != "inactive" and
                    (active["outcome"] != "active_binding" or active["cell"] != self.fixture.cells["source"]["id"]
                     or active["active_incarnation"] != self.fixture.incarnation)):
                raise RuntimeError(f"The client discovered an unexpected source binding: {active}")
            self.stop.wait(0.10)

    def run_requests(self, kind):
        connection = None
        cell = None
        sequence = 1
        exact_read = kind == "read" and self.exact_basis is not None
        try:
            while not self.stop.is_set():
                target = "destination" if self.successor.done() else "source"
                if cell != target and connection is not None:
                    connection[0].close()
                    connection = None
                cell = target
                if exact_read and cell == "destination" and not self.successor_basis.done():
                    self.stop.wait(0.05)
                    continue
                gateway = self.gateways[cell]
                event = {"kind": kind, "cell": cell, "start": time.monotonic()}
                if kind == "write":
                    event.update(row=(1 << 40) | sequence, key=key_for(gateway.run_id, 1, sequence).hex())
                try:
                    if connection is None:
                        connection = gateway.connect(exact_read=True) if exact_read else gateway.connect()
                        with self.route_lock:
                            if cell == "source" and self.successor.done():
                                connection[0].close()
                                connection = None
                                continue
                    if kind == "write":
                        receipt = gateway.transact(connection, 1, sequence)
                        expected = self.fixture.incarnation if cell == "source" else self.successor.result()
                        if receipt["incarnation"] != expected:
                            raise RuntimeError(f"A {cell} request acknowledged an unexpected incarnation")
                        if cell == "destination" and not receipt["replayed"] and not self.successor_basis.done():
                            self.successor_basis.set_result(receipt)
                        event["receipt"] = receipt
                        sequence += 1
                    else:
                        row = 1 if cell == "source" or exact_read else PROBE_ROW
                        sql = f"SELECT _id, v FROM public.{gateway.table} WHERE _id = {row}"
                        if exact_read:
                            basis = self.exact_basis if cell == "source" else self.successor_basis.result()
                            rows = gateway.query(connection, sql, exactly=basis)
                        else:
                            rows = gateway.query(connection, sql)
                        if rows != [{"_id": row, "v": row ^ 0x5A5A}]:
                            raise RuntimeError(f"A {cell} read did not see committed row {row}: {rows}")
                        event["row"] = row
                except Exception as error:
                    if not retryable_gateway_error(error, gateway.plan["database"], handshaking=connection is None):
                        raise
                    event["error"] = {"type": type(error).__name__, "message": str(error)}
                    if connection is not None:
                        connection[0].close()
                        connection = None
                self.incoming.put({**event, "end": time.monotonic()})
                self.stop.wait(0.05)
        finally:
            if connection is not None:
                connection[0].close()

    def collect(self):
        for task in self.tasks:
            if task.done():
                task.result()
        while not self.incoming.empty():
            self.events.append(self.incoming.get_nowait())

    def successes(self, kind, cell):
        self.collect()
        return [event for event in self.events if event["kind"] == kind and event["cell"] == cell and "error" not in event]

    def wait_warm(self, cell, count, after=0):
        def warm():
            writes = [event for event in self.successes("write", cell)
                      if event["start"] > after and not event["receipt"]["replayed"]]
            return writes if len(writes) >= count and self.successes("read", cell) else None
        return wait_until(warm, f"{count} successful {cell} writes with concurrent reads")

    def probe(self, cell):
        gateway = self.gateways[cell]
        connection = gateway.connect()
        before = time.monotonic()
        try:
            observed = gateway.transact(connection, 2, 1)
        finally:
            connection[0].close()
        self.incoming.put({"kind": "probe", "cell": cell, "start": before, "end": time.monotonic(),
                           "outcome": "reply_discarded" if cell == "source" else "retry_received",
                           "receipt": observed})
        return observed

    def finish(self, writes, original_probe, freeze_at, result):
        successor = result["successor"]
        if self.successor.result(timeout=5) != successor:
            raise RuntimeError("The client followed a different signed publication")
        replay = self.probe("destination")
        self.wait_warm("destination", WINDOW * 2)
        self.stop.set()
        for task in self.tasks:
            task.result()
        self.collect()
        if (original_probe["incarnation"] != self.fixture.incarnation or original_probe["replayed"]
                or replay != {**original_probe, "incarnation": successor, "replayed": True}):
            raise RuntimeError("The retried key did not return the original committed receipt")
        written = [event for event in self.events if event["kind"] == "write" and "receipt" in event]
        destination = [event for event in written if event["cell"] == "destination" and not event["receipt"]["replayed"]]
        gateway = self.gateways["destination"]
        connection = gateway.connect()
        try:
            probe_sql = f"SELECT _id, v FROM public.{gateway.table} WHERE _id = {PROBE_ROW}"
            if gateway.query(connection, probe_sql, after=original_probe) != [{"_id": PROBE_ROW, "v": PROBE_ROW ^ 0x5A5A}]:
                raise RuntimeError("The successor rejected a read floor from its retained source history")
            try:
                gateway.query(connection, probe_sql, after={**original_probe, "position": result["restored_source_position"] + 1})
            except ArrowInvalid as error:
                if "beyond the prefix retained by recovery" not in str(error):
                    raise
            else:
                raise RuntimeError("The successor admitted a source read floor beyond the certified cut")
            history = gateway.query(connection, f"SELECT _id, v FROM public.{gateway.table} FOR ALL SYSTEM_TIME",
                                    after=destination[-1]["receipt"])
        finally:
            connection[0].close()
        acknowledgements = [*writes, original_probe, replay, *(event["receipt"] for event in written)]
        attempted_rows = {ack["row"] for ack in acknowledgements}
        attempted_rows.update(event["row"] for event in self.events if event["kind"] == "write")
        effects = verify_history(history, acknowledgements, attempted_rows, self.fixture.incarnation,
                                 successor, result["restored_source_position"])
        source_acks = [ack for ack in acknowledgements if ack is not original_probe
                       and ack["incarnation"] == self.fixture.incarnation]
        last_source_ack = max(ack["position"] for ack in source_acks)
        last_source_ack_at = max(event["end"] for event in written if event["cell"] == "source")
        reads = self.successes("read", "destination")
        return {
            "source_acknowledged_writes": len(source_acks),
            "source_acknowledged_writes_lost": 0,
            "last_acknowledged_source_position": last_source_ack,
            "last_recovered_acknowledged_position": last_source_ack,
            "source_to_successor_write_gap_seconds": destination[0]["end"] - last_source_ack_at,
            "distinct_write_effects": effects,
            "cross_cell_key_replayed": True,
            "source_read_floor_verified": True,
            "destination_acknowledged_writes": len(destination),
            "freeze_to_successor_write_seconds": destination[0]["end"] - freeze_at,
            "freeze_to_first_correct_read_seconds": reads[0]["end"] - freeze_at,
            "source_reads": len(self.successes("read", "source")),
            "destination_reads": len(reads),
            "retryable_attempts": sum("error" in event for event in self.events),
            **write_latency(written, freeze_at),
        }


@contextmanager
def planned_load(fixture, operation, gateways, seed, *, exact_reads=False, route_successor=None):
    load = PlannedMoveLoad(fixture, operation, gateways, seed if exact_reads else None, route_successor)
    seed_key = key_for(gateways[0].run_id, 0, 1).hex()
    load.events.append({"kind": "seed", "cell": "source", "receipt": {**seed, "key": seed_key}})
    with ThreadPoolExecutor(max_workers=3) as pool:
        load.tasks = [pool.submit(load.follow_binding), pool.submit(load.run_requests, "read"),
                      pool.submit(load.run_requests, "write")]
        try:
            yield load
        finally:
            load.stop.set()
            pool.shutdown(wait=True)
            while not load.incoming.empty():
                load.events.append(load.incoming.get_nowait())
            with (fixture.output / "client-ledger.jsonl").open("x") as ledger:
                for event in load.events:
                    ledger.write(json.dumps(event) + "\n")

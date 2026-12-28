#!/usr/bin/env python3
"""Measure rtdb.v1 Transact commits: the write path's throughput baseline (W14, P6).

Each client commits distinct-key single-row `Put`s through the `rtdb.v1.Rtdb/Transact`
gRPC call and waits for its receipt. The benchmark reports commits per second and
latency percentiles per client count, then checks every acknowledged key with
`rtdb.v1.Rtdb/TxStatus` and verifies distinct opaque bases. Given the official `rtdb`
binary it runs `rtdb run --config` with a `process.local` document. Use `--endpoint`
for a separately prepared local topology, such as a cell's ingress, and label it with
`--mode`.

Requires PyArrow and grpcio. Request bodies are hand-encoded protobuf for
rust/proto/rtdb.v1.proto, so no generated stubs are needed.

"""

import argparse
import base64
import concurrent.futures
import contextlib
import ipaddress
import json
import pathlib
import struct
import subprocess
import tempfile
import threading
import time
import urllib.parse
import uuid

import grpc
import pyarrow as pa

BRANCH = "main"
DEFAULT_DATABASE = "xtdb"


# --- protobuf encoding (proto3, only what TransactRequest and TxStatusRequest need) ---

def varint(value):
    out = bytearray()
    while True:
        byte = value & 0x7F
        value >>= 7
        if value:
            out.append(byte | 0x80)
        else:
            out.append(byte)
            return bytes(out)


def tag(field, wire):
    return varint(field << 3 | wire)


def length_delimited(field, payload):
    return tag(field, 2) + varint(len(payload)) + payload


def string(field, text):
    return length_delimited(field, text.encode())


def boolean(field, value):
    return tag(field, 0) + varint(1) if value else b""


def arrow_cell(array):
    """Cell{arrow_ipc}: an Arrow IPC stream with exactly one scalar cell."""
    batch = pa.record_batch({"value": array})
    buffer = pa.BufferOutputStream()
    with pa.ipc.new_stream(buffer, batch.schema) as stream:
        stream.write_batch(batch)
    return length_delimited(1, buffer.getvalue().to_pybytes())


NO_PAYLOAD = object()


def put_op(table, identity, value, *, payload=NO_PAYLOAD):
    cells = {"_id": arrow_cell(pa.array([identity], type=pa.int64())),
             "v": arrow_cell(pa.array([value], type=pa.int64()))}
    if payload is not NO_PAYLOAD:
        cells["payload"] = arrow_cell(pa.array([payload], type=pa.binary()))
    # map<string, Cell> cells = 1: repeated entries {key = 1; value = 2}.
    row = b"".join(length_delimited(1, string(1, name) + length_delimited(2, cell))
                   for name, cell in cells.items())
    # The server refuses a put that does not say whether it may replace a row, so false is written too.
    put = string(1, BRANCH) + string(2, table) + length_delimited(3, row) + tag(4, 0) + varint(0)
    return length_delimited(1, put)  # Op.put = 1


def delete_op(table, identity):
    entity = arrow_cell(pa.array([identity], type=pa.int64()))
    return length_delimited(2, string(1, BRANCH) + string(2, table) + length_delimited(3, entity))


KEY_WINDOW_MICROS = 3_000_000_000


# Window { from_any = {}, to_any = {} }: a request states that it has no limit at either end.
ANY_TIME = length_delimited(4, b"") + length_delimited(6, b"")


def retry_key(key):
    """RetryKey { bounded = { horizon_micros, nonce } } of the canonical bytes, whose first eight hold the horizon."""
    horizon = struct.unpack(">Q", key[:8])[0] & ~(1 << 63)
    bounded = tag(1, 0) + varint(horizon << 1) + length_delimited(2, key[8:])  # sint64 is zigzag
    return length_delimited(2, bounded)


def transact_request(database, key, table, identity, *, payload=NO_PAYLOAD):
    return (length_delimited(14, retry_key(key))
            + length_delimited(5, put_op(table, identity, identity ^ 0x5A5A, payload=payload))
            + length_delimited(3, ANY_TIME)
            + string(12, database))


def tx_status_request(database, key):
    return length_delimited(4, retry_key(key)) + string(3, database)


# --- protobuf decoding (Receipt) ---

def fields(body):
    position = 0
    while position < len(body):
        key, position = read_varint(body, position)
        field, wire = key >> 3, key & 7
        if wire == 0:
            value, position = read_varint(body, position)
        elif wire == 2:
            size, position = read_varint(body, position)
            value, position = body[position:position + size], position + size
        else:
            raise ValueError(f"unexpected wire type {wire}")
        yield field, value


def read_varint(body, position):
    shift, value = 0, 0
    while True:
        byte = body[position]
        position += 1
        value |= (byte & 0x7F) << shift
        if not byte & 0x80:
            return value, position
        shift += 7


def zigzag(value):
    return (value >> 1) ^ -(value & 1)


def receipt(body):
    parsed = dict(key=None, basis=None, system_time=None, outcome=None, replayed=False)
    for field, value in fields(bytes(body)):
        if field == 1:
            parsed["key"] = bytes(value)
        elif field == 2:
            parsed["basis"] = dict(fields(bytes(value))).get(1, b"")
        elif field == 3:
            parsed["system_time"] = zigzag(value)
        elif field in (4, 5, 6):
            parsed["outcome"] = {4: "then", 5: "otherwise", 6: "refused"}[field]
        elif field == 7:
            parsed["replayed"] = bool(value)
    return parsed


# --- the run ---

def key_for(trial, client_id, sequence):
    """Canonical bytes of a key that expires within the hour the server admits."""
    horizon = time.time_ns() // 1000 + KEY_WINDOW_MICROS
    return struct.pack(">Q", horizon | 1 << 63) + trial.bytes + struct.pack(">QQ", client_id, sequence)


class Client:
    """One HTTP/2 channel to the listener, calling `rtdb.v1.Rtdb` with raw protobuf bodies."""

    def __init__(self, endpoint, database, authorization, ca):
        url = urllib.parse.urlsplit(endpoint)
        target = f"{url.hostname}:{url.port}"
        self.channel = (grpc.secure_channel(target, grpc.ssl_channel_credentials(root_certificates=ca))
                        if url.scheme == "grpc+tls" else grpc.insecure_channel(target))
        self.database = database
        self.metadata = (("authorization", authorization),)

    def call(self, method, body):
        rpc = self.channel.unary_unary(f"/rtdb.v1.Rtdb/{method}")
        return rpc(body, timeout=30, metadata=self.metadata)

    def transact(self, key, table, identity):
        return receipt(self.call("Transact", transact_request(self.database, key, table, identity)))

    def tx_status(self, key):
        return receipt(self.call("TxStatus", tx_status_request(self.database, key)))

    def close(self):
        self.channel.close()


def require_transact(client, trial, table):
    key = key_for(trial, 0, 0)
    deadline = time.monotonic() + 45
    while True:
        try:
            reply = client.transact(key, table, -1)
            break
        except grpc.RpcError as error:
            if error.code() == grpc.StatusCode.UNAVAILABLE and time.monotonic() < deadline:
                time.sleep(0.05)
                continue
            if error.code() == grpc.StatusCode.UNIMPLEMENTED:
                raise SystemExit(f"This server does not serve rtdb.v1.Rtdb/Transact: {error.details()}") from error
            raise
    if reply["key"] != key or reply["outcome"] != "then" or not reply["basis"]:
        raise RuntimeError(f"RTDB did not accept the v1 startup probe: {reply}")


def measure(connect, trial, table, count, seconds, warmup, rate):
    start = 0.0

    def begin():
        nonlocal start
        start = time.perf_counter()

    gate = threading.Barrier(count, action=begin)

    def worker(client_id):
        try:
            client = connect()
            acknowledged, latencies = [], []
            try:
                gate.wait(timeout=45)
                sequence = 0
                while True:
                    if rate:
                        due = start + (sequence * count + client_id) / rate
                        if (delay := due - time.perf_counter()) > 0:
                            time.sleep(delay)
                    if time.perf_counter() >= start + warmup + seconds:
                        break
                    key = key_for(trial, client_id + 1, sequence)
                    submitted = time.perf_counter()
                    answer = client.transact(key, table, (client_id << 40) | sequence)
                    finished = time.perf_counter()
                    if answer["key"] != key or answer["outcome"] != "then" or answer["replayed"]:
                        raise AssertionError(f"Unexpected receipt {answer}")
                    acknowledged.append(answer)
                    if start + warmup <= submitted < start + warmup + seconds:
                        latencies.append(finished - submitted)
                    sequence += 1
                return acknowledged, latencies
            finally:
                client.close()
        except BaseException:
            gate.abort()
            raise

    with concurrent.futures.ThreadPoolExecutor(max_workers=count) as pool:
        results = [future.result() for future in [pool.submit(worker, i) for i in range(count)]]
    acknowledged = [answer for batch, _ in results for answer in batch]
    latencies = sorted(latency for _, batch in results for latency in batch)
    if not latencies:
        raise RuntimeError("No measured commits")
    if len({answer["basis"] for answer in acknowledged if answer["basis"]}) != len(acknowledged):
        raise AssertionError("Two acknowledged commits share a basis")
    verify(connect, acknowledged)
    return dict(clients=count, seconds=seconds, offered_rate=rate, commits=len(latencies),
                commits_per_second=len(latencies) / seconds,
                p50_ms=latencies[(len(latencies) - 1) // 2] * 1000,
                p99_ms=latencies[(99 * len(latencies) + 99) // 100 - 1] * 1000,
                acknowledged=len(acknowledged), verified=len(acknowledged))


def verify(connect, acknowledged):
    """Every acknowledged key replays its exact receipt through TxStatus."""
    client = connect()
    try:
        for answer in acknowledged:
            replay = client.tx_status(answer["key"])
            if replay != {**answer, "replayed": True}:
                raise AssertionError(f"TxStatus differs for {answer['key'].hex()}: {replay} != {answer}")
    finally:
        client.close()


def local_configuration(data, certs_dir=None):
    base = data.resolve()
    certs = certs_dir.resolve() if certs_dir is not None else base / "certs"
    authn = "!SingleRootUser {insecureLocal: true}"
    return (
        "deployment:\n"
        "  local:\n"
        f"    directory: {json.dumps(str(base / 'cell'))}\n"
        f"    trust: {json.dumps(str(certs / 'ca.pem'))}\n"
        "    identity:\n"
        f"      certificate: {json.dumps(str(certs / 'node.pem'))}\n"
        f"      privateKey: {json.dumps(str(certs / 'node.key'))}\n"
        "    keepers: {zones: [local], quietMs: 10000}\n"
        "    domain: main\n"
        f"    keys: {{directory: {json.dumps(str(base / 'keys'))}}}\n"
        "process:\n"
        "  local:\n"
        "    controlIdentity:\n"
        f"      certificate: {json.dumps(str(certs / 'control.pem'))}\n"
        f"      privateKey: {json.dumps(str(certs / 'control.key'))}\n"
        "    control:\n"
        "      peer: '[::1]:0'\n"
        "      operator: '[::1]:0'\n"
        "      legalErasureBound: P2D\n"
        f"      configuredAccess: {authn}\n"
        "    node:\n"
        "      peer: '[::1]:0'\n"
        f"      cache: {json.dumps(str(base / 'cache'))}\n"
        "      quotaBytes: 1073741824\n"
        "      maxRecordBytes: 1048576\n"
        "      pgwire: off\n"
        "      local:\n"
        "        grpc: '127.0.0.1:0'\n"
        "      engine:\n"
        f"        authn: {authn}\n"
    )


@contextlib.contextmanager
def native_deployment(binary, data, logs, certs_dir=None):
    data.mkdir(parents=True, exist_ok=True)
    config = data / "config.yaml"
    ready_file = data / "ready.json"
    config.write_text(local_configuration(data, certs_dir), encoding="utf-8")
    command = [str(binary), "run", "--config", str(config), "--ready-file", str(ready_file)]
    logs.mkdir(parents=True, exist_ok=True)
    logfile = logs / "node.log"
    with logfile.open("w") as log, subprocess.Popen(command, stdout=log, stderr=subprocess.STDOUT) as process:
        try:
            deadline = time.monotonic() + 45
            while process.poll() is None and time.monotonic() < deadline:
                if ready_file.exists():
                    payload = json.loads(ready_file.read_text(encoding="utf-8"))
                    bound = payload.get("localGrpc")
                    if bound:
                        break
                time.sleep(0.05)
            else:
                raise RuntimeError(f"RTDB failed to listen. See {logfile}")
            yield f"grpc://{bound}"
        finally:
            if process.poll() is None:
                process.terminate()
                try:
                    process.wait(timeout=15)
                except subprocess.TimeoutExpired:
                    process.kill()
                    process.wait()


def endpoint_is_local(endpoint):
    try:
        url = urllib.parse.urlsplit(endpoint)
        host = url.hostname
        if url.scheme not in ("grpc", "grpc+tls") or not host or url.username or url.password or url.path or url.query or url.fragment:
            return False
        return url.port is not None and url.port > 0 and (host == "localhost" or ipaddress.ip_address(host).is_loopback)
    except ValueError:
        return False


def connector(endpoint, database, user, password, ca):
    credentials = (user or "xtdb").encode() + b":" + (password or b"")
    authorization = "Basic " + base64.b64encode(credentials).decode()

    def connect():
        return Client(endpoint, database or DEFAULT_DATABASE, authorization, ca)
    return connect


def main():
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument("binary", type=pathlib.Path, nargs="?", help="official rtdb executable")
    parser.add_argument("output", type=pathlib.Path)
    parser.add_argument("--endpoint", help="connect to an existing local rtdb.v1 gRPC listener")
    parser.add_argument("--database", help="the database --endpoint requests name")
    parser.add_argument("--user", help="Basic principal on --endpoint")
    parser.add_argument("--password-file", type=pathlib.Path)
    parser.add_argument("--ca-file", type=pathlib.Path)
    parser.add_argument("--mode", choices=["multi", "default"], default="default",
                        help="the mode of the --endpoint topology; local process runs default")
    parser.add_argument("--certs-dir", type=pathlib.Path,
                        help="local cell certificate directory (ca.pem, node/control .pem/.key)")
    parser.add_argument("--clients", type=int, nargs="+", default=[1, 4, 16, 32, 64])
    parser.add_argument("--seconds", type=float, default=10)
    parser.add_argument("--warmup", type=float, default=2)
    parser.add_argument("--rate", type=float, help="Pace requests at this total rate per second")
    args = parser.parse_args()
    if (args.binary is None) == (args.endpoint is None):
        parser.error("provide the official binary or --endpoint")
    if args.endpoint is not None and not endpoint_is_local(args.endpoint):
        parser.error("--endpoint must name a local grpc:// or grpc+tls:// listener")
    if args.endpoint is None and any((args.database, args.user, args.password_file, args.ca_file)):
        parser.error("database, credentials and CA options require --endpoint")
    if args.endpoint is None and args.mode == "multi":
        parser.error("local process launch has no Multi mode: run a cell and pass its ingress as --endpoint")
    if (args.user is None) != (args.password_file is None):
        parser.error("provide --user and --password-file together")
    password = args.password_file.read_bytes().rstrip(b"\r\n") if args.password_file else None
    ca = args.ca_file.read_bytes() if args.ca_file else None
    certs_dir = args.certs_dir.resolve() if args.certs_dir is not None else None
    args.output.mkdir(parents=True, exist_ok=True)
    with (args.output / "results.jsonl").open("a") as results, tempfile.TemporaryDirectory(dir=args.output) as scratch:
        deployment = (contextlib.nullcontext(args.endpoint) if args.endpoint else native_deployment(
            args.binary.resolve(), pathlib.Path(scratch) / "data", args.output / "logs", certs_dir))
        with deployment as endpoint:
            connect = connector(endpoint, args.database, args.user, password, ca)
            for count in args.clients:
                trial = uuid.uuid4()
                table = f"public.v1_bench_{trial.hex}"
                client = connect()
                try:
                    require_transact(client, trial, table)
                finally:
                    client.close()
                row = dict(mode=args.mode, topology="existing" if args.endpoint else "local-process",
                           **measure(connect, trial, table, count, args.seconds, args.warmup, args.rate))
                print(json.dumps(row), flush=True)
                results.write(json.dumps(row) + "\n")


if __name__ == "__main__":
    main()

#!/usr/bin/env python3
"""Private, loopback-only clock authorities for local StreamJournal qualification."""

import argparse
from concurrent.futures import ThreadPoolExecutor
import fcntl
import hashlib
import json
import os
from pathlib import Path
import secrets
import socket
import stat
import struct
import subprocess
import tempfile
import threading
import time
import uuid


PURPOSE = "bijection.rtdb.durable-acceptance-clock.v4"
RECEIVER_DOMAIN = b"rtdb/native/receiver-clock/v1\0"
KEEPER_DOMAIN = b"logkeeper/stream/original-clock/v1\0"
QUORUM_DOMAIN = b"logkeeper/stream/quorum-clock/v1\0"
PUBLIC_KEY_PREFIX = bytes.fromhex("302a300506032b6570032100")
CLOCK_ERROR_NS = 1_000_000
STAGE_MARGIN_NS = 100_000_000
SITE_ID = "local-qualification"
SAMPLE_WORKERS = 16


def write_json(path, value):
    path.write_text(json.dumps(value, indent=2) + "\n")


def publish(path, text):
    with tempfile.NamedTemporaryFile(dir=path.parent, mode="w", delete=False) as pending:
        pending.write(text)
    os.replace(pending.name, path)


def keypair(openssl, path):
    subprocess.run([
        openssl, "genpkey", "-algorithm", "ED25519", "-outform", "DER", "-out", path,
    ], check=True)
    public = subprocess.check_output([
        openssl, "pkey", "-inform", "DER", "-in", path, "-pubout", "-outform", "DER",
    ])
    if len(public) != len(PUBLIC_KEY_PREFIX) + 32 or not public.startswith(PUBLIC_KEY_PREFIX):
        raise ValueError("Expected an OpenSSL Ed25519 public key")
    return public[len(PUBLIC_KEY_PREFIX):]


def signature(openssl, key, statement):
    with tempfile.NamedTemporaryFile(dir=key.parent) as challenge:
        challenge.write(statement)
        challenge.flush()
        result = subprocess.check_output([
            openssl, "pkeyutl", "-sign", "-rawin", "-inkey", key, "-keyform", "DER",
            "-in", challenge.name,
        ])
    if len(result) != 64:
        raise ValueError("Expected an Ed25519 signature")
    return result


def commission(openssl, output, source, deployment, lifetime):
    if not source.int or not deployment.int:
        raise ValueError("Receiver source and deployment IDs must both be nonzero")
    source, deployment = str(source), str(deployment)
    domain = str(uuid.uuid4())
    scope = secrets.token_hex(32)
    evidence = secrets.token_hex(32)
    expires = time.time_ns() + lifetime * 1_000_000_000
    statement = json.dumps({
        "purpose": PURPOSE, "deployment": deployment, "source": source,
        "cell": SITE_ID, "rtdbImage": SITE_ID, "serviceScope": scope,
        "maxStageToDurableLagNs": STAGE_MARGIN_NS, "maxJournalClockErrorNs": CLOCK_ERROR_NS,
        "expiresAtNs": expires, "evidenceSha256": evidence,
    }, separators=(",", ":"))
    certificate = json.dumps({
        "statement": statement, "signature": signature(openssl, output / "issuer.der", statement.encode()).hex(),
    }, separators=(",", ":"))
    settings = {
        "source": source, "domain": domain, "expires": expires, "evidence": evidence,
        "certificate": hashlib.sha256(certificate.encode()).hexdigest(),
    }
    publish(output / "clock-bindings" / f"{source}.json", json.dumps(settings))
    envelope = output / "keeper-receivers" / f"{source}.json"
    publish(envelope, certificate)
    site = {"domain": domain, "service_scope": scope, "certificate": certificate}
    publish(output / "writer-receivers" / f"{source}.json", json.dumps(site))
    return settings, site, envelope


def initialize(args, output):
    keepers = [json.loads(path.read_text()) for path in args.keeper]
    identities = [uuid.UUID(keeper["keeper"]) for keeper in keepers]
    if len(identities) != 3 or len(set(identities)) != 3 or not all(x.int for x in identities):
        raise ValueError("Provide three independently identified local keeper configurations")
    if any(not keeper["listen"].startswith("127.0.0.1:") for keeper in keepers):
        raise ValueError("Use IPv4 loopback keepers")
    if any("history" not in keeper or "timed_original" in keeper for keeper in keepers):
        raise ValueError("Use current Logkeeper configurations with signed history keys")
    output.mkdir(mode=0o700)
    for folder in ("clock-bindings", "keeper-receivers", "writer-receivers", "receiver-lineage"):
        (output / folder).mkdir()
    issuer_public = keypair(args.openssl, output / "issuer.der")
    receiver_public = keypair(args.openssl, output / "receiver.der")
    clock_public = keypair(args.openssl, output / "keeper-clock.der")
    transport = {"socket": str(output / "receiver.sock"), "verificationKey": receiver_public.hex(), "timeoutMillis": 1000}
    if args.fleet:
        profile = {"fundedReceiverClockFleet": {
            "installationDirectory": str(output / "writer-receivers"), "issuer": issuer_public.hex(),
            "purpose": PURPOSE, "cell": SITE_ID, "image": SITE_ID, "transport": transport,
        }}
        receivers = {"receiver_certificates_directory": str(output / "keeper-receivers")}
    else:
        deployment = args.deployment or uuid.uuid4()
        settings, site, envelope = commission(args.openssl, output, args.source, deployment, args.lifetime_seconds)
        single = output / "receiver-installation.json"
        write_json(single, {
            "deployment": str(deployment), "source": settings["source"], "placement_epoch": 1,
            "certificate": site["certificate"], "issuer": issuer_public.hex(), "image": SITE_ID,
            "cell": SITE_ID, "service_scope": site["service_scope"],
        })
        profile = {"fundedReceiverClock": {
            "installationFile": str(single), "domain": settings["domain"], "placementEpoch": 1,
            "purpose": PURPOSE, "transport": dict(transport, evidenceSha256=settings["evidence"]),
        }}
        receivers = {"receiver_certificate_file": str(envelope), "deployment": str(deployment),
                     "source": settings["source"], "service_scope": site["service_scope"]}
    write_json(output / "receiver-profile.yaml", profile)
    for slot, keeper in enumerate(keepers, start=1):
        signing_key = output / f"keeper-{slot}.der"
        keypair(args.openssl, signing_key)
        keeper["clock"] = {
            "signer_pkcs8_file": str(signing_key), "receiver_issuer_key": list(issuer_public),
            "cell": SITE_ID, "rtdb_image": SITE_ID, **receivers,
            "clock_socket": str(output / "keeper-clock.sock"), "clock_verification_key": list(clock_public),
            "clock_timeout_ms": 1000,
        }
        write_json(output / f"keeper-{slot}.json", keeper)
    write_json(output / "clock-config.json", {"fleet": args.fleet, "keepers": [str(identity) for identity in identities]})


def ordered_receiver_reading(root, source, sampled):
    directory_path = root / "receiver-lineage"
    lineage = directory_path / f"{source}.json"
    try:
        previous = json.loads(lineage.read_text())
    except FileNotFoundError:
        previous = {"sequence": 0, "sample_ns": 0}
    if sampled < previous["sample_ns"]:
        raise ValueError("Receiver clock regressed")
    next_sequence = previous["sequence"] + 1
    with tempfile.NamedTemporaryFile(dir=directory_path, delete=False, mode="w") as updated:
        json.dump({"sequence": next_sequence, "sample_ns": sampled}, updated)
        updated.flush()
        os.fsync(updated.fileno())
    os.replace(updated.name, lineage)
    directory = os.open(directory_path, os.O_RDONLY | os.O_DIRECTORY)
    try:
        os.fsync(directory)
    finally:
        os.close(directory)
    return struct.pack(">QQQQ", 1, next_sequence, sampled, CLOCK_ERROR_NS)


def receive(stream, size):
    message = bytearray()
    while len(message) < size:
        part = stream.recv(size - len(message))
        if not part:
            raise ValueError("Incomplete clock challenge")
        message.extend(part)
    return bytes(message)


def serve_socket(listener, root, openssl, key_name, read_request, reading):
    slots = threading.BoundedSemaphore(SAMPLE_WORKERS)

    def answer(connection):
        with connection:
            try:
                connection.settimeout(1)
                request = read_request(connection)
                sample = reading(request)
                connection.sendall(sample + signature(openssl, root / key_name, request + sample))
            except (OSError, ValueError, subprocess.SubprocessError):
                # Admission on either side needs a positive signed sample.
                pass
            finally:
                slots.release()

    with ThreadPoolExecutor(max_workers=SAMPLE_WORKERS) as workers:
        while True:
            connection, _ = listener.accept()
            if slots.acquire(blocking=False):
                workers.submit(answer, connection)
            else:
                connection.close()


def keeper_request(connection):
    domain = bytearray()
    while len(domain) < max(len(KEEPER_DOMAIN), len(QUORUM_DOMAIN)):
        domain.extend(receive(connection, 1))
        if domain == KEEPER_DOMAIN:
            return bytes(domain) + receive(connection, 16 + 104 + 32 + 32)
        if domain == QUORUM_DOMAIN:
            return bytes(domain) + receive(connection, 16 + 16 + 32 + 32 + 32)
    raise ValueError("Unknown keeper clock challenge")


def serve(args, root):
    settings = json.loads((root / "clock-config.json").read_text())
    valid_keepers = {uuid.UUID(identity).bytes for identity in settings["keepers"]}
    receiver_prefix = RECEIVER_DOMAIN + PURPOSE.encode() + b"\0"
    lanes = [threading.Lock() for _ in range(64)]

    def binding(source_bytes):
        source = uuid.UUID(bytes=source_bytes)
        return source, json.loads((root / "clock-bindings" / f"{source}.json").read_text())

    def receiver_reading(request):
        if not request.startswith(receiver_prefix):
            raise ValueError("Unknown receiver challenge")
        body = request[len(receiver_prefix):]
        source, receiver = binding(body[:16])
        expected = uuid.UUID(receiver["domain"]).bytes + bytes.fromhex(receiver["certificate"] + receiver["evidence"])
        with lanes[source.int % len(lanes)]:
            sampled = time.time_ns()
            if body[16:-32] != expected or sampled + CLOCK_ERROR_NS >= receiver["expires"]:
                raise ValueError("Receiver challenge has another binding")
            return ordered_receiver_reading(root, source, sampled)

    def keeper_reading(request):
        if request.startswith(KEEPER_DOMAIN):
            body = request[len(KEEPER_DOMAIN):]
            original = body[16:120]
            _, receiver = binding(original[:16])
            if original[72:] != bytes.fromhex(receiver["certificate"]):
                raise ValueError("Original has another receiver certificate")
            cutoff = struct.unpack(">q", original[64:72])[0]
        else:
            body = request[len(QUORUM_DOMAIN):]
            _, receiver = binding(body[16:32])
            cutoff = None
        sampled = time.time_ns()
        upper = sampled + CLOCK_ERROR_NS
        if (body[:16] not in valid_keepers or body[-64:-32] != bytes.fromhex(receiver["evidence"])
                or upper >= receiver["expires"] or cutoff is not None and (upper + 999) // 1000 >= cutoff):
            raise ValueError("Keeper challenge has another binding or a closed cutoff")
        return struct.pack(">QQ", sampled, CLOCK_ERROR_NS)

    with (root / "authority.lock").open("a") as lock:
        fcntl.flock(lock, fcntl.LOCK_EX | fcntl.LOCK_NB)
        sockets = []
        for name, key, read_request, reading in [
            ("receiver.sock", "receiver.der", lambda stream: receive(stream, len(receiver_prefix) + 128), receiver_reading),
            ("keeper-clock.sock", "keeper-clock.der", keeper_request, keeper_reading),
        ]:
            path = root / name
            if path.is_socket():
                path.unlink()
            listener = socket.socket(socket.AF_UNIX)
            listener.bind(str(path))
            path.chmod(0o600)
            listener.listen(SAMPLE_WORKERS)
            sockets.append((listener, key, read_request, reading))
        receiver, keeper = sockets
        threading.Thread(target=serve_socket, args=(keeper[0], root, args.openssl, *keeper[1:]), daemon=True).start()
        print(root / "receiver-profile.yaml", flush=True)
        serve_socket(receiver[0], root, args.openssl, *receiver[1:])


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--openssl", default="openssl", help="OpenSSL 3 executable")
    modes = parser.add_subparsers(dest="mode", required=True)
    init = modes.add_parser("initialize")
    init.add_argument("directory", type=Path)
    shape = init.add_mutually_exclusive_group(required=True)
    shape.add_argument("--source", type=uuid.UUID)
    shape.add_argument("--fleet", action="store_true")
    init.add_argument("--deployment", type=uuid.UUID)
    init.add_argument("--keeper", type=Path, action="append", required=True)
    init.add_argument("--lifetime-seconds", type=int, choices=range(60, 7201), metavar="60..7200", default=3600)
    enroll = modes.add_parser("commission")
    enroll.add_argument("directory", type=Path)
    enroll.add_argument("--source", type=uuid.UUID, required=True)
    enroll.add_argument("--deployment", type=uuid.UUID, required=True)
    enroll.add_argument("--lifetime-seconds", type=int, choices=range(60, 7201), metavar="60..7200", default=3600)
    modes.add_parser("serve").add_argument("directory", type=Path)
    args = parser.parse_args()
    os.umask(0o077)
    root = args.directory.absolute()
    if args.mode == "initialize":
        if args.fleet and args.deployment:
            parser.error("--deployment is for single-source initialization")
        initialize(args, root)
    else:
        if not stat.S_ISDIR(root.lstat().st_mode) or stat.S_IMODE(root.lstat().st_mode) != 0o700:
            raise ValueError("Expected the private qualification custody directory")
        if args.mode == "commission":
            settings = json.loads((root / "clock-config.json").read_text())
            if not settings["fleet"]:
                raise ValueError("Commission requires a fleet clock mount")
            site, _, _ = commission(args.openssl, root, args.source, args.deployment, args.lifetime_seconds)
            print(json.dumps(site))
        else:
            serve(args, root)


if __name__ == "__main__":
    main()

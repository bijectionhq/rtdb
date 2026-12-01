import hashlib
import json
import shutil
import socket
import struct
import subprocess
import sys
import tempfile
import time
import unittest
import uuid
from pathlib import Path

from v1_timed_original_fixture import KEEPER_DOMAIN, PURPOSE, QUORUM_DOMAIN, RECEIVER_DOMAIN, receive, signature


FIXTURE = Path(__file__).with_name("v1_timed_original_fixture.py")


@unittest.skipUnless(shutil.which("openssl"), "requires OpenSSL 3")
class ClockFixtureTests(unittest.TestCase):
    def test_running_fleet_samples_only_the_commissioned_source_and_cutoff(self):
        with tempfile.TemporaryDirectory() as temporary:
            root = Path(temporary)
            output = root / "clock"
            keeper_args = []
            keepers = [uuid.uuid4() for _ in range(3)]
            for index, identity in enumerate(keepers):
                configuration = root / f"keeper-{index}.json"
                configuration.write_text(json.dumps({
                    "keeper": str(identity), "listen": "127.0.0.1:0", "history": {"keys": []},
                }))
                keeper_args.extend(["--keeper", str(configuration)])
            base = [sys.executable, str(FIXTURE)]
            subprocess.run([*base, "initialize", str(output), "--fleet", *keeper_args], check=True)
            generated = json.loads((output / "keeper-1.json").read_text())
            self.assertEqual(generated["clock"]["receiver_certificates_directory"], str(output / "keeper-receivers"))
            daemon = subprocess.Popen([*base, "serve", str(output)], stdout=subprocess.DEVNULL)
            try:
                ready = time.monotonic() + 5.0
                while not (output / "keeper-clock.sock").is_socket():
                    if daemon.poll() is not None or time.monotonic() >= ready:
                        self.fail("Clock fixture never started")
                    time.sleep(0.01)
                previous_evidence = None
                for _ in range(2):
                    source, deployment = uuid.uuid4(), uuid.uuid4()
                    result = subprocess.check_output([
                        *base, "commission", str(output), "--source", str(source), "--deployment", str(deployment),
                    ])
                    site = json.loads(result)
                    certificate = (output / "keeper-receivers" / f"{source}.json").read_bytes()
                    self.assertEqual(site["certificate"], hashlib.sha256(certificate).hexdigest())
                    domain = uuid.UUID(site["domain"]).bytes
                    digest, evidence = bytes.fromhex(site["certificate"]), bytes.fromhex(site["evidence"])
                    receiver = RECEIVER_DOMAIN + PURPOSE.encode() + b"\0" + source.bytes + domain + digest + evidence
                    sample = self.exchange(output, "receiver", receiver + bytes(32), 32)
                    self.assertEqual(struct.unpack(">QQQQ", sample)[:2], (1, 1))
                    query = QUORUM_DOMAIN + keepers[0].bytes + source.bytes + bytes(32)
                    self.exchange(output, "keeper-clock", query + evidence + bytes(32), 16)
                    if previous_evidence is not None:
                        self.assert_refused(output / "keeper-clock.sock", query + previous_evidence + bytes(32))
                    previous_evidence = evidence
                    original = KEEPER_DOMAIN + keepers[0].bytes + source.bytes + bytes(48)
                    tail = digest + evidence + bytes(32)
                    self.exchange(output, "keeper-clock", original + struct.pack(">q", site["expires"] // 1000 - 2000) + tail, 16)
                    self.assert_refused(output / "keeper-clock.sock", original + struct.pack(">q", 1) + tail)
            finally:
                daemon.terminate()
                daemon.wait(timeout=5)

    def exchange(self, output, authority, request, size):
        with socket.socket(socket.AF_UNIX) as connection:
            connection.settimeout(5)
            connection.connect(str(output / f"{authority}.sock"))
            connection.sendall(request)
            reply = receive(connection, size + 64)
        sample, proof = reply[:size], reply[size:]
        self.assertEqual(proof, signature("openssl", output / f"{authority}.der", request + sample))
        return sample

    def assert_refused(self, path, request):
        with socket.socket(socket.AF_UNIX) as connection:
            connection.settimeout(5)
            connection.connect(str(path))
            connection.sendall(request)
            self.assertEqual(connection.recv(1), b"")

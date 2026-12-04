# W11 draft4-pinned-refusal-compatibility

- SHA: `ad3687db63a64ed12f86c3bb757bdfd6b19f4935`
- Host: `sachas-mini-2.home`
- Range: `HEAD..HEAD`
- Worktree changes: none
- free_disk_gib: 36.3
- `BIJECTION_LOCAL_EXECUTION=owner-authorized python3 -c 'from pathlib import Path
from subprocess import check_output
from tempfile import TemporaryDirectory

proto = "rtdb.adapter.v1.proto"
message = "rtdb.adapter.v1.Refusal"
home = Path.home()
protoc = next((home / ".cargo/registry/src").glob("*/protoc-bin-vendored-macos-aarch_64-3.3.0/bin/protoc"))
rt = check_output(["git", "show", f"HEAD:rust/proto/{proto}"])
bij = check_output(["git", "-C", str(home / "code/bijection"), "show", f"c48372b71e2:crates/rtdb/vendor/rtdb/{proto}"])
with TemporaryDirectory(prefix="rtdb-w11-draft4-compatibility-") as work:
    root = Path(work)
    current = root / "current"
    pinned = root / "pinned"
    for directory, schema in [(current, rt), (pinned, bij)]:
        directory.mkdir()
        (directory / proto).write_bytes(schema)
    for payload, current_name, pinned_name in [
        (b"not_writer {}", b"not_writer", b"not_holder"),
        (b"hold_conflict {}", b"hold_conflict", b"37"),
        (b'"'"'name_taken { name: "existing" }'"'"', b"name_taken", b"38"),
    ]:
        wire = check_output([str(protoc), f"--encode={message}", f"--proto_path={current}", proto], input=payload)
        decoded = []
        for directory in [current, pinned]:
            decoded.append(check_output([str(protoc), f"--decode={message}", f"--proto_path={directory}", proto], input=wire))
        for output, name in zip(decoded, [current_name, pinned_name]):
            if output.split(maxsplit=1)[0].rstrip(b":") != name:
                raise RuntimeError(output)
        print(f"{current_name.decode()} -> {pinned_name.decode()} in the pinned schema")'` (.): exit 0

Result: PASS

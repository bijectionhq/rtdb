#!/usr/bin/env python3
import argparse
import re
import sys
from pathlib import Path


PROTO_TOKEN = re.compile(
    r"""(?P<comment>//[^\n]*|/\*[\s\S]*?\*/)|"(?:\\.|[^"\\])*"|'(?:\\.|[^'\\])*'|\w+|\S"""
)


def deprecated_lines(source):
    tokens = [match for match in PROTO_TOKEN.finditer(source) if match.lastgroup != "comment"]
    for name, equals, value in zip(tokens, tokens[1:], tokens[2:]):
        if (name[0], equals[0], value[0]) == ("deprecated", "=", "true"):
            yield source.count("\n", 0, name.start()) + 1


def self_test():
    deprecated = """message Record {
  string value = 1 [deprecated = true];
  option deprecated /* reason */
    = // setting
    true;
}"""
    assert list(deprecated_lines(deprecated)) == [2, 3]

    allowed = """// deprecated = true
/* deprecated = true */
option (description) = "deprecated = true";
option (description) = 'deprecated = true';
option deprecated = false;
option (is_deprecated) = true;
message Record { reserved "deprecated"; }
"""
    assert list(deprecated_lines(allowed)) == []


def main():
    parser = argparse.ArgumentParser(description="Reject deprecated protobuf options under rust/proto.")
    parser.add_argument("--self-test", action="store_true")
    if parser.parse_args().self_test:
        self_test()
        return 0

    repo = Path(__file__).resolve().parents[1]
    failed = False
    for path in sorted((repo / "rust/proto").rglob("*.proto")):
        for line in deprecated_lines(path.read_text(encoding="utf-8")):
            print(f"{path.relative_to(repo)}:{line}: deprecated = true is forbidden", file=sys.stderr)
            failed = True
    return int(failed)


if __name__ == "__main__":
    sys.exit(main())

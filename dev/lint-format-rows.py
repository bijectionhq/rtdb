#!/usr/bin/env python3
"""Refuses a FORMAT collision: two lanes that each bump FORMAT_VERSION to the same next number
merge without a textual conflict. The cutover table in dev/doc/bounded-writer-cutover.md must
give every format from FIRST_FORMAT_VERSION a single row, and FORMAT_VERSION must be its last row."""
import re
import sys
from pathlib import Path

root = Path(__file__).resolve().parent.parent
floor = (root / "rust/crates/format/src/format_floor.rs").read_text()
current = int(re.search(r"pub const FORMAT_VERSION: u32 = (\d+);", floor).group(1))
first = int(re.search(r"const FIRST_FORMAT_VERSION: u32 = (\d+);", floor).group(1))
rows = {}
errors = []
doc = root / "dev/doc/bounded-writer-cutover.md"
for number, line in enumerate(doc.read_text().splitlines(), 1):
    match = re.match(r"\| (\d+) \|", line)
    if not match or int(match.group(1)) < first:
        continue
    version = int(match.group(1))
    if version in rows:
        errors.append(f"{doc}:{number}: format {version} has a second cutover row (first at line {rows[version]})")
    rows.setdefault(version, number)
if rows and max(rows) != current:
    errors.append(f"FORMAT_VERSION is {current} but the last cutover row is {max(rows)}")
for error in errors:
    print(error)
sys.exit(1 if errors else 0)

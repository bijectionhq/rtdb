# W2 protobuf-wire-port-inventory-scoped

- SHA: `210aca7b98582ed50fa9cb8bc3cfe07734b2c834`
- Host: `sachas-mini.home`
- Range: `HEAD..HEAD`
- Worktree changes: none
- free_disk_gib: 47.9
- `BIJECTION_LOCAL_EXECUTION=owner-authorized python3 -c 'import sys; sys.path.insert(0, "verification/rtdb"); from check_inventory import ROOT, area_inputs, inventory, manifests; area = "protobuf_wire_port"; rows = inventory(); expected = {(str(path.relative_to(ROOT)), area) for path in area_inputs(manifests()[area])}; expected |= {(path, "-") for path, _ in expected if path.startswith("verification/verus/")}; assert all(rows.get(key, {}).get("owner") == "r-w2-replication" and rows[key]["state"] == "active" for key in expected), expected; print(f"{len(expected)} Protobuf port inventory rows covered")'` (.): exit 0

Result: PASS

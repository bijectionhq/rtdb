"""Workload inputs and memory budget constants for paired RTDB budget benchmarks."""

import datetime as dt
import json
import random
from pathlib import Path

BENCHMARK_PASSWORD = "rtdb-budget-fixture"


ENGINE_BYTES = 512 << 20
QUERY_BYTES = (ENGINE_BYTES // 2) * 9 // 10
NATIVE_CACHE_BYTES = ENGINE_BYTES - QUERY_BYTES
BATCH_ROWS = 1000
WARMUPS = 1
SAMPLES = 3
REGIONS = ("eu-west", "eu-north", "us-east", "us-west", "apac", "latam", "mena", "africa")
ACCOUNT_COLUMNS = ("_id", "cust", "region", "balance", "status", "name", "ts", "_valid_from")
SMALL_SQL = (
    "INSERT INTO small (_id, label) SELECT x AS _id, 'L' || CAST(x % 10 AS VARCHAR) AS label "
    "FROM generate_series(0, 99) AS g(x)"
)
REGIONS_SQL = "INSERT INTO regions (_id, rzone) VALUES " + ", ".join(
    f"('{region}', '{region.split('-')[0]}')" for region in REGIONS
)
CASES = (
    {"id": "E2", "scale": 100_000, "input_rows": 10_000_000, "timeout": 300,
     "sql": "SELECT a._id, a.name || b.label AS nn FROM acc100000 a JOIN small b ON true ORDER BY nn DESC LIMIT 5",
     "rows": [[99999, "name-0099999-abL9"] for _ in range(5)], "oids": [20, 25]},
    {"id": "E3", "scale": 100_000, "input_rows": 10_000_000, "timeout": 300,
     "sql": "SELECT COUNT(*) FROM (SELECT a.name || b.label AS nn FROM acc100000 a JOIN small b ON true ORDER BY nn DESC OFFSET 10) x",
     "rows": [[9_999_990]], "oids": [20]},
    {"id": "E1", "scale": 100_000, "input_rows": 10_000_000, "timeout": 300,
     "sql": "SELECT a.name || b.label AS k, COUNT(*) FROM acc100000 a JOIN small b ON true "
            "GROUP BY a.name || b.label ORDER BY 2 DESC, 1 LIMIT 5",
     "rows": [[f"name-0000000-éßL{label}", 10] for label in range(5)], "oids": [25, 20]},
    {"id": "E4", "scale": 100_000, "input_rows": 10_000_000, "timeout": 300,
     "sql": "SELECT COUNT(*) FROM (SELECT DISTINCT a.name, b.label FROM acc100000 a JOIN small b ON true) x",
     "rows": [[1_000_000]], "oids": [20]},
    *({"id": f"L12@{scale}", "scale": scale, "input_rows": scale, "timeout": 120,
       "sql": f"SELECT COUNT(*) FROM (SELECT _id, ROW_NUMBER() OVER (PARTITION BY region ORDER BY balance) "
              f"rn FROM acc{scale}) x WHERE rn <= 10",
       "rows": [[80]], "oids": [20]} for scale in (10_000, 100_000)),
)
COHORTS = (
    (100_000, CASES[:4]),
    (10_000, CASES[4:5]),
    (100_000, CASES[5:]),
)


def dataset(scale):
    rng = random.Random(42)
    epoch = dt.datetime(2020, 1, 1, tzinfo=dt.timezone.utc)
    customer_count = max(100, scale // 100)
    customers = [(i, f"customer-{i}", ("bronze", "silver", "gold", "platinum")[i % 4])
                 for i in range(customer_count)]
    accounts = [
        (i, rng.randrange(customer_count), REGIONS[i % 8], round(rng.uniform(0, 10000), 2),
         ("open", "closed", "frozen")[i % 3], f"name-{i:07d}-{'éß' if i % 7 == 0 else 'ab'}",
         epoch + dt.timedelta(minutes=i * 7), epoch + dt.timedelta(days=i % 730))
        for i in range(scale)
    ]
    return customers, accounts


def server_configuration(
    root=None,
    *,
    certs_dir=None,
    pgwire_port=35432,
    grpc_port=33000,
    memory_limit_bytes=ENGINE_BYTES,
):
    base = Path(root).resolve() if root is not None else Path("/var/lib/rtdb")
    certs = Path(certs_dir).resolve() if certs_dir is not None else base / "certs"
    authn = f"!SingleRootUser {{password: {json.dumps(BENCHMARK_PASSWORD)}}}"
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
        f"      memoryLimitBytes: {memory_limit_bytes}\n"
        "      local:\n"
        f"        pgwire: '127.0.0.1:{pgwire_port}'\n"
        f"        grpc: '127.0.0.1:{grpc_port}'\n"
        "      engine:\n"
        f"        authn: {authn}\n"
        "        defaultTz: UTC\n"
        f"        memoryCache: {{maxSizeBytes: {NATIVE_CACHE_BYTES}}}\n"
    )

"""Static shard area dependencies, including test modules and crate-root re-exports."""

from collections import Counter
import csv
from pathlib import Path
import re

import cg
import modgraph

SHARD = "rtdb-shard"
SOURCE = Path("rust/crates/shard/src")
PATH_MAP = SOURCE.parent / "AREAS.tsv"
ALLOW = Path("verification/rtdb/shard-areas.allow")
AREAS = frozenset({"placement", "owner", "multi"})

# Types named by N > 1 protocol artifacts, including the names exposed by the facade.
MULTI_TYPES = """
Coordinator PlacedHome Armed Reach XactLedger XactEnd Owed Predicted ScopedLanded
MarkLedger Attached OwnStreams Lease IssuedLedger ReadLeases CursorHolds Standing
Registry Takeover Void Restoring Declared FlushMail ScopeMail StagingMail StagingWork
FloorMail ScopedOwed Reservations CoordinationPort ShardPort XactAsk ScopedAsk
Registration ReadLeaseGrant MarkVector Marks MarkEvidence CutCertificate CertifiedRounds
ReadLease HomeRegistration ShardStorageView CurrentIncarnation Handoff Merged FailedOver
StreamTail MovedPlaces PartialHandoff DeadlineSlots HandedExpiries ReadTail RemoteMerged Seat
ShardDatabases OwnStorage OwnLogPort MemoryShardDatabases LogShardDatabases OwnDbCore
HomeSide LocalHome HomeEndpoint RemoteShardPort CallKey Owing Report BatchGranted SubmitAnswer
Resending DropReplies LossyHome ParticipantHead Adoption ParticipantHeads HomeView DatabaseHeads
RemotePeers StreamRead FollowerMerge MergeCore Assigned Plan ShardHandle RunningShard SeatScopeJobs
SeatScope SeatedFactory SeatedCore SeatedHost Reconciled ShardNode SeatCandidates SeatIntents Seating
ShardServing FrontLease FailoverDriver Intervals SeatSource Sharded ShardedCore PlacementPolicy
ProposedSplit ScopeRun WriterShards GuardKeys RestoreContext RestoredShards OwnerLoss Survivor
CarriedHold HomeLossPlan OwnerPartials CrossWork FileScan FirstSplitFiles FirstSplitScan HomeFiles
AppendFolds ScopeDues PurgeReceipts ScopeJobs JobsReport HeldBlock DueTarget OwedScope ScopeJobDue
BirthDeadlineSources BirthDeadlines DeadlineListing Recarry RowRestore DueInventoryPage
""".split()
TYPE = re.compile(r"\b(?:" + "|".join(MULTI_TYPES) + r")\b")


def module_path(relative):
    parts = relative.with_suffix("").parts
    return parts[:-1] if parts[-1] in ("lib", "mod") else parts


def find_references(root, files):
    # Only the shard library is needed for an intra-crate check.
    package = {
        "name": SHARD,
        "manifest_path": str(root / SOURCE.parent / "Cargo.toml"),
        "targets": [{"name": "rtdb_shard", "kind": ["lib"], "src_path": str(root / SOURCE / "lib.rs")}],
        "dependencies": [],
    }
    crate = cg.Crate(package, str(root))
    for file in files:
        path = str(file)
        if path not in crate.files:
            crate.files[path] = cg.SourceFile(path, cg.PROD, ())
        crate.lib_files.add(path)
    model = modgraph.Model(loaded=(str(root), {SHARD: crate}), include_tests=True)

    # During the moves, check the original file under the same allowance as its
    # primary destination. Once all moves land, the physical directory suffices.
    planned = {}
    if (root / PATH_MAP).is_file():
        with (root / PATH_MAP).open() as mapping:
            for row in csv.DictReader(mapping, delimiter="\t"):
                old, new = Path(row["old_path"]), Path(row["new_path"])
                if old.suffix == ".rs":
                    planned.setdefault(module_path(old.relative_to(SOURCE)), module_path(new.relative_to(SOURCE)))

    def area(module):
        if module and module[0] in AREAS:
            return module[0]
        dest = planned.get(module, ())
        return dest[0] if dest and dest[0] in AREAS else None

    edges = Counter()
    for _, module, crate_name, target, name in model.references():
        if crate_name != SHARD:
            continue
        origin, destination = area(module), area(target)
        if origin in ("owner", "placement") and (destination == "multi" or (origin, destination) == ("placement", "owner")):
            edges[module, name] += 1

    types = Counter()
    for path, (_, module) in model.file_mod.items():
        origin = area(module)
        if origin not in ("owner", "placement"):
            continue
        source = crate.files[path].code
        # A separately imported external type with the same spelling is checked
        # by its resolved path above. It is not a shard protocol type.
        external = {
            name
            for use in modgraph.USE.finditer(source)
            for path, name in modgraph.expand(use[2])
            if path.startswith(("rtdb_", "logkeeper_", "std::"))
        }
        for match in TYPE.finditer(source):
            name = match[0]
            if name not in external:
                types[module, name] += 1
        for match in re.finditer(r"\bcrate\s*::\s*(multi|owner)\b", source):
            target = match[1]
            if target == "multi" or origin == "placement":
                types[module, target] += 1

    references = Counter()
    for (module, name), count in (edges | types).items():
        destination = planned.get(module, module)
        path = Path(*destination).with_suffix(".rs").as_posix()
        references[path, name] += count
    return references


def failures(root, files):
    allowed = Counter()
    if (root / ALLOW).is_file():
        with (root / ALLOW).open() as allowance:
            for path, name, count in csv.reader(allowance, delimiter="\t"):
                allowed[path, name] = int(count)
    observed = find_references(root, files)
    for (path, name), count in sorted((observed - allowed).items()):
        yield f"{SOURCE / path}: shard-areas: forbidden {name} ({count} new references)"
    for (path, name), count in sorted((allowed - observed).items()):
        yield f"{SOURCE / path}: shard-areas: remove {count} unused allowances for {name}"

----------------------- MODULE WriterReclaimCompaction -----------------------
\* One database whose writer appends while merges replace its files and a collector removes what nothing reads,
\* across crashes and takeovers.
\*
\* What ships: the lifetimes of files at a publication (catalog/src/publish.rs, Lean RTDB.Reclaim.Compaction), the floor
\* that holds keep low (writer-retention/src/retention/floor_step.rs), and the ledger that grants a removal only against
\* the version, head and epoch that its reading saw (Lean RTDB.Reclaim.Step and RTDB.Reclaim.Concurrency).
\*
\* An append is atomic here. What a caller is told when its answer is lost is Handover's subject.
\* A merge keeps every row: dropping versions behind the horizon, and erasure, are outside this model.
\* A granted name counts as gone at once, since its bytes can go at any time after the grant.
EXTENDS Naturals, FiniteSets

CONSTANTS MaxPos, MaxName, MaxEpoch, Readers, Defect

ASSUME /\ {MaxPos, MaxName, MaxEpoch} \subseteq Nat \ {0}
       /\ IsFiniteSet(Readers)
       /\ Defect \in {"none", "unfenced-log", "stale-scan", "closed-inputs", "forgets-root", "trim-forgets-readers"}

\* seat: the epoch whose appends the log takes. ledger: the epoch whose edits the reclaim ledger takes.
\* down: the sessions that crashed. A session is named by its epoch and never comes back under it.
VARIABLES seat, ledger, down
\* head: the last position of the log. rows: the positions that hold a row; every other one holds a publication.
\* trim: the log keeps the positions after it. root: the cut of the checkpoint that a restart opens.
VARIABLES head, rows, trim, root
\* phase, producer, inputs, holds: what each object name is, which session made it, which files it replaces, and its rows.
\* admitted, removed: the positions that open and close the lifetime of a file, 0 for none.
VARIABLES phase, producer, inputs, holds, admitted, removed
\* floor: the lowest cut that a reader may still ask for. granted: the names whose removal is permitted.
\* scan: the floor that a collector computed from a reading of the ledger that is still exact, or NoScan.
VARIABLES floor, granted, scan
\* reading, cut, spent: the readers that hold a cut, which one, and the reader ids that are used up.
VARIABLES reading, cut, spent

sessions == <<seat, ledger, down>>
log == <<head, rows, trim>>
files == <<phase, producer, inputs, holds, admitted, removed>>
readers == <<reading, cut, spent>>
vars == <<sessions, log, root, files, floor, granted, scan, readers>>

Names == 1..MaxName
Epochs == 1..MaxEpoch
Cuts == 0..MaxPos
NoScan == MaxPos + 1

TypeOK ==
  /\ seat \in Epochs /\ ledger \in 1..seat /\ down \subseteq 1..seat
  /\ head \in Cuts /\ rows \subseteq 1..head /\ trim \in 0..head /\ root \in 0..head
  /\ phase \in [Names -> {"unborn", "staged", "admitted", "dropped"}]
  /\ producer \in [Names -> 0..MaxEpoch]
  /\ inputs \in [Names -> SUBSET Names]
  /\ holds \in [Names -> SUBSET (1..MaxPos)]
  /\ admitted \in [Names -> Cuts] /\ removed \in [Names -> Cuts]
  /\ floor \in 0..head /\ granted \subseteq Names /\ scan \in 0..NoScan
  /\ reading \subseteq Readers /\ spent \subseteq Readers /\ cut \in [Readers -> Cuts]

-----------------------------------------------------------------------------
Born == {n \in Names : phase[n] # "unborn"}

\* The files of the catalog at a cut. The position that closes a lifetime is not part of it.
FilesAt(c) == {n \in Names : admitted[n] \in 1..c /\ (removed[n] = 0 \/ c < removed[n])}
RowsIn(names) == UNION {holds[n] : n \in names}
HeldAt(c) == RowsIn(FilesAt(c))
RowsAt(c) == {p \in rows : p <= c}

\* An upload is protected while the session that made it is the installed one. What the root names is protected even below
\* the floor.
Uploading == {n \in Names : phase[n] = "staged" /\ producer[n] = ledger}
Needed(f) ==
  Uploading \cup (UNION {FilesAt(c) : c \in f..head})
    \cup (IF Defect = "forgets-root" THEN {} ELSE FilesAt(root))
Garbage(f) == (Born \ granted) \ Needed(f)

Collects == ledger \notin down

\* A session appends only after its epoch is installed in the ledger, and the log takes it only while it has the seat.
Appends(e) ==
  /\ e \notin down /\ e <= ledger /\ head < MaxPos
  /\ seat = e \/ Defect = "unfenced-log"

\* A publication is refused when an input is no longer live, or when another flush already stored its rows.
Fits(n) ==
  /\ inputs[n] \subseteq FilesAt(head) \/ Defect = "closed-inputs"
  /\ holds[n] \cap (HeldAt(head) \ RowsIn(inputs[n])) = {}

\* Every change of the log's head or of the ledger moves the version that a collector's grant is compared with.
Invalidates == scan' = IF Defect = "stale-scan" THEN scan ELSE NoScan

-----------------------------------------------------------------------------
Init ==
  /\ seat = 1 /\ ledger = 1 /\ down = {}
  /\ head = 0 /\ rows = {} /\ trim = 0 /\ root = 0
  /\ phase = [n \in Names |-> "unborn"]
  /\ producer = [n \in Names |-> 0]
  /\ inputs = [n \in Names |-> {}]
  /\ holds = [n \in Names |-> {}]
  /\ admitted = [n \in Names |-> 0]
  /\ removed = [n \in Names |-> 0]
  /\ floor = 0 /\ granted = {} /\ scan = NoScan
  /\ reading = {} /\ spent = {} /\ cut = [r \in Readers |-> 0]

AppendRow ==
  /\ \E e \in 1..seat : Appends(e)
  /\ head' = head + 1
  /\ rows' = rows \cup {head + 1}
  /\ Invalidates
  /\ UNCHANGED <<sessions, trim, root, files, floor, granted, readers>>

\* Names are taken in order, because which one a file gets makes no difference.
Stage(from, kept) ==
  LET n == Cardinality(Born) + 1 IN
  /\ Collects
  /\ n \in Names
  /\ phase' = [phase EXCEPT ![n] = "staged"]
  /\ producer' = [producer EXCEPT ![n] = ledger]
  /\ inputs' = [inputs EXCEPT ![n] = from]
  /\ holds' = [holds EXCEPT ![n] = kept]
  /\ Invalidates
  /\ UNCHANGED <<sessions, log, root, admitted, removed, floor, granted, readers>>

StageFlush ==
  LET kept == rows \ HeldAt(head) IN
  /\ kept # {}
  /\ Stage({}, kept)

StageMerge ==
  \E from \in SUBSET FilesAt(head) :
    /\ from # {}
    /\ Stage(from, RowsIn(from))

Publish(n) ==
  /\ phase[n] = "staged"
  /\ Appends(producer[n])
  /\ Fits(n)
  /\ head' = head + 1
  /\ phase' = [phase EXCEPT ![n] = "admitted"]
  /\ admitted' = [admitted EXCEPT ![n] = head + 1]
  /\ removed' = [m \in Names |-> IF m \in inputs[n] /\ removed[m] = 0 THEN head + 1 ELSE removed[m]]
  /\ Invalidates
  /\ UNCHANGED <<sessions, rows, trim, root, producer, inputs, holds, floor, granted, readers>>

\* The session gives up an output that can no longer be published.
Abandon(n) ==
  /\ Collects
  /\ n \in Uploading
  /\ ~Fits(n)
  /\ phase' = [phase EXCEPT ![n] = "dropped"]
  /\ Invalidates
  /\ UNCHANGED <<sessions, log, root, producer, inputs, holds, admitted, removed, floor, granted, readers>>

\* A checkpoint stands at a cut that readers may still ask for and whose rows are all in files.
PublishRoot ==
  /\ Collects
  /\ \E c \in floor..head :
       /\ root < c
       /\ RowsAt(c) \subseteq HeldAt(c)
       /\ root' = c
  /\ Invalidates
  /\ UNCHANGED <<sessions, log, files, floor, granted, readers>>

\* A restart replays from the root, and a reader at the floor still needs each row that no file held at its cut.
Trimmable(t) == RowsAt(t) \subseteq HeldAt(floor) \/ Defect = "trim-forgets-readers"

TrimLog ==
  /\ Collects
  /\ \E t \in (trim + 1)..root :
       /\ Trimmable(t)
       /\ \A later \in (t + 1)..root : ~Trimmable(later)
       /\ trim' = t
  /\ Invalidates
  /\ UNCHANGED <<sessions, head, rows, root, files, floor, granted, readers>>

Scan ==
  /\ Collects
  /\ scan = NoScan
  /\ \E f \in floor..head :
       /\ \A r \in reading : f <= cut[r]
       /\ floor < f \/ Garbage(f) # {}
       /\ scan' = f
  /\ UNCHANGED <<sessions, log, root, files, floor, granted, readers>>

Grant ==
  /\ Collects
  /\ scan # NoScan
  /\ floor' = scan
  /\ granted' = granted \cup Garbage(scan)
  /\ scan' = NoScan
  /\ UNCHANGED <<sessions, log, root, files, readers>>

\* A reader needs no epoch. Its id is used once.
Retain(r) ==
  /\ r \notin reading \cup spent
  /\ \E c \in floor..head : cut' = [cut EXCEPT ![r] = c]
  /\ reading' = reading \cup {r}
  /\ Invalidates
  /\ UNCHANGED <<sessions, log, root, files, floor, granted, spent>>

Release(r) ==
  /\ r \in reading
  /\ reading' = reading \ {r}
  /\ spent' = spent \cup {r}
  /\ cut' = [cut EXCEPT ![r] = 0]
  /\ Invalidates
  /\ UNCHANGED <<sessions, log, root, files, floor, granted>>

Crash(e) ==
  /\ e \notin down
  /\ down' = down \cup {e}
  /\ scan' = IF e = ledger THEN NoScan ELSE scan
  /\ UNCHANGED <<seat, ledger, log, root, files, floor, granted, readers>>

\* The next writer fences the log first, whether the old one crashed or only looks dead. Until the next one installs its
\* epoch, the old one can still edit the ledger.
TakeOver ==
  /\ seat < MaxEpoch
  /\ seat' = seat + 1
  /\ UNCHANGED <<ledger, down, log, root, files, floor, granted, scan, readers>>

Install ==
  /\ ledger < seat
  /\ seat \notin down
  /\ ledger' = seat
  /\ Invalidates
  /\ UNCHANGED <<seat, down, log, root, files, floor, granted, readers>>

Next ==
  \/ AppendRow \/ StageFlush \/ StageMerge
  \/ \E n \in Names : Publish(n) \/ Abandon(n)
  \/ PublishRoot \/ TrimLog \/ Scan \/ Grant
  \/ \E r \in Readers : Retain(r) \/ Release(r)
  \/ \E e \in 1..seat : Crash(e)
  \/ TakeOver \/ Install

Spec == Init /\ [][Next]_vars /\ WF_vars(Scan) /\ WF_vars(Grant)

-----------------------------------------------------------------------------
\* No file of the cut can go, and each of its rows is in one of them or still in the log.
Whole(c) ==
  /\ FilesAt(c) \cap granted = {}
  /\ RowsAt(c) \subseteq HeldAt(c) \cup ((trim + 1)..head)

ReadersAreKept == \A r \in reading : floor <= cut[r] /\ Whole(cut[r])

AdmittedCutsAreWhole == \A c \in floor..head : Whole(c)

\* A restart finds the files of its root and every later record.
RestartRecovers ==
  /\ trim <= root
  /\ FilesAt(root) \cap granted = {}
  /\ RowsAt(root) \subseteq HeldAt(root)

EachRowOnce ==
  \A c \in 0..head : \A m, n \in FilesAt(c) : m # n => holds[m] \cap holds[n] = {}

\* What a cut names never changes once the log passed it, across publications, crashes and takeovers.
CutsAreFixed == [][\A c \in 0..head : FilesAt(c)' = FilesAt(c)]_vars

NothingMovesBack ==
  [][ /\ seat <= seat' /\ ledger <= ledger'
      /\ head <= head' /\ rows \subseteq rows' /\ trim <= trim' /\ root <= root'
      /\ floor <= floor' /\ granted \subseteq granted' ]_vars

\* What nothing needs is granted, unless the session that collects crashes first.
GarbageIsGranted ==
  \A n \in Names : (n \in Garbage(floor)) ~> (n \in granted \/ ledger \in down)
=============================================================================

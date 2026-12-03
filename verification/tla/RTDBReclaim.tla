---------------------------- MODULE RTDBReclaim ----------------------------
EXTENDS Naturals, FiniteSets

CONSTANTS Profile, Mutation

VARIABLE state

Vars == <<state>>

ledger == state.ledger
term == state.term
head == state.head
hold == state.hold
installedAtAppend == state.installedAtAppend
reader == state.reader
io == state.io
fork == state.fork
attempt == state.attempt
present == state.present
latePut == state.latePut
grantEpoch == state.grantEpoch
grantUnder == state.grantUnder
orphanGrantEpoch == state.orphanGrantEpoch

Names == {"old", "new", "shared", "orphan"}
Needs(c) == IF c = 0 THEN {"old", "shared"} ELSE {"new", "shared"}
NoAttempt == [epoch |-> 0, version |-> 0, candidates |-> {}]

ReachWithoutFork ==
    Needs(head)
    \cup (IF head = 0 THEN {"new"} ELSE {})
    \cup UNION {Needs(c) : c \in ledger.recovery}
    \cup (IF ledger.reader THEN Needs(0) ELSE {})
    \cup (IF hold = "live" THEN {"old"} ELSE {})
    \cup (IF ledger.producer THEN {"orphan"} ELSE {})

Reach == ReachWithoutFork \cup (IF fork = "live" THEN Needs(0) ELSE {})

ActualReach == Reach \cup (IF io = "active" THEN Needs(0) ELSE {})
Candidates == Names \ (ledger.granted \cup
    (IF Mutation = "ignore-fork" THEN ReachWithoutFork ELSE Reach))

Init ==
    state = [ledger |-> [epoch |-> 1, version |-> 0, reader |-> FALSE,
                  recovery |-> {0}, producer |-> TRUE, floor |-> 0,
                  granted |-> {}, dead |-> {}],
             term |-> 1,
             head |-> 0,
             hold |-> "none",
             installedAtAppend |-> TRUE,
             reader |-> "none",
             io |-> "idle",
             fork |-> "none",
             attempt |-> NoAttempt,
             present |-> Names,
             latePut |-> FALSE,
             grantEpoch |-> 0,
             grantUnder |-> 0,
             orphanGrantEpoch |-> 0]

Seal ==
    /\ Profile \in {"turnover", "composition"}
    /\ term = 1
    /\ state' = [state EXCEPT !.term = 2]

Install ==
    /\ ledger.epoch < term
    /\ state' = [state EXCEPT !.ledger = [ledger EXCEPT !.epoch = term, !.version = @ + 1]]

AppendHold ==
    /\ Profile \in {"turnover", "composition"}
    /\ term = 2
    /\ hold = "none"
    /\ "old" \notin ledger.granted
    /\ (term = ledger.epoch \/ Mutation = "append-before-install")
    /\ (attempt.epoch # term \/ attempt = NoAttempt)
    /\ state' = [state EXCEPT !.hold = "live",
                         !.installedAtAppend = (term = ledger.epoch)]

ReleaseHold ==
    /\ hold = "live"
    /\ state' = [state EXCEPT !.hold = "ended"]

PrepareGrant(e) ==
    /\ attempt = NoAttempt
    /\ Candidates # {}
    /\ state' = [state EXCEPT !.attempt = [epoch |-> e, version |-> ledger.version, candidates |-> Candidates]]

CommitGrant ==
    /\ attempt # NoAttempt
    /\ (attempt.version = ledger.version \/ Mutation = "stale-snapshot")
    /\ (attempt.epoch = ledger.epoch \/ Mutation = "no-epoch-fence")
    /\ state' = [state EXCEPT !.ledger = [ledger EXCEPT !.granted = @ \cup attempt.candidates,
                                 !.version = @ + 1],
                         !.grantEpoch = attempt.epoch,
                         !.grantUnder = ledger.epoch,
                         !.orphanGrantEpoch = IF "orphan" \in attempt.candidates THEN attempt.epoch ELSE @,
                         !.attempt = NoAttempt]

DiscardGrant ==
    /\ attempt # NoAttempt
    /\ state' = [state EXCEPT !.attempt = NoAttempt]

Publish ==
    /\ ledger.epoch = term
    /\ head = 0
    /\ Needs(1) \cap ledger.granted = {}
    /\ state' = [state EXCEPT !.head = 1,
                         !.ledger = [ledger EXCEPT !.recovery = @ \cup {1}, !.version = @ + 1]]

ReleaseRecovery ==
    /\ 0 \in ledger.recovery
    /\ (1 \in ledger.recovery \/ Mutation = "release-last-recovery")
    /\ state' = [state EXCEPT !.ledger = [ledger EXCEPT !.recovery = @ \ {0}, !.version = @ + 1]]

Trim ==
    /\ ledger.floor = 0
    /\ (0 \notin ledger.recovery \/ Mutation = "trim-past-recovery")
    /\ state' = [state EXCEPT !.ledger = [ledger EXCEPT !.floor = 1, !.version = @ + 1]]

OpenReader ==
    /\ Profile \in {"turnover", "reader", "composition", "authority"}
    /\ (Profile # "authority" \/ head = 0)
    /\ reader = "none"
    /\ Needs(0) \cap ledger.granted = {}
    /\ state' = [state EXCEPT !.reader = "open",
                         !.ledger = [ledger EXCEPT !.reader = TRUE, !.version = @ + 1]]

BeginIO ==
    /\ reader = "open"
    /\ io = "idle"
    /\ state' = [state EXCEPT !.io = "active"]

CloseReader ==
    /\ reader = "open"
    /\ state' = [state EXCEPT !.reader = "closed",
                         !.ledger = [ledger EXCEPT
          !.reader = (io = "active" /\ Mutation # "release-during-io"),
          !.version = @ + 1]]

DrainIO ==
    /\ io = "active"
    /\ state' = [state EXCEPT !.io = "drained",
                         !.ledger = IF reader = "closed"
        THEN [ledger EXCEPT !.reader = FALSE, !.version = @ + 1]
        ELSE ledger]

RetainFork ==
    /\ Profile = "composition"
    /\ fork = "none"
    /\ Needs(0) \cap ledger.granted = {}
    /\ state' = [state EXCEPT !.fork = "live",
                         !.ledger = [ledger EXCEPT !.version = @ + 1]]

EndFork ==
    /\ fork = "live"
    /\ state' = [state EXCEPT !.fork = "ended",
                         !.ledger = [ledger EXCEPT !.version = @ + 1]]

EndSession ==
    /\ ledger.producer
    /\ state' = [state EXCEPT !.ledger = [ledger EXCEPT !.producer = FALSE, !.version = @ + 1]]

Collect(x) ==
    /\ (x \in Candidates \/ (Mutation = "grant-reachable" /\ x \notin ledger.granted))
    /\ state' = [state EXCEPT !.ledger = [ledger EXCEPT !.granted = @ \cup {x}, !.version = @ + 1],
                         !.grantEpoch = ledger.epoch,
                         !.grantUnder = ledger.epoch,
                         !.orphanGrantEpoch = IF x = "orphan" THEN ledger.epoch ELSE @]

Delete(x) ==
    /\ x \in ledger.granted \cap present
    /\ state' = [state EXCEPT !.present = present \ {x}]

SettlementDue(x) == x \in ledger.granted \ (ledger.dead \cup present)

Settle(x) ==
    /\ Mutation # "withhold-settlement"
    /\ SettlementDue(x)
    /\ state' = [state EXCEPT !.ledger = [ledger EXCEPT !.dead = @ \cup {x}, !.version = @ + 1]]

LatePut ==
    /\ Profile = "composition"
    /\ ~latePut
    /\ "orphan" \in ledger.dead \ present
    /\ state' = [state EXCEPT !.latePut = TRUE,
                         !.present = present \cup {"orphan"}]
NextAt(applied) ==
    \/ Seal \/ Install \/ AppendHold \/ ReleaseHold \/ CommitGrant \/ DiscardGrant
    \/ (head < applied /\ Publish) \/ ReleaseRecovery \/ Trim \/ OpenReader \/ BeginIO \/ CloseReader \/ DrainIO
    \/ RetainFork \/ EndFork \/ EndSession \/ LatePut
    \/ \E e \in 1..term : PrepareGrant(e)
    \/ \E x \in Names : Collect(x) \/ Delete(x) \/ Settle(x)

Next == NextAt(1)

Fair ==
    /\ WF_Vars(EndSession)
    /\ \A x \in Names : WF_Vars(Collect(x)) /\ WF_Vars(Delete(x)) /\ WF_Vars(Settle(x))

Spec == Init /\ [][Next]_Vars /\ Fair

TypeOK ==
    /\ term \in 1..2
    /\ head \in 0..1
    /\ ledger.epoch \in 1..term
    /\ ledger.version \in Nat
    /\ ledger.reader \in BOOLEAN
    /\ ledger.recovery \subseteq 0..head
    /\ ledger.producer \in BOOLEAN
    /\ ledger.floor \in 0..1
    /\ ledger.granted \subseteq Names
    /\ ledger.dead \subseteq ledger.granted
    /\ hold \in {"none", "live", "ended"}
    /\ reader \in {"none", "open", "closed"}
    /\ io \in {"idle", "active", "drained"}
    /\ fork \in {"none", "live", "ended"}
    /\ installedAtAppend \in BOOLEAN
    /\ present \subseteq Names
    /\ latePut \in BOOLEAN
    /\ attempt.epoch \in 0..term
    /\ attempt.version \in 0..ledger.version
    /\ attempt.candidates \subseteq Names
    /\ grantEpoch \in 0..term
    /\ grantUnder \in 0..term
    /\ orphanGrantEpoch \in 0..term

NoGrantInReach == ledger.granted \cap ActualReach = {}
LiveObjectsPresent == ActualReach \subseteq present
RetainsAdmittedIO == io = "active" => Needs(0) \subseteq present
ReaderDependenciesAvailable == (reader = "open" \/ io = "active") => Needs(0) \subseteq present
CurrentGenerationAvailable == Needs(head) \subseteq present
RecoveryKept == ledger.recovery # {} /\ \A c \in ledger.recovery : ledger.floor <= c
EpochFencesGrants == grantEpoch = grantUnder
AppendAfterInstall == installedAtAppend

EventuallySettled ==
    \A x \in Names : (<>[](x \notin ActualReach)) => (<>[](x \in ledger.dead \ present))

SettlementEnabled == \A x \in Names : SettlementDue(x) => ENABLED Settle(x)

SuccessorCannotFinish ==
    [][ (ledger.epoch = 2 /\ orphanGrantEpoch = 1 /\
          "orphan" \in ledger.granted \ ledger.dead) =>
        "orphan" \notin state'.ledger.dead ]_Vars

=============================================================================

---- MODULE DPrimeCutT ----
EXTENDS Naturals

CONSTANT Mutation
VARIABLES cut, committed, copyAt, participantRooted, appended, published, shares

vars == <<cut, committed, copyAt, participantRooted, appended, published, shares>>
V == 3
Owners == {"coordinator", "participant"}

Init ==
    /\ cut \in 2..6
    /\ committed \in BOOLEAN
    /\ copyAt \in {0, V, 6}
    /\ participantRooted \in BOOLEAN
    /\ (~committed => (copyAt = 0 /\ ~participantRooted))
    /\ ~(participantRooted /\ copyAt = 6)
    /\ appended = FALSE
    /\ published = FALSE
    /\ shares = {}

\* Each pair is <<frame version, fold version>>. A zero copyAt means no retained copy.
RetainedFrames(owner) ==
    IF owner = "coordinator"
    THEN IF committed THEN {<<V + 1, V>>} ELSE {}
    ELSE {<<8, 8>>} \cup (IF copyAt = 0 THEN {} ELSE {<<copyAt, V>>})

Rooted(owner) == IF owner = "participant" /\ participantRooted THEN V ELSE 1

Owed ==
    /\ committed
    /\ V <= cut
    /\ V > Rooted("participant")
    /\ IF Mutation = "SkipByEnd"
       THEN \A frame \in RetainedFrames("participant") : frame[1] < V
       ELSE copyAt = 0

Frames(owner, addCopy) ==
    RetainedFrames(owner) \cup
        (IF owner = "participant" /\ addCopy THEN {<<V, V>>} ELSE {})

Replay(owner, addCopy, byPosition) ==
    {frame \in Frames(owner, addCopy) :
        /\ frame[1] > Rooted(owner)
        /\ (IF byPosition THEN frame[1] ELSE frame[2]) <= cut}

ReusesBase(owner, addCopy) ==
    Replay(owner, addCopy, Mutation = "CoverPastFold") = {}

KeepsShare(owner, addCopy) ==
    /\ committed
    /\ V <= cut
    /\ \/ V <= Rooted(owner)
       \/ /\ ~ReusesBase(owner, addCopy)
          /\ \E frame \in Replay(owner, addCopy, Mutation = "PositionalCut") : frame[2] = V

Publish ==
    /\ ~published
    /\ appended' = Owed
    /\ shares' = {owner \in Owners : KeepsShare(owner, Owed)}
    /\ published' = TRUE
    /\ UNCHANGED <<cut, committed, copyAt, participantRooted>>

Spec == Init /\ [][Publish]_vars

CutAtomic == published => (shares = Owners \/ shares = {})
CommittedIncluded == published /\ committed /\ V <= cut => shares = Owners
ExcludedShareAbsent == published /\ (~committed \/ V > cut) => shares = {}
CopyOnce == appended => copyAt = 0 /\ ~participantRooted
====

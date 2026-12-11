---- MODULE HomeUnitAnchor ----
EXTENDS Naturals, Sequences, FiniteSets

CONSTANTS Mutation, MaxCuts
VARIABLES current, history, freeze

vars == <<current, history, freeze>>
Home == 0
Shards == 0..2
Cells == {"H-domain", "c_top", "c_other"}
NumericCells == Cells \ {"H-domain"}
Units == {"home-unit", "top-unit", "zero-unit"}
HomePrefix == "all-ones"

UnitPrefix(u) == CASE u = "home-unit" -> HomePrefix
                   [] u = "zero-unit" -> "zero"
                   [] OTHER -> "top-neighbor"

PublishedHomePrefix(database) ==
    CASE Mutation = "ZeroIsHome" -> "zero"
      [] Mutation = "DbScopedPrefix" /\ database # 0 -> "database-prefix"
      [] OTHER -> HomePrefix

ReplyPrefix(cell, database) ==
    CASE cell = "H-domain" /\ Mutation = "HomeReplyEmpty" -> "absent"
      [] cell = "H-domain" -> PublishedHomePrefix(database)
      [] cell = "c_top" -> "top-neighbor"
      [] OTHER -> "zero"

AnchorCell(u, database) ==
    CASE UnitPrefix(u) = PublishedHomePrefix(database) /\ Mutation # "NumericHome" -> "H-domain"
      [] u = "zero-unit" -> "c_other"
      [] OTHER -> "c_top"

CarryCell(u) ==
    IF Mutation = "CarryByNumber" /\ u = "home-unit" THEN "c_top" ELSE AnchorCell(u, current.database)

HomePlacement == [cell \in Cells |-> Home]
EmptyImage == [placements |-> HomePlacement,
               holders |-> [u \in Units |-> {}],
               erased |-> {}, database |-> 0, epoch |-> 0]

Init == /\ current = EmptyImage
        /\ history = <<current>>
        /\ freeze = [destination |-> {}, holder |-> {}]

WriteCut(image) ==
    /\ Len(history) < MaxCuts
    /\ current' = image
    /\ history' = Append(history, image)

Mint(u) ==
    /\ current.holders[u] = {}
    /\ WriteCut([current EXCEPT !.holders[u] = {current.placements[AnchorCell(u, current.database)]}])
    /\ UNCHANGED freeze

Reassign(cell, shard) ==
    /\ current.placements[cell] # shard
    /\ WriteCut([current EXCEPT !.placements[cell] = shard,
        !.holders = [u \in Units |->
            IF current.holders[u] # {} /\ CarryCell(u) = cell THEN {shard} ELSE current.holders[u]]])
    /\ UNCHANGED freeze

Place(cell, shard) == Reassign(cell, shard)
Merge(cell) == Reassign(cell, Home)

Failover == /\ WriteCut([current EXCEPT !.epoch = @ + 1])
            /\ UNCHANGED freeze

Restore(cut) ==
    /\ history[cut].database = current.database
    /\ WriteCut([history[cut] EXCEPT !.epoch = current.epoch])
    /\ UNCHANGED freeze

Birth(cut) ==
    LET source == history[cut]
    IN WriteCut([EmptyImage EXCEPT !.database = current.database + 1,
                 !.holders["home-unit"] = source.holders["home-unit"],
                 !.erased = source.erased \cap {"home-unit"}])

Fork(cut) == /\ Birth(cut)
             /\ UNCHANGED freeze

DPrime(cut) == /\ Birth(cut)
               /\ UNCHANGED freeze

Erase(u) ==
    /\ current.holders[u] # {}
    /\ u \notin current.erased
    /\ WriteCut([current EXCEPT !.erased = @ \cup {u}])
    /\ freeze' = [destination |-> {current.placements[AnchorCell(u, current.database)]},
                  holder |-> current.holders[u]]

(* A rejected install leaves no new cut. The mutant lets a legacy root add a second holder. *)
Install(shard) ==
    /\ Mutation = "InstallAnywhere"
    /\ current.holders["home-unit"] = {Home}
    /\ WriteCut([current EXCEPT !.holders["home-unit"] = @ \cup {shard}])
    /\ UNCHANGED freeze

Next == \/ \E u \in Units: Mint(u) \/ Erase(u)
        \/ \E cell \in NumericCells: Merge(cell) \/ \E shard \in Shards \ {Home}: Place(cell, shard)
        \/ \E cut \in 1..Len(history): Restore(cut) \/ Fork(cut) \/ DPrime(cut)
        \/ \E shard \in Shards \ {Home}: Install(shard)
        \/ Failover

Spec == Init /\ [][Next]_vars

HomeAnchorAtHome == \A cut \in 1..Len(history): history[cut].holders["home-unit"] \subseteq {Home}
EraseReachesAnchor == freeze.destination = freeze.holder
OneHolder == \A cut \in 1..Len(history): \A u \in Units: Cardinality(history[cut].holders[u]) <= 1
HomePrefixPublished ==
    /\ \A cut \in 1..Len(history): PublishedHomePrefix(history[cut].database) = HomePrefix
    /\ \A cut \in 1..Len(history): ReplyPrefix("H-domain", history[cut].database) = HomePrefix
====

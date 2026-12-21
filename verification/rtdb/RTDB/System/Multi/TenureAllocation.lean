import RTDB.System.Compose.Allocation
import RTDB.System.Multi.ThirdTenure
import RTDB.System.Multi.PhysicalRetirement
import RTDB.System.Multi.WriterActivation

set_option autoImplicit false

namespace RTDB.System.Multi.TenureAllocation

open Compose
open _root_.Logkeeper
open _root_.Logkeeper.Ideal (ChainInjective Reachable Snap Steps)
open _root_.Logkeeper.Ideal.Export (WriterFaithfulTenure)
open ThirdTenure (Keeper)

set_option maxRecDepth 16384
set_option maxHeartbeats 8000000

variable {R : Type} {k : Keeper R} {q T key : Nat}

/-- Only the four relevant projections are compared, so reporting a packet
can change the history and acknowledgements without a transport premise. -/
def Free (k : Keeper R) (q T key : Nat) : Prop :=
  k.inv q = none ∧ k.gen T = none ∧ k.keys T = .absent ∧ key ∉ k.drawn

theorem Free.free (h : Free k q T key) : k.inv q = none := h.1
theorem Free.segment (h : Free k q T key) : k.gen T = none := h.2.1
theorem Free.absent (h : Free k q T key) : k.keys T = .absent := h.2.2.1
theorem Free.draw (h : Free k q T key) : key ∉ k.drawn := h.2.2.2

theorem nextFree (capacity owner : Nat) {s : Keeper R} {S q T E key q' U key' : Nat}
    (held : Free s q' U key') (round : q' ≠ q) (segment : U ≠ T) (secret : key' ≠ key) :
    Free (HotPublication.nextState s S q T E capacity owner key) q' U key' :=
  (RecurringPublication.nextFree s S q T E capacity owner key
    (q' := q') (U := U) (key' := key')).mpr
    ⟨round, segment, secret, held⟩

theorem afterD (x : PublishedSuccessor.Input R) :
    let k := ThirdTenure.installed (PhysicalRetirement.survivor x) 15
    Free k 3 4 4 ∧ Free k 4 5 5 := by
  intro k
  exact ⟨⟨rfl, rfl, rfl, show 4 ∉ [3,2,1] by decide⟩,
    ⟨rfl, rfl, rfl, show 5 ∉ [3,2,1] by decide⟩⟩

theorem afterSource (x : PublishedSuccessor.Input R) {s : Keeper R}
    (source : s = PhysicalRetirement.survivor x) :
    Free (ThirdTenure.installed s 15) 3 4 4 ∧ Free (ThirdTenure.installed s 15) 4 5 5 := by
  rw [source]
  exact afterD x

theorem afterE (x : PublishedSuccessor.Input R) (capacity owner : Nat) :
    Free (HotPublication.nextState (ThirdTenure.installed (PhysicalRetirement.survivor x) 15)
      3 3 4 17 capacity owner 4) 4 5 5 :=
  nextFree (S := 3) (q := 3) (T := 4) (E := 17) (key := 4) capacity owner
    (afterD x).2 (by decide) (by decide) (by decide)

/-- A delayed snapshot already binds both a round and a genesis.
Neither can coincide with the reserved names, regardless of voter identity. -/
theorem Free.excludes {D : Type} {H : D → R → D} {d0 : D}
    (held : Free k q T key) (inj : ChainInjective H) (reach : Reachable H d0 k)
    {r voter : Nat} {sn : Snap} (reply : k.resp r voter = some sn) :
    r ≠ q ∧ sn.seg ≠ T := by
  obtain ⟨_, _, gen, inv, _⟩ := (Ideal.reachable_inv inj reach).resp_ok r voter sn reply
  constructor
  · intro same
    rw [same, held.free] at inv
    cases inv
  · intro same
    rw [same, held.segment] at gen
    cases gen

/-- Two packet reports spend no more names. Reusing even one component
of the opening triple prevents the next allocation. -/
theorem afterReports (S q T E capacity owner key : Nat) (a b : R) (votes : Nat → Bool)
    {q' U key' : Nat} :
    let u := HotPublication.nextState k S q T E capacity owner key
    let boundary := ControlPackets.report u T E a votes
    let written := ControlPackets.report boundary T (E + 1) b votes
    Free written q' U key' ↔ q' ≠ q ∧ U ≠ T ∧ key' ≠ key ∧ Free k q' U key' :=
  RecurringPublication.nextFree k S q T E capacity owner key (q' := q') (U := U) (key' := key')

/-- The survivor and the two third-tenure packets determine the next two
fence inputs. The packets are model values, with no registration claim. -/
theorem fixedFloor (x : PublishedSuccessor.Input R)
    (retired : Steps HistoryA.hash [] (SuccessorRun.through15 x.row x.first x.data x.suffix)
      (PhysicalRetirement.survivor x))
    (markD dataD markE dataE markF dataF : R) :
    let start := ThirdTenure.installed (PhysicalRetirement.survivor x) 15
    let boundary := ControlPackets.report start 3 15 markD HistoryA.votes
    let d := ControlPackets.report boundary 3 16 dataD HistoryA.votes
    Steps HistoryA.hash [] (PhysicalRetirement.survivor x) d ∧
      ∃ wf : WriterFaithfulTenure d,
        RecurringPublication.TwoTurns HistoryA.hash [] d 3 3 4 17 2 4 5 2 4 5 4 5
          markE dataE markF dataF wf := by
  intro start boundary d
  have tip := ThirdTenure.survivors x.row x.first x.data x.suffix retired
  obtain ⟨first, ready, _⟩ := ThirdTenure.packet (ThirdTenure.initial tip) markD (by decide)
  obtain ⟨second, ⟨_, sync⟩, _, ack, _⟩ := ThirdTenure.packet ready dataD (by decide)
  have path : Steps HistoryA.hash [] (PhysicalRetirement.survivor x) d :=
    ((ThirdTenure.path tip).trans first).trans second
  obtain ⟨prior, epoch, _⟩ := ThirdTenure.tenure tip
  let wf : WriterFaithfulTenure d := ThirdTenure.retain (t := d) prior rfl rfl
  have current : wf.epochOf 3 ≤ d.ver := Nat.le_of_eq (epoch.trans sync.version.symm)
  obtain ⟨one, two⟩ := afterD x
  have input : Ideal.RepeatedFence.Input HistoryA.hash [] d 3 3 17 :=
    ⟨path.reachable tip.reached, sync.hot, ⟨_, sync.gen, rfl⟩, sync.tip, ack,
      one.free, sync.present₁, sync.present₂, sync.first, sync.second⟩
  exact ⟨path, wf, RecurringPublication.fixed_floor markE dataE markF dataF HistoryA.inj
    input sync.version ⟨one.segment, one.absent, one.draw⟩ two wf current⟩

/-- Issue on this follower and consume the resulting singleton at the
keeper opening. The private delivery is still an external input. -/
theorem grant {D V : Type} {H : D → R → D} {d0 : D}
    {backend : Backend V} {s : State backend} {id : SessionId} {db : DatabaseId}
    {apps : DatabaseId → Database.Replica} {S E a : Nat}
    (owner capacity : Nat) (turn : SuccessorClaim.Turn) (delivery : SuccessorClaim.Delivery)
    (live : s.nodes id.node = .running id.boot apps)
    (follower : (apps db).writer = ⟨.follower, k.ver, a⟩)
    (inj : ChainInjective H) (input : Ideal.RepeatedFence.Input H d0 k S q E)
    (held : Free k q T key) (wf : WriterFaithfulTenure k) (current : wf.epochOf S ≤ k.ver)
    (epoch : k.ver < HeadAnnex.lastVersion) (ticket : 1 ≤ Allocation.proposals s)
    (space : E + 2 ≤ 2 ^ 64 - 1) (pair : 2 ≤ capacity)
    (observed : SuccessorClaim.Observed turn S T (k.ver + 1))
    (sent : delivery db T (wf.writerKey owner) turn.nonce = some s.nextProposal) :
    let cmd := Database.Command.claim .none none
    let issued := s.applyCommand db id apps cmd
    let u := HotPublication.nextState k S q T E capacity owner key
    Next s (.replica db id.node cmd) issued ∧
      Allocation.proposals issued + 1 = Allocation.proposals s ∧
      Steps H d0 k u ∧ HotPublication.Opened H d0 u S T E (k.ver + 1) owner ∧
      SuccessorClaim.Won u turn delivery (emitted s (.replica db id.node cmd))
        T (wf.writerKey owner) owner db id .none (k.ver + 1) E s.nextProposal ∧
      E + 2 ≤ min (Ideal.Successor.genesis owner E capacity).lastAllowed (2 ^ 64 - 1) := by
  intro cmd issued u
  have room : s.nextProposal ≤ maxProposal := (Allocation.proposalRoom (s := s) 0).mp ticket
  obtain ⟨edge, calls, advance⟩ :=
    (Allocation.issue_iff (id := id) (db := db) .none live follower).mpr ⟨epoch, room⟩
  obtain ⟨path, opened, won, _⟩ := WriterActivation.grant capacity owner key inj input
    held.segment held.absent held.draw epoch wf current calls turn delivery observed sent
  exact ⟨edge, Allocation.proposalSpent room advance, path, opened, won,
    Nat.le_min.mpr ⟨((RecurringPublication.pairRoom owner E capacity).mpr pair).2, space⟩⟩

end RTDB.System.Multi.TenureAllocation

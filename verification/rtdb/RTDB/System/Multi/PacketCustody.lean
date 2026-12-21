import RTDB.System.Multi.PacketReceipt
import RTDB.System.Multi.AuthenticatedHistory

set_option autoImplicit false

namespace RTDB.System.Multi.PacketCustody

open _root_.Logkeeper.Ideal.Export
open RTDB.Core.Resolve
open RecoveredImage.ReceiptReplay

noncomputable section

/-- The keeper's record type, including the owner section before sealing.
For direct Submit this specializes to ReceiptReplay.Member. -/
abbrev Joint (V S : Type) := Option (Core.Framed V) × Option S

variable {V S : Type}

/-- Structural input to the cold decoder for the retained six.
The decoder still checks links, control kind, transaction identity and effects. -/
def firstBoot (xs : List (Joint V S)) : Option (List (Core.Framed V × Option S)) :=
  match xs with
  | [(some a, none), (some b, some u), (some c, some v), (some d, some w),
      (some e, some x), (some f, some y)] =>
    if a.pos = 1 ∧ b.pos = 2 ∧ c.pos = 3 ∧ d.pos = 4 ∧ e.pos = 5 ∧ f.pos = 6 then
      some [(a, none), (b, some u), (c, some v), (d, some w), (e, some x), (f, some y)]
    else none
  | _ => none

/-- A control at seven has no transaction section. The following data
member has its own section. The takeover itself covers six. -/
def successor (xs : List (Joint V S)) : Option (Core.Framed V × Core.Framed V × S) :=
  match xs with
  | [(some a, none), (some b, some u)] =>
    if a.pos = 7 ∧ b.pos = 8 then some (a, b, u) else none
  | _ => none

private theorem indexed {xs : List (Joint V S)} {ys}
    (opened : firstBoot xs = some ys) {p : Nat} (lo : 0 < p) (hi : p ≤ 6) :
    ∃ f s, ys[p - 1]? = some (f, s) ∧ f.pos = p ∧ xs[p - 1]? = some (some f, s) := by
  unfold firstBoot at opened
  split at opened
  · split at opened
    · rename_i positions
      obtain ⟨ha, hb, hc, hd, he, hf⟩ := positions
      cases opened
      subst_vars
      have casesP : p = 1 ∨ p = 2 ∨ p = 3 ∨ p = 4 ∨ p = 5 ∨ p = 6 := by omega
      rcases casesP with rfl | rfl | rfl | rfl | rfl | rfl <;>
        exact ⟨_, _, rfl, by assumption, rfl⟩
    · contradiction
  · contradiction

theorem firstBoot_at (row : Nat → Joint V S) {xs ys}
    (recovered : xs = (HistoryA.birthPage row).records) (opened : firstBoot xs = some ys)
    {p : Nat} (lo : 0 < p) (hi : p ≤ 6) :
    ∃ f s, ys[p - 1]? = some (f, s) ∧ f.pos = p ∧ row p = (some f, s) ∧
      ∃ pkt, PacketRun.Holds (HistoryA.packets row) p pkt ∧
        pkt.plainRoot[p - pkt.previousLast - 1]? = some (some f, s) ∧
        ∀ other, PacketRun.Holds (HistoryA.packets row) p other → pkt = other := by
  obtain ⟨f, s, hit, pos, member⟩ := indexed opened lo hi
  obtain ⟨pkt, held, unique⟩ := (HistoryA.packet_run row).cover lo hi
  have leaf := HistoryA.packet_record row held
  rw [recovered] at member
  have casesP : p = 1 ∨ p = 2 ∨ p = 3 ∨ p = 4 ∨ p = 5 ∨ p = 6 := by omega
  have same : row p = (some f, s) := by
    rcases casesP with rfl | rfl | rfl | rfl | rfl | rfl <;> exact Option.some.inj member
  refine ⟨f, s, hit, pos, same, pkt, held, ?_, unique⟩
  rw [← same]
  rcases casesP with rfl | rfl | rfl | rfl | rfl | rfl <;> exact leaf

/-- The disk ticket replaces both interior members together.
Neither a frame list nor a second owner list is an argument. -/
def splice (xs : List (Joint V S))
    (ticket : Option ((Nat × Joint V S) × (Nat × Joint V S))) :=
  match xs, ticket with
  | [a, _, _, d, e, f], some ((2, b), (3, c)) => firstBoot [a, b, c, d, e, f]
  | _, _ => none

theorem surviving_input (row : Nat → Joint V S) (input : HistoryA.PacketInput row)
    (limit : (input.packet.body input.codec).length ≤ 268435456)
    (lost : Nat → Bool) (budget : HistoryA.genesis.members.countP lost ≤ 1)
    {xs} (recovered : xs = (HistoryA.birthPage row).records) :
    ∃ a ∈ HistoryA.reports (HistoryA.batch3 row), lost a.keeper = false ∧
      let bytes := input.packet.body input.codec
      let b := HistoryA.batch3 row
      let g := _root_.Logkeeper.Composition.Receipt.pairFlight
        (HistoryA.stamp b 1) (HistoryA.stamp b 2) (fun _ _ => bytes) a.keeper
      ∃ old, _root_.Logkeeper.Keeper.DoubleBuffer.Positioned input.codec.writePacked g 24
          (36 + bytes.length) (g.image input.codec 24) old ∧
        ∀ disk, _root_.Logkeeper.Ideal.WalRestart.PowerLoss old disk g.protectedEnd →
          splice xs (input.payload.reader.ticket input.codec disk 24) = firstBoot xs := by
  obtain ⟨a, voted, live, _, _, _, old, placed, survives⟩ :=
    input.surviving_pair limit lost budget
  refine ⟨a, voted, live, old, placed, ?_⟩
  intro disk power
  rw [(survives disk power).2.1, recovered]
  rfl

theorem missing (a b : Core.Framed V) (c d e f : Joint V S) :
    firstBoot [(some a, none), (some b, none), c, d, e, f] = none ∧
    successor (S := S) [(some a, none), (some b, none)] = none := ⟨rfl, rfl⟩

theorem unpaired (a b : Core.Framed V) (s : S) :
    successor [(some a, none), (none, some s)] = none ∧
    successor [(some a, some s), (some b, none)] = none ∧
    successor [(some b, some s)] = none := ⟨rfl, rfl, rfl⟩

/-- Even a successful independent decode cannot change the ordered
opening. A swap of equal sections is observationally the same value. -/
theorem swapped (row : Nat → Joint V S) (different : (row 2).2 ≠ (row 3).2) :
    (HistoryA.batch3 row).plainRoot ≠
      [((row 2).1, (row 3).2), ((row 3).1, (row 2).2)] := by
  intro same
  have h := (List.cons.inj same).1
  have hsnd := congrArg Prod.snd h
  exact different hsnd

open Multi.Record.ExampleA DurableOutcome

/-- Same frame, request, fingerprint, result, version and time.
Changing the admission sample still passes checkedOwner. -/
theorem altered (fp : Retained.Request → Core.Digest) :
    let replacement := some (encodeRecord (issued 2 42 100 91) (fp (req 2)) none)
    checkedOwner fp replacement = some (issued 2 42 100 91) ∧
      (HistoryA.batch3 (FirstPacket.sent fp)).plainRoot[0]? ≠
        some (row 2, replacement) := by
  refine ⟨checked_sent fp (issued 2 42 100 91) (by decide) rfl, ?_⟩
  intro same
  have samples := congrArg
    (fun m : Option (Member Nat Nat) => m.bind fun pair => pair.2.bind RecordFields.admittedAt) same
  exact (by decide : (some (90 : Core.Time)) ≠ some 91) samples

end

end RTDB.System.Multi.PacketCustody

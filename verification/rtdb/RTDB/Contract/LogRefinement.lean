import RTDB.Contract.Production
import Logkeeper.AcknowledgedRecord
import Logkeeper.Catalog
import Logkeeper.Composition
import Logkeeper.DropErasure
import Logkeeper.DurableTime
import Logkeeper.FiniteRenewal
import Logkeeper.FreshRounds
import Logkeeper.HeadSettlement
import Logkeeper.HistoryReclamation
import Logkeeper.Ideal.DeclaredLoss
import Logkeeper.Ideal.Durability
import Logkeeper.Ideal.Export
import Logkeeper.Ideal.Keys
import Logkeeper.Ideal.Membership
import Logkeeper.Ideal.Quorum
import Logkeeper.Ideal.Readable
import Logkeeper.Ideal.RepeatedFence
import Logkeeper.Ideal.SealedRead
import Logkeeper.Ideal.Successor
import Logkeeper.Ideal.Term
import Logkeeper.Ideal.Theorems
import Logkeeper.Ideal.WalRestart
import Logkeeper.InterruptedRecovery
import Logkeeper.Keeper.DoubleBuffer
import Logkeeper.Keeper.Publication
import Logkeeper.MutationSettlement
import Logkeeper.PhysicalRetirement
import Logkeeper.Plain.Path
import Logkeeper.ProtocolBasis
import Logkeeper.QuorumMeet
import Logkeeper.RecurringPublication
import Logkeeper.RegisterElection
import Logkeeper.RepeatedTenure
import Logkeeper.ReplacedWriterPages
import Logkeeper.SealRound
import Logkeeper.Seat
import Logkeeper.SignedCommit
import Logkeeper.TenureSync
import Logkeeper.WalNamespace
import Logkeeper.WitnessedTime.Rounds

set_option autoImplicit false

/-!
# Log refinement of the RTDB contract

Downstream proofs that follow a production run through the log protocol can import this module alone.
It extends `RTDB.Contract.Production` with the Logkeeper proofs at RTDB's pinned revision.
-/

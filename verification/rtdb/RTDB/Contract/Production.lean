import RTDB.Contract
import RTDB.Core.History
import RTDB.Core.Resolve
import RTDB.Log.StreamBasis
import RTDB.Read.CatalogHistory
import RTDB.Read.FeedAdmits
import RTDB.Read.FeedSum
import RTDB.Read.FeedTold
import RTDB.System.CommittedPostings
import RTDB.System.CommittedRead
import RTDB.System.Compose.CatalogHistory
import RTDB.System.Compose.FeedLog
import RTDB.System.Compose.NodeClock
import RTDB.System.Compose.WriterClock
import RTDB.Writer.AdapterWindow
import RTDB.Writer.Window

set_option autoImplicit false

/-!
# Production refinement of the RTDB contract

Import `RTDB.Contract` alone for the abstract behavioral contract, which assumes no implementation.
`RTDB.Contract.Production` supplies the production models for downstream adapter proofs such as `Bijection.System.Adapter.*`.
It brings the contract and the production models into scope without requiring adapters to import modules from RTDB's internal `Core`, `Log`, `Read`, `Writer` or `System` trees.
The adapter still has to prove that its production run satisfies the contract.
Proofs that also need the log protocol can import `RTDB.Contract.LogRefinement` instead.
-/

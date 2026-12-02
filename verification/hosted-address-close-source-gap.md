# Hosted ordered address-close source gap

This source comparison pairs RTDB `ba5182deb54b05ba11fc7efd9686692179c1b714` and Bijection `a64fe395e62889b9a7b3047bc879d4a387826e9a`.
The Bijection revision has Store tree `1ed105bdbac200ce26e96f16b3115e93c2825efe`.

Bijection defines `AddressCloseBatch` and an `AddressSlot::order_close` planner, as well as a client that requires provider acknowledgment and a current ordered writer claim before submitting a nonempty batch.
The in-memory provider plans from the exact slot at the ordering point, uses the admitted derivative routes, and retains the batch in the idempotency receipt.
It appends the epoch, closure marker and declared work to the selected primary writes after checking recipient addresses for duplicates and overlap with other writes.
The batch also recovers the selected epochs from exact source queue entries bound to the committed primary stamp and address-close ordinals.

At the RTDB revision, the [hosted Store request schema](../rust/proto/rtdb.store.v1.proto) has no address-close batch.
The [Flight handshake](../rust/crates/flight-sql/src/service.rs) has no corresponding acknowledgment.
The [Store append receiver](../rust/crates/flight-sql/src/v1/store.rs) constructs a typed `StoreAppend` containing writes, bounds, derives, window and alternative and passes it to the transaction driver.
Neither that [transaction type and resolver](../rust/crates/tx/src/transact.rs) nor its primary effect selection carries a typed address-close order.
The hosted receiver correspondence is therefore open for this source pair.

A provider implementation needs matched shared Store source and a release-gated capability whose admission binds the authenticated placement, exact ordered writer claim, and the installed Root source and declared derivative routes.
The canonical typed batch must enter the request's ordered identity and retry receipt.
The resolver must read the exact slot in its own candidate at the original order, use the admitted planner, and stage all epoch, marker and work effects at the same primary cut with duplicate and overlap handling.
It must keep the original guard observations, distinguish primary and denial outcomes, and bind the final ordered vector and stored receipt to the authenticated applied record before advertising support.
Receipt recovery must agree with the exact source queue entries produced by that same primary stamp and ordinal.
Installed source, artifact and deployment correspondence require their own matched evidence.

The companion [bound supply proof](ordinary-store-bound-supply.md) checks an existing ordinary receiver path at the RTDB revision.

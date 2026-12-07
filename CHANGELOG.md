## 0.2.1

- `startMoneroNode()` and `stopMoneroNode()` carry the haveno-ts names, with the
  earlier `startXmrNode`/`stopXmrNode` as deprecated aliases.
- `validateFormField()` completes the payment account form surface.
- The pub.dev score closed to full marks on documentation and static analysis:
  the generated protobuf surface is `@nodoc`'d, which leaves the hand-written
  client as the documented api, and the generated doc comments escape their
  angle brackets.
- The dependency lockfile tracks the latest patch releases.

## 0.2.0

- The API surface matches haveno-ts: the connection family carries the ts names
  (`addMoneroConnection`, `removeMoneroConnection`, `getMoneroConnections`,
  `getMoneroConnection`, `setMoneroConnection`, `checkMoneroConnection`,
  `getMoneroNodeSettings`, `isMoneroNodeOnline`, `isConnectedToMonero`,
  `createCryptoPaymentAccount`), with the previous names as deprecated aliases.
- `getWalletHeights()` returns the full height reply, next to `getWalletHeight()`.
- `getPaymentAccount(id)` fetches one payment account by id.
- `getXmrTx(hash)` fetches one Monero transaction by hash.
- `sendChatMessage(tradeId, message)` sends a chat message to a trade's peer.
- The serialization tests: the proto messages round-trip their fields, and the
  parity test holds the ts reference names on the client.

## 0.1.1

- The quickstart example: a brand new dart project talks to a haveno daemon in five
  minutes (example/quickstart.dart)

## 0.1.0

- Initial release.
- gRPC client for the Haveno daemon with the offer, trade, account,
  dispute, notification, and process surfaces of haveno-ts carried to
  Dart, over the generated protobuf definitions of the official protos.

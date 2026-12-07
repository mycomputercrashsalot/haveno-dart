// The five-minute quickstart: a brand new dart project that talks to a haveno daemon.
//
//   dart create my_app && cd my_app
//   dart pub add haveno_dart_rpc
//   dart run example/quickstart.dart
//
// The url below is the local haveno-daemon (make user1-daemon-local in the haveno
// repo). The password is the one its apitest profile sets.

import 'package:haveno_dart_rpc/haveno_dart.dart';

Future<void> main() async {
  final client = HavenoClient('http://localhost:9998', 'apitest');
  await client.connect();

  // Every call answers what the haveno api answers: the balances of the wallet
  final balances = await client.getBalances();
  print('xmr available: ${balances.xmr.availableBalance}');
  print('xmr pending:   ${balances.xmr.pendingBalance}');

  // The open offers on the market
  final offers = await client.getOffers('USD');
  print('${offers.length} open XMR/USD offers');
  for (final offer in offers.take(3)) {
    print('  ${offer.direction} ${offer.amount} @ ${offer.price}');
  }

  // The payment accounts the wallet can send to
  final accounts = await client.getPaymentAccounts();
  print('${accounts.length} payment accounts');
  for (final account in accounts) {
    print('  ${account.accountName}');
  }

  await client.disconnect();
  print('done');
}

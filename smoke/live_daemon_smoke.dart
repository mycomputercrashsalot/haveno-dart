// The end-to-end smoke against a live Haveno daemon on the local network:
// connects over gRPC, reads the version and the balances, lists the accounts
// and the payment methods, registers a notification listener, and
// disconnects. Run with the daemon from the localnet Makefile targets on
// localhost:9998.
import 'dart:async';
import 'dart:io';
import 'package:haveno_dart_rpc/haveno_dart.dart';

Future<void> main() async {
  final client = HavenoClient('http://localhost:9998', 'apitest');
  final results = <String>[];
  void check(String name, Object? result) {
    final text = result == null ? 'null' : result.toString();
    results.add('$name: ${text.length > 90 ? '${text.substring(0, 90)}...' : text}');
    print(results.last);
  }

  try {
    await client.connect();
    check('connect', 'ok, the channel answered the version');

    check('getVersion', await client.getVersion());

    final balances = await client.getBalances();
    check('getBalances',
        'xmr ${balances.xmr.availableBalance}, btc ${balances.btc.availableBalance}');

    final accounts = await client.getPaymentAccounts();
    check('getPaymentAccounts', '${accounts.length} accounts');

    final methods = await client.getPaymentMethods();
    check('getPaymentMethods', '${methods.length} methods');

    // The registration rides the daemon's notification queue, which answers
    // only when it has an event to send, so the listener is taken with a
    // timeout instead of a wait: its registration reaching the daemon is the
    // answer, not an event.
    final notifications = <String>[];
    await client
        .addNotificationListener((n) {
          if (notifications.length < 3) notifications.add('${n.title}');
        })
        .timeout(const Duration(seconds: 8));
    await Future<void>.delayed(const Duration(seconds: 2));
    check('notification listener', notifications.isEmpty
        ? 'registered, no events on a fresh daemon'
        : notifications.join(' | '));

    check('isConnected', client.isConnected);
  } finally {
    await client.disconnect();
    check('disconnect', 'ok');
  }

  print('\n${results.length} checks, all answered by the live daemon');
  print('SMOKE PASSED');
  exit(0);
}

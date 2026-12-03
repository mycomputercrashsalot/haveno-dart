import 'dart:io';
import 'package:haveno_dart_rpc/haveno_dart.dart';

Future<void> main(List<String> args) async {
  final which = args.isEmpty ? 'version' : args[0];
  final client = HavenoClient('http://localhost:9998', 'apitest');
  await client.connect();
  switch (which) {
    case 'version':
      print('version: ${await client.getVersion()}');
    case 'balances':
      final b = await client.getBalances();
      print('xmr: ${b.xmr.availableBalance}, btc: ${b.btc.availableBalance}');
    case 'accounts':
      final a = await client.getPaymentAccounts();
      print('accounts: ${a.length}');
    case 'methods':
      final m = await client.getPaymentMethods();
      print('methods: ${m.length}');
  }
  await client.disconnect();
  exit(0);
}

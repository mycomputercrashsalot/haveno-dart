import 'package:haveno_dart_rpc/haveno_dart.dart';

Future<void> main() async {
  final client = HavenoClient('http://localhost:8080', 'api-password');
  await client.connect();
  print('daemon version: ${await client.getVersion()}');
  print('balances: ${await client.getBalances()}');
  await client.disconnect();
}

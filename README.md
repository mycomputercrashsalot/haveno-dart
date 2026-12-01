# haveno_dart_rpc

A Dart client for [Haveno](https://haveno.exchange), ported from
[haveno-ts](https://github.com/haveno-dex/haveno-ts). Covers the daemon's
full gRPC API, generated from its own protobuf definitions.

```dart
import 'package:haveno_dart_rpc/haveno_dart_rpc.dart';

Future<void> main() async {
  final client = HavenoClient('http://localhost:8080', 'api-password');
  await client.connect();

  print(await client.getVersion());
  print(await client.getBalances());

  await client.disconnect();
}
```

## License

Apache License 2.0.

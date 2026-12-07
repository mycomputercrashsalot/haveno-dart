# haveno_dart_rpc

A Dart client for [Haveno](https://haveno.exchange), ported from
[haveno-ts](https://github.com/haveno-dex/haveno-ts). Covers the daemon's
full gRPC API, generated from its own protobuf definitions.

```dart
import 'package:haveno_dart_rpc/haveno_dart.dart';

Future<void> main() async {
  final client = HavenoClient('http://localhost:8080', 'api-password');
  await client.connect();

  print(await client.getVersion());
  print(await client.getBalances());

  await client.disconnect();
}
```

## Install

```sh
dart pub add haveno_dart_rpc
```

## Documentation

Every method of `HavenoClient` carries a doc comment. The package covers the
daemon's gRPC surface with the same method names as
[haveno-ts](https://github.com/haveno-dex/haveno-ts), so the TypeScript
documentation transfers directly.

The quickstart walks a brand new project to its first call in five minutes:
[example/quickstart.dart](example/quickstart.dart).

## Testing

```sh
dart test
```

The suite covers the client construction, the unit conversions, the task
looper, the error surfaces, the proto serialization round-trips, and the
haveno-ts parity of the method surface.

## License

Apache License 2.0.

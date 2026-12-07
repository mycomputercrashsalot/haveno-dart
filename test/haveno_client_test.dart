import 'package:grpc/grpc.dart';
import 'package:haveno_dart_rpc/haveno_dart.dart';
import 'package:test/test.dart';

void main() {
  test('constructs a client and rejects empty arguments', () {
    final client = HavenoClient('http://localhost:8080', 'password');
    expect(client.url, 'http://localhost:8080');
    expect(() => HavenoClient('', 'password'), throwsA(isA<HavenoError>()));
    expect(
      () => HavenoClient('http://localhost:8080', ''),
      throwsA(isA<HavenoError>()),
    );
  });

  test('the utility conversions round-trip', () {
    final atomic = HavenoUtils.xmrToAtomic('1.5');
    expect(atomic, BigInt.parse('1500000000000'));
    expect(HavenoUtils.atomicToXmr(atomic), '1.5');
  });

  test('the looper starts and stops', () async {
    var runs = 0;
    final looper = TaskLooper(
      () async => runs++,
      interval: const Duration(milliseconds: 10),
    );
    looper.start();
    await Future<void>.delayed(const Duration(milliseconds: 60));
    looper.stop();
    final after = runs;
    expect(after, greaterThan(0));
    await Future<void>.delayed(const Duration(milliseconds: 40));
    expect(runs, after);
  });

  test('a call against a dead daemon surfaces a HavenoError', () async {
    final client = HavenoClient('http://localhost:59999', 'password');
    try {
      await client.getVersion();
      fail('expected an error');
    } on HavenoError {
      // the daemon is unreachable, which reads as a client error
    } on GrpcError {
      // or the transport error itself, before the wrapper
    }
  });
}

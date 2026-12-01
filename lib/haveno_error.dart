/// An error thrown by the Haveno client.
class HavenoError implements Exception {
  /// The gRPC error code, when the error came from a call.
  final int? code;

  /// The message.
  final String message;

  HavenoError(this.message, [this.code]);

  @override
  String toString() => message + (code != null ? ' (code $code)' : '');
}

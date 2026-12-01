/// Utilities shared by the Haveno client.
class HavenoUtils {
  /// The log level: 0 = off, 2 = info, 3 = debug.
  static int logLevel = 0;

  /// Log a message at the given level.
  static void log(int level, String msg) {
    if (logLevel >= level) print(msg);
  }

  /// The number of decimal places Monero amounts carry.
  static const int xmrDecimals = 12;

  /// Convert an atomic amount to a decimal string.
  static String atomicToXmr(BigInt atomic) =>
      (atomic / BigInt.from(10).pow(xmrDecimals)).toString();

  /// Convert a decimal string to an atomic amount.
  static BigInt xmrToAtomic(String amount) {
    final parts = amount.split('.');
    final whole = BigInt.parse(parts[0]);
    var atomic = whole * BigInt.from(10).pow(xmrDecimals);
    if (parts.length > 1) {
      var frac = parts[1];
      if (frac.length > xmrDecimals) frac = frac.substring(0, xmrDecimals);
      frac = frac.padRight(xmrDecimals, '0');
      if (frac.isNotEmpty && BigInt.parse(frac) != BigInt.zero) {
        atomic += BigInt.parse(frac);
      }
    }
    return atomic;
  }
}

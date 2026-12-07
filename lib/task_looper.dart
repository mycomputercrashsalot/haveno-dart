import 'dart:async';

/// Runs a task on an interval until stopped.
class TaskLooper {
  final Future<void> Function() _task;
  final Duration _interval;
  Timer? _timer;
  bool _isStarted = false;

  /// Creates a looper that runs [task] on every [interval] tick.
  TaskLooper(this._task, {Duration interval = const Duration(seconds: 10)})
    : _interval = interval;

  /// Whether the looper is running.
  bool get isStarted => _isStarted;

  /// Start the loop.
  void start() {
    if (_isStarted) return;
    _isStarted = true;
    _run();
  }

  void _run() {
    if (!_isStarted) return;
    _timer = Timer(_interval, () async {
      try {
        await _task();
      } catch (e) {
        // the task runs again on the next tick
      }
      _run();
    });
  }

  /// Stop the loop.
  void stop() {
    _isStarted = false;
    _timer?.cancel();
    _timer = null;
  }
}

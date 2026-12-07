import 'dart:async';
import 'dart:convert';
import 'dart:io';

import 'package:fixnum/fixnum.dart';
import 'package:grpc/grpc.dart';

import 'haveno_error.dart';
import 'haveno_utils.dart';
import 'src/proto/grpc.pbgrpc.dart';
import 'src/proto/pb.pb.dart';

/// A client for the Haveno daemon's gRPC API.
///
/// The client connects to a Haveno daemon over gRPC and exposes its whole
/// surface: accounts, wallets, offers, trades, disputes, connections, and the
/// built-in Monero node. Every call carries the daemon password as call
/// metadata, the way the daemon authenticates.
class HavenoClient {
  static const _fullyInitializedMessage =
      'Application initialized successfully in';
  static const _loginRequiredMessage = 'You must open an account';

  final String _url;
  final String _password;
  final CallOptions _opts;

  ClientChannel? _channel;
  Process? _process;
  bool _processLogging = false;
  String? _appName;
  int? _walletRpcPort;
  bool _connectedToDaemon = false;

  late final GetTradeStatisticsClient _getTradeStatisticsClient;
  late final GetVersionClient _getVersionClient;
  late final AccountClient _accountClient;
  late final XmrConnectionsClient _xmrConnectionsClient;
  late final XmrNodeClient _xmrNodeClient;
  late final DisputeAgentsClient _disputeAgentsClient;
  late final DisputesClient _disputesClient;
  late final WalletsClient _walletsClient;
  late final PriceClient _priceClient;
  late final PaymentAccountsClient _paymentAccountsClient;
  late final OffersClient _offersClient;
  late final TradesClient _tradesClient;
  late final NotificationsClient _notificationsClient;
  late final ShutdownServerClient _shutdownServerClient;

  final List<void Function(NotificationMessage)> _notificationListeners = [];
  StreamSubscription<NotificationMessage>? _notificationSubscription;

  /// Create a client for the daemon at [url] authenticated with [password].
  HavenoClient(this._url, this._password)
    : _opts = CallOptions(metadata: {'password': _password}) {
    if (_url.isEmpty) throw HavenoError('Must provide URL of Haveno daemon');
    if (_password.isEmpty) {
      throw HavenoError('Must provide password of Haveno daemon');
    }
  }

  /// The daemon URL.
  String get url => _url;

  /// Start a Haveno process from [havenoPath] with the command [cmd] and
  /// return a client connected to it at [url].
  ///
  /// The client owns the process: [disconnect] kills it.
  static Future<HavenoClient> startProcess(
    String havenoPath,
    List<String> cmd,
    String url, {
    bool enableLogging = false,
  }) async {
    HavenoUtils.log(2, 'Starting Haveno process: $cmd on proxy url: $url');
    final passwordIdx = cmd.indexOf('--apiPassword');
    if (passwordIdx < 0) {
      throw HavenoError('Must provide API password to start Haveno daemon');
    }
    final password = cmd[passwordIdx + 1];

    final completer = Completer<HavenoClient>();
    final process = await Process.start(
      cmd[0],
      cmd.skip(1).toList(),
      workingDirectory: havenoPath,
    );
    final client = HavenoClient(url, password)
      .._process = process
      .._processLogging = enableLogging;
    final appNameIdx = cmd.indexOf('--appName');
    if (appNameIdx >= 0) client._appName = cmd[appNameIdx + 1];
    final walletRpcPortIdx = cmd.indexOf('--walletRpcBindPort');
    if (walletRpcPortIdx >= 0) {
      client._walletRpcPort = int.parse(cmd[walletRpcPortIdx + 1]);
    }

    var isStarted = false;
    final output = StringBuffer();
    process.stdout
        .transform(const SystemEncoding().decoder)
        .transform(const LineSplitter())
        .listen(
          (line) {
            if (client._processLogging) print(line);
            output.writeln(line);
            if (!isStarted &&
                (line.contains(_fullyInitializedMessage) ||
                    line.contains(_loginRequiredMessage))) {
              isStarted = true;
              if (!completer.isCompleted) completer.complete(client);
            }
            if (line.contains('[HavenoDaemonMain] ERROR') && !isStarted) {
              process.kill();
              if (!completer.isCompleted) {
                completer.completeError(HavenoError(line));
              }
            }
          },
          onDone: () {
            if (!isStarted && !completer.isCompleted) {
              completer.completeError(
                HavenoError('Haveno process terminated\n\n$output'),
              );
            }
          },
        );
    process.stderr.transform(const SystemEncoding().decoder).listen((data) {
      if (enableLogging) stderr.write(data);
    });

    final started = await completer.future.timeout(
      const Duration(minutes: 5),
      onTimeout: () =>
          throw HavenoError('Haveno process did not initialize\n\n$output'),
    );
    return started;
  }

  /// The process running the daemon, when this client started it.
  Process? get process => _process;

  /// The wallet RPC port of the started daemon, when it declares one.
  int? get walletRpcPort => _walletRpcPort;

  /// The name of the application the daemon runs as.
  String? get appName => _appName;

  Future<ClientChannel> _ensureChannel() async {
    if (_channel != null) return _channel!;
    final uri = Uri.parse(_url);
    _channel = ClientChannel(
      uri.host,
      port: uri.hasPort ? uri.port : 50051,
      options: ChannelOptions(
        credentials: uri.scheme == 'https'
            ? ChannelCredentials.secure()
            : ChannelCredentials.insecure(),
      ),
    );
    _getTradeStatisticsClient = GetTradeStatisticsClient(_channel!);
    _getVersionClient = GetVersionClient(_channel!);
    _accountClient = AccountClient(_channel!);
    _xmrConnectionsClient = XmrConnectionsClient(_channel!);
    _xmrNodeClient = XmrNodeClient(_channel!);
    _disputeAgentsClient = DisputeAgentsClient(_channel!);
    _disputesClient = DisputesClient(_channel!);
    _walletsClient = WalletsClient(_channel!);
    _priceClient = PriceClient(_channel!);
    _paymentAccountsClient = PaymentAccountsClient(_channel!);
    _offersClient = OffersClient(_channel!);
    _tradesClient = TradesClient(_channel!);
    _notificationsClient = NotificationsClient(_channel!);
    _shutdownServerClient = ShutdownServerClient(_channel!);
    return _channel!;
  }

  /// Connect to the daemon and register the notification listener.
  Future<void> connect() async {
    await _ensureChannel();
    await _updateNotificationListenerRegistration();
    _connectedToDaemon = true;
  }

  /// Disconnect from the daemon and kill the process if this client owns it.
  Future<void> disconnect() async {
    _connectedToDaemon = false;
    // The notification stream has to close before the channel, because a
    // channel shutdown waits for its open streams and the listener's stream
    // never ends on its own.
    if (_notificationSubscription != null) {
      await _notificationSubscription!.cancel();
      _notificationSubscription = null;
    }
    if (_channel != null) {
      await _channel!.shutdown();
      _channel = null;
    }
    if (_process != null) {
      _process!.kill();
      _process = null;
    }
  }

  /// Whether the client is connected to the daemon.
  bool get isConnected => _connectedToDaemon;

  /// Whether the daemon is reachable.
  Future<bool> isConnectedToMonero() async {
    try {
      await getVersion();
      _connectedToDaemon = true;
      return true;
    } catch (e) {
      return false;
    }
  }

  /// Deprecated alias of [isConnectedToMonero].
  @Deprecated('Use isConnectedToMonero instead')
  Future<bool> isConnectedToDaemon() async => isConnectedToMonero();

  /// Wait until the daemon app is initialized, polling on an interval.
  Future<void> awaitAppInitialized([
    Duration interval = const Duration(seconds: 5),
  ]) async {
    await _ensureChannel();
    while (!await isAppInitialized()) {
      await Future<void>.delayed(interval);
    }
  }

  // ---------------------------------------------------------------------
  // Version
  // ---------------------------------------------------------------------

  /// Get the daemon's version.
  Future<String> getVersion() async {
    try {
      await _ensureChannel();
      return (await _getVersionClient.getVersion(
        GetVersionRequest(),
        options: _opts,
      )).version;
    } on GrpcError catch (e) {
      throw HavenoError(e.message ?? e.toString(), e.code);
    }
  }

  // ---------------------------------------------------------------------
  // Account
  // ---------------------------------------------------------------------

  /// Check whether the application is fully initialized with an account and
  /// a connection to the Haveno network.
  Future<bool> isAppInitialized() async {
    try {
      await _ensureChannel();
      return (await _accountClient.isAppInitialized(
        IsAppInitializedRequest(),
        options: _opts,
      )).isAppInitialized;
    } on GrpcError catch (e) {
      throw HavenoError(e.message ?? e.toString(), e.code);
    }
  }

  /// Create an account, optionally restoring a wallet from [seed] from
  /// [restoreHeight] or [restoreDate] (YYYY-MM-DD).
  Future<void> createAccount(
    String password, {
    String? seed,
    int? restoreHeight,
    String? restoreDate,
  }) async {
    try {
      await _ensureChannel();
      if (seed != null || restoreHeight != null || restoreDate != null) {
        if (seed == null || seed.trim().isEmpty) {
          throw HavenoError('Wallet seed is required');
        }
        final validated = _validateRestorePoint(restoreHeight, restoreDate);
        final request = CreateAccountFromSeedRequest()
          ..password = password
          ..seed = seed;
        if (restoreHeight != null) request.restoreHeight = Int64(restoreHeight);
        if (validated != null) request.restoreDate = validated;
        await _accountClient.createAccountFromSeed(request, options: _opts);
      } else {
        await _accountClient.createAccount(
          CreateAccountRequest()..password = password,
          options: _opts,
        );
      }
      await awaitAppInitialized();
    } on GrpcError catch (e) {
      throw HavenoError(e.message ?? e.toString(), e.code);
    }
  }

  /// Open the existing Haveno account.
  Future<void> openAccount(String password) async {
    try {
      await _ensureChannel();
      await _accountClient.openAccount(
        OpenAccountRequest()..password = password,
        options: _opts,
      );
      await awaitAppInitialized();
    } on GrpcError catch (e) {
      throw HavenoError(e.message ?? e.toString(), e.code);
    }
  }

  /// Change the account password.
  Future<void> changePassword(String oldPassword, String newPassword) async {
    try {
      await _ensureChannel();
      await _accountClient.changePassword(
        ChangePasswordRequest()
          ..oldPassword = oldPassword
          ..newPassword = newPassword,
        options: _opts,
      );
    } on GrpcError catch (e) {
      throw HavenoError(e.message ?? e.toString(), e.code);
    }
  }

  /// Close the currently open account.
  Future<void> closeAccount() async {
    try {
      await _ensureChannel();
      await _accountClient.closeAccount(CloseAccountRequest(), options: _opts);
    } on GrpcError catch (e) {
      throw HavenoError(e.message ?? e.toString(), e.code);
    }
  }

  /// Permanently delete the Haveno account.
  Future<void> deleteAccount() async {
    try {
      await _ensureChannel();
      await _accountClient.deleteAccount(
        DeleteAccountRequest(),
        options: _opts,
      );
    } on GrpcError catch (e) {
      throw HavenoError(e.message ?? e.toString(), e.code);
    }
  }

  /// Check whether an account exists.
  Future<bool> accountExists() async {
    try {
      await _ensureChannel();
      return (await _accountClient.accountExists(
        AccountExistsRequest(),
        options: _opts,
      )).accountExists;
    } on GrpcError catch (e) {
      throw HavenoError(e.message ?? e.toString(), e.code);
    }
  }

  /// Check whether the account is open.
  Future<bool> isAccountOpen() async {
    try {
      await _ensureChannel();
      return (await _accountClient.isAccountOpen(
        IsAccountOpenRequest(),
        options: _opts,
      )).isAccountOpen;
    } on GrpcError catch (e) {
      throw HavenoError(e.message ?? e.toString(), e.code);
    }
  }

  /// Restore the account from a backup in [zipBytes], in chunks.
  Future<void> restoreAccount(
    List<int> zipBytes, {
    int chunkSize = 262144,
  }) async {
    try {
      await _ensureChannel();
      final totalLength = zipBytes.length;
      for (var offset = 0; offset < totalLength; offset += chunkSize) {
        final end = (offset + chunkSize).clamp(0, totalLength);
        final hasMore = end < totalLength;
        final request = RestoreAccountRequest()
          ..zipBytes = zipBytes.sublist(offset, end)
          ..offset = Int64(offset)
          ..totalLength = Int64(totalLength)
          ..hasMore = hasMore;
        await _accountClient.restoreAccount(request, options: _opts);
      }
      await awaitAppInitialized();
    } on GrpcError catch (e) {
      throw HavenoError(e.message ?? e.toString(), e.code);
    }
  }

  /// Backup the account, which the daemon streams in chunks.
  ///
  /// Collect the replies and concatenate their [BackupAccountReply.zipBytes]
  /// to assemble the full backup.
  ResponseStream<BackupAccountReply> backupAccount() {
    _ensureChannel();
    return _accountClient.backupAccount(BackupAccountRequest(), options: _opts);
  }

  /// Restore the Monero wallet from a seed phrase.
  Future<void> restoreXmrWalletFromSeed({
    String? seed,
    int? restoreHeight,
    String? restoreDate,
  }) async {
    try {
      await _ensureChannel();
      if (seed == null || seed.trim().isEmpty) {
        throw HavenoError('Wallet seed is required');
      }
      final validated = _validateRestorePoint(restoreHeight, restoreDate);
      final request = RestoreXmrWalletFromSeedRequest()..seed = seed;
      if (restoreHeight != null) request.restoreHeight = Int64(restoreHeight);
      if (validated != null) request.restoreDate = validated;
      await _accountClient.restoreXmrWalletFromSeed(request, options: _opts);
    } on GrpcError catch (e) {
      throw HavenoError(e.message ?? e.toString(), e.code);
    }
  }

  String? _validateRestorePoint(int? restoreHeight, String? restoreDate) {
    if (restoreHeight != null && restoreDate != null) {
      throw HavenoError('Only one of restoreHeight or restoreDate can be set');
    }
    return restoreDate;
  }

  // ---------------------------------------------------------------------
  // Connections
  // ---------------------------------------------------------------------

  /// Add a Monero connection, from a URL string or a [UrlConnection].
  Future<void> addMoneroConnection(Object connection) async {
    try {
      await _ensureChannel();
      final request = AddConnectionRequest()
        ..connection = connection is UrlConnection
            ? connection
            : (UrlConnection()..url = connection as String);
      await _xmrConnectionsClient.addConnection(request, options: _opts);
    } on GrpcError catch (e) {
      throw HavenoError(e.message ?? e.toString(), e.code);
    }
  }

  /// Deprecated alias of [addMoneroConnection].
  @Deprecated('Use addMoneroConnection instead')
  Future<void> addConnection(Object connection) async =>
      addMoneroConnection(Object);

  /// Remove a Monero connection by URL.
  Future<void> removeMoneroConnection(String url) async {
    try {
      await _ensureChannel();
      await _xmrConnectionsClient.removeConnection(
        RemoveConnectionRequest()..url = url,
        options: _opts,
      );
    } on GrpcError catch (e) {
      throw HavenoError(e.message ?? e.toString(), e.code);
    }
  }

  /// Deprecated alias of [removeMoneroConnection].
  @Deprecated('Use removeMoneroConnection instead')
  Future<void> removeConnection(String url) async =>
      removeMoneroConnection(url);

  /// Get the current Monero connection.
  Future<UrlConnection> getMoneroConnection() async {
    try {
      await _ensureChannel();
      return (await _xmrConnectionsClient.getConnection(
        GetConnectionRequest(),
        options: _opts,
      )).connection;
    } on GrpcError catch (e) {
      throw HavenoError(e.message ?? e.toString(), e.code);
    }
  }

  /// Deprecated alias of [getMoneroConnection].
  @Deprecated('Use getMoneroConnection instead')
  Future<UrlConnection> getConnection() async => getMoneroConnection();

  /// Get all configured Monero connections.
  Future<List<UrlConnection>> getMoneroConnections() async {
    try {
      await _ensureChannel();
      return (await _xmrConnectionsClient.getConnections(
        GetConnectionsRequest(),
        options: _opts,
      )).connections;
    } on GrpcError catch (e) {
      throw HavenoError(e.message ?? e.toString(), e.code);
    }
  }

  /// Deprecated alias of [getMoneroConnections].
  @Deprecated('Use getMoneroConnections instead')
  Future<List<UrlConnection>> getConnections() async => getMoneroConnections();

  /// Set the current Monero connection, by URL or [UrlConnection].
  Future<void> setMoneroConnection(Object? connection) async {
    try {
      await _ensureChannel();
      final request = SetConnectionRequest();
      if (connection is UrlConnection) {
        request.connection = connection;
      } else if (connection is String) {
        request.url = connection;
      }
      await _xmrConnectionsClient.setConnection(request, options: _opts);
    } on GrpcError catch (e) {
      throw HavenoError(e.message ?? e.toString(), e.code);
    }
  }

  /// Deprecated alias of [setMoneroConnection].
  @Deprecated('Use setMoneroConnection instead')
  Future<void> setConnection(Object? connection) async =>
      setMoneroConnection(connection);

  /// Check the current Monero connection.
  Future<UrlConnection> checkMoneroConnection() async {
    try {
      await _ensureChannel();
      return (await _xmrConnectionsClient.checkConnection(
        CheckConnectionRequest(),
        options: _opts,
      )).connection;
    } on GrpcError catch (e) {
      throw HavenoError(e.message ?? e.toString(), e.code);
    }
  }

  /// Deprecated alias of [checkMoneroConnection].
  @Deprecated('Use checkMoneroConnection instead')
  Future<UrlConnection> checkConnection() async => checkMoneroConnection();

  /// Get the best available Monero connection.
  Future<UrlConnection> getBestConnection() async {
    try {
      await _ensureChannel();
      return (await _xmrConnectionsClient.getBestConnection(
        GetBestConnectionRequest(),
        options: _opts,
      )).connection;
    } on GrpcError catch (e) {
      throw HavenoError(e.message ?? e.toString(), e.code);
    }
  }

  /// Set whether to switch connections automatically.
  Future<void> setAutoSwitch(bool autoSwitch) async {
    try {
      await _ensureChannel();
      await _xmrConnectionsClient.setAutoSwitch(
        SetAutoSwitchRequest()..autoSwitch = autoSwitch,
        options: _opts,
      );
    } on GrpcError catch (e) {
      throw HavenoError(e.message ?? e.toString(), e.code);
    }
  }

  /// Get whether connections switch automatically.
  Future<bool> getAutoSwitch() async {
    try {
      await _ensureChannel();
      return (await _xmrConnectionsClient.getAutoSwitch(
        GetAutoSwitchRequest(),
        options: _opts,
      )).autoSwitch;
    } on GrpcError catch (e) {
      throw HavenoError(e.message ?? e.toString(), e.code);
    }
  }

  // ---------------------------------------------------------------------
  // The built-in Monero node
  // ---------------------------------------------------------------------

  /// Check whether the built-in Monero node is online.
  Future<bool> isMoneroNodeOnline() async {
    try {
      await _ensureChannel();
      return (await _xmrNodeClient.isXmrNodeOnline(
        IsXmrNodeOnlineRequest(),
        options: _opts,
      )).isRunning;
    } on GrpcError catch (e) {
      throw HavenoError(e.message ?? e.toString(), e.code);
    }
  }

  /// Deprecated alias of [isMoneroNodeOnline].
  @Deprecated('Use isMoneroNodeOnline instead')
  Future<bool> isXmrNodeOnline() async => isMoneroNodeOnline();

  /// Get the settings of the built-in Monero node.
  Future<XmrNodeSettings> getMoneroNodeSettings() async {
    try {
      await _ensureChannel();
      return (await _xmrNodeClient.getXmrNodeSettings(
        GetXmrNodeSettingsRequest(),
        options: _opts,
      )).settings;
    } on GrpcError catch (e) {
      throw HavenoError(e.message ?? e.toString(), e.code);
    }
  }

  /// Deprecated alias of [getMoneroNodeSettings].
  @Deprecated('Use getMoneroNodeSettings instead')
  Future<XmrNodeSettings> getXmrNodeSettings() async => getMoneroNodeSettings();

  /// Start the built-in Monero node with the given settings.
  Future<void> startMoneroNode(XmrNodeSettings settings) async {
    try {
      await _ensureChannel();
      await _xmrNodeClient.startXmrNode(
        StartXmrNodeRequest()..settings = settings,
        options: _opts,
      );
    } on GrpcError catch (e) {
      throw HavenoError(e.message ?? e.toString(), e.code);
    }
  }

  /// Deprecated alias of [startMoneroNode].
  @Deprecated('Use startMoneroNode instead')
  Future<void> startXmrNode(XmrNodeSettings settings) async =>
      startMoneroNode(settings);

  /// Stop the built-in Monero node.
  Future<void> stopMoneroNode() async {
    try {
      await _ensureChannel();
      await _xmrNodeClient.stopXmrNode(StopXmrNodeRequest(), options: _opts);
    } on GrpcError catch (e) {
      throw HavenoError(e.message ?? e.toString(), e.code);
    }
  }

  /// Deprecated alias of [stopMoneroNode].
  @Deprecated('Use stopMoneroNode instead')
  Future<void> stopXmrNode() async => stopMoneroNode();

  // ---------------------------------------------------------------------
  // Dispute agents
  // ---------------------------------------------------------------------

  /// Register a dispute agent of the given type.
  Future<void> registerDisputeAgent(
    String disputeAgentType,
    String registrationKey,
  ) async {
    try {
      await _ensureChannel();
      await _disputeAgentsClient.registerDisputeAgent(
        RegisterDisputeAgentRequest()
          ..disputeAgentType = disputeAgentType
          ..registrationKey = registrationKey,
        options: _opts,
      );
    } on GrpcError catch (e) {
      throw HavenoError(e.message ?? e.toString(), e.code);
    }
  }

  /// Unregister a dispute agent of the given type.
  Future<void> unregisterDisputeAgent(String disputeAgentType) async {
    try {
      await _ensureChannel();
      await _disputeAgentsClient.unregisterDisputeAgent(
        UnregisterDisputeAgentRequest()..disputeAgentType = disputeAgentType,
        options: _opts,
      );
    } on GrpcError catch (e) {
      throw HavenoError(e.message ?? e.toString(), e.code);
    }
  }

  // ---------------------------------------------------------------------
  // Wallets
  // ---------------------------------------------------------------------

  /// Get the height of the Monero wallet.
  Future<Int64> getWalletHeight() async {
    try {
      await _ensureChannel();
      return (await _walletsClient.getHeight(
        GetWalletHeightRequest(),
        options: _opts,
      )).height;
    } on GrpcError catch (e) {
      throw HavenoError(e.message ?? e.toString(), e.code);
    }
  }

  /// Get the wallet heights: the height of the Monero wallet and the height
  /// of the chain, in one reply.
  Future<GetWalletHeightReply> getWalletHeights() async {
    try {
      await _ensureChannel();
      return await _walletsClient.getHeight(
        GetWalletHeightRequest(),
        options: _opts,
      );
    } on GrpcError catch (e) {
      throw HavenoError(e.message ?? e.toString(), e.code);
    }
  }

  /// Get the balances of the wallets.
  Future<BalancesInfo> getBalances() async {
    try {
      await _ensureChannel();
      return (await _walletsClient.getBalances(
        GetBalancesRequest(),
        options: _opts,
      )).balances;
    } on GrpcError catch (e) {
      throw HavenoError(e.message ?? e.toString(), e.code);
    }
  }

  /// Get a new subaddress in the Monero wallet.
  Future<String> getXmrNewSubaddress() async {
    try {
      await _ensureChannel();
      return (await _walletsClient.getXmrNewSubaddress(
        GetXmrNewSubaddressRequest(),
        options: _opts,
      )).subaddress;
    } on GrpcError catch (e) {
      throw HavenoError(e.message ?? e.toString(), e.code);
    }
  }

  /// Get the seed phrase of the Monero wallet.
  Future<String> getXmrSeed() async {
    try {
      await _ensureChannel();
      return (await _walletsClient.getXmrSeed(
        GetXmrSeedRequest(),
        options: _opts,
      )).seed;
    } on GrpcError catch (e) {
      throw HavenoError(e.message ?? e.toString(), e.code);
    }
  }

  /// Get the primary address of the Monero wallet.
  Future<String> getXmrPrimaryAddress() async {
    try {
      await _ensureChannel();
      return (await _walletsClient.getXmrPrimaryAddress(
        GetXmrPrimaryAddressRequest(),
        options: _opts,
      )).primaryAddress;
    } on GrpcError catch (e) {
      throw HavenoError(e.message ?? e.toString(), e.code);
    }
  }

  /// Get the transactions of the Monero wallet.
  Future<List<XmrTx>> getXmrTxs() async {
    try {
      await _ensureChannel();
      return (await _walletsClient.getXmrTxs(
        GetXmrTxsRequest(),
        options: _opts,
      )).txs;
    } on GrpcError catch (e) {
      throw HavenoError(e.message ?? e.toString(), e.code);
    }
  }

  /// Get the Monero transaction with the given hash, or null if the wallet
  /// does not hold it.
  Future<XmrTx?> getXmrTx(String txHash) async {
    final txs = await getXmrTxs();
    for (final tx in txs) {
      if (tx.hash == txHash) return tx;
    }
    return null;
  }

  /// Create a transaction sending funds from the Monero wallet.
  Future<XmrTx> createXmrTx(List<XmrDestination> destinations) async {
    try {
      await _ensureChannel();
      return (await _walletsClient.createXmrTx(
        CreateXmrTxRequest()..destinations.addAll(destinations),
        options: _opts,
      )).tx;
    } on GrpcError catch (e) {
      throw HavenoError(e.message ?? e.toString(), e.code);
    }
  }

  /// Create transactions sweeping all unlocked funds from the Monero wallet.
  Future<List<XmrTx>> createXmrSweepTxs(String address) async {
    try {
      await _ensureChannel();
      return (await _walletsClient.createXmrSweepTxs(
        CreateXmrSweepTxsRequest()..address = address,
        options: _opts,
      )).txs;
    } on GrpcError catch (e) {
      throw HavenoError(e.message ?? e.toString(), e.code);
    }
  }

  /// Relay previously created transactions.
  Future<List<String>> relayXmrTxs(List<String> metadatas) async {
    try {
      await _ensureChannel();
      return (await _walletsClient.relayXmrTxs(
        RelayXmrTxsRequest()..metadatas.addAll(metadatas),
        options: _opts,
      )).hashes;
    } on GrpcError catch (e) {
      throw HavenoError(e.message ?? e.toString(), e.code);
    }
  }

  // ---------------------------------------------------------------------
  // Prices
  // ---------------------------------------------------------------------

  /// Get the current market price per 1 XMR in the given asset.
  ///
  /// Returns null when the asset has no price available.
  Future<double?> getPrice(String assetCode) async {
    try {
      await _ensureChannel();
      return (await _priceClient.getMarketPrice(
        MarketPriceRequest()..currencyCode = assetCode,
        options: _opts,
      )).price;
    } on GrpcError catch (e) {
      final message = e.message ?? e.toString();
      if (message.contains('not found') || message.contains('not available')) {
        return null;
      }
      throw HavenoError(message, e.code);
    }
  }

  /// Get the current market prices of all assets.
  Future<List<MarketPriceInfo>> getPrices() async {
    try {
      await _ensureChannel();
      return (await _priceClient.getMarketPrices(
        MarketPricesRequest(),
        options: _opts,
      )).marketPrice;
    } on GrpcError catch (e) {
      throw HavenoError(e.message ?? e.toString(), e.code);
    }
  }

  /// Get the market depth of the given asset.
  Future<MarketDepthInfo> getMarketDepth(String assetCode) async {
    try {
      await _ensureChannel();
      return (await _priceClient.getMarketDepth(
        MarketDepthRequest()..currencyCode = assetCode,
        options: _opts,
      )).marketDepth;
    } on GrpcError catch (e) {
      throw HavenoError(e.message ?? e.toString(), e.code);
    }
  }

  /// Get all asset codes that have price information.
  Future<List<String>> getPricedAssetCodes() async {
    final assetCodes = <String>[];
    for (final price in await getPrices()) {
      assetCodes.add(price.currencyCode);
    }
    return assetCodes;
  }

  // ---------------------------------------------------------------------
  // Payment accounts
  // ---------------------------------------------------------------------

  /// Get the supported payment methods.
  Future<List<PaymentMethod>> getPaymentMethods() async {
    try {
      await _ensureChannel();
      return (await _paymentAccountsClient.getPaymentMethods(
        GetPaymentMethodsRequest(),
        options: _opts,
      )).paymentMethods;
    } on GrpcError catch (e) {
      throw HavenoError(e.message ?? e.toString(), e.code);
    }
  }

  /// Get a payment account form for the given payment method id.
  Future<PaymentAccountForm> getPaymentAccountForm(
    String paymentMethodId,
  ) async {
    try {
      await _ensureChannel();
      return (await _paymentAccountsClient.getPaymentAccountForm(
        GetPaymentAccountFormRequest()..paymentMethodId = paymentMethodId,
        options: _opts,
      )).paymentAccountForm;
    } on GrpcError catch (e) {
      throw HavenoError(e.message ?? e.toString(), e.code);
    }
  }

  /// Create a payment account from a completed form.
  /// Validate a field of a payment account form.
  Future<void> validateFormField(
    PaymentAccountForm form,
    PaymentAccountFormField_FieldId fieldId,
    String value,
  ) async {
    try {
      await _ensureChannel();
      final request = ValidateFormFieldRequest()
        ..form = form
        ..fieldId = fieldId
        ..value = value;
      await _paymentAccountsClient.validateFormField(request, options: _opts);
    } on GrpcError catch (e) {
      throw HavenoError(e.message ?? e.toString(), e.code);
    }
  }

  /// Create a payment account from a completed form.
  Future<PaymentAccount> createPaymentAccount(PaymentAccountForm form) async {
    try {
      await _ensureChannel();
      return (await _paymentAccountsClient.createPaymentAccount(
        CreatePaymentAccountRequest()..paymentAccountForm = form,
        options: _opts,
      )).paymentAccount;
    } on GrpcError catch (e) {
      throw HavenoError(e.message ?? e.toString(), e.code);
    }
  }

  /// Get all payment accounts of this user.
  Future<List<PaymentAccount>> getPaymentAccounts() async {
    try {
      await _ensureChannel();
      return (await _paymentAccountsClient.getPaymentAccounts(
        GetPaymentAccountsRequest(),
        options: _opts,
      )).paymentAccounts;
    } on GrpcError catch (e) {
      throw HavenoError(e.message ?? e.toString(), e.code);
    }
  }

  /// Get the payment account with the given id.
  ///
  /// Throws [HavenoError] if no payment account with the id exists.
  Future<PaymentAccount> getPaymentAccount(String paymentAccountId) async {
    final paymentAccounts = await getPaymentAccounts();
    for (final paymentAccount in paymentAccounts) {
      if (paymentAccount.id == paymentAccountId) return paymentAccount;
    }
    throw HavenoError('No payment account with id $paymentAccountId');
  }

  /// Create a crypto currency payment account.
  Future<PaymentAccount> createCryptoPaymentAccount(
    String accountName,
    String assetCode,
    String address, {
    bool tradeInstant = false,
  }) async {
    try {
      await _ensureChannel();
      return (await _paymentAccountsClient.createCryptoCurrencyPaymentAccount(
        CreateCryptoCurrencyPaymentAccountRequest()
          ..accountName = accountName
          ..currencyCode = assetCode
          ..address = address
          ..tradeInstant = tradeInstant,
        options: _opts,
      )).paymentAccount;
    } on GrpcError catch (e) {
      throw HavenoError(e.message ?? e.toString(), e.code);
    }
  }

  /// Deprecated alias of [createCryptoPaymentAccount].
  @Deprecated('Use createCryptoPaymentAccount instead')
  Future<PaymentAccount> createCryptoCurrencyPaymentAccount(
    String accountName,
    String assetCode,
    String address, {
    bool tradeInstant = false,
  }) async => createCryptoPaymentAccount(
    accountName,
    assetCode,
    address,
    tradeInstant: tradeInstant,
  );

  /// Get the payment account payload fields of an account.
  Future<List<PaymentAccountFormField>> getPaymentAccountPayloadForm(
    PaymentAccount account,
  ) async {
    try {
      await _ensureChannel();
      return (await _paymentAccountsClient.getPaymentAccountForm(
        GetPaymentAccountFormRequest()
          ..paymentMethodId = account.paymentMethod.id
          ..paymentAccountPayload = account.paymentAccountPayload,
        options: _opts,
      )).paymentAccountForm.fields;
    } on GrpcError catch (e) {
      throw HavenoError(e.message ?? e.toString(), e.code);
    }
  }

  /// Delete a payment account.
  Future<void> deletePaymentAccount(String accountName) async {
    try {
      await _ensureChannel();
      await _paymentAccountsClient.deletePaymentAccount(
        DeletePaymentAccountRequest()..paymentAccountId = accountName,
        options: _opts,
      );
    } on GrpcError catch (e) {
      throw HavenoError(e.message ?? e.toString(), e.code);
    }
  }

  // ---------------------------------------------------------------------
  // Offers
  // ---------------------------------------------------------------------

  /// Post an offer with the given [config].
  Future<OfferInfo> postOffer(PostOfferConfig config) async {
    try {
      await _ensureChannel();
      final request = PostOfferRequest();
      if (config.direction != null) {
        request.direction = config.direction == OfferDirection.BUY
            ? 'buy'
            : 'sell';
      }
      if (config.amount != null) {
        request.amount = Int64.parseInt(config.amount.toString());
        request.minAmount = Int64.parseInt(config.amount.toString());
      }
      if (config.minAmount != null) {
        request.minAmount = Int64.parseInt(config.minAmount.toString());
      }
      if (config.assetCode != null) request.currencyCode = config.assetCode!;
      if (config.paymentAccountId != null) {
        request.paymentAccountId = config.paymentAccountId!;
      }
      if (config.securityDepositPct != null) {
        request.securityDepositPct = config.securityDepositPct!;
      }
      request.useMarketBasedPrice = config.price == null;
      if (config.price != null) request.price = config.price.toString();
      if (config.marketPriceMarginPct != null) {
        request.marketPriceMarginPct = config.marketPriceMarginPct!;
      }
      if (config.triggerPrice != null) {
        request.triggerPrice = config.triggerPrice.toString();
      }
      if (config.reserveExactAmount == true) {
        request.reserveExactAmount = true;
      }
      if (config.isPrivateOffer == true) request.isPrivateOffer = true;
      if (config.buyerAsTakerWithoutDeposit == true) {
        request.buyerAsTakerWithoutDeposit = true;
      }
      if (config.requireSignedTaker != null) {
        request.requireSignedTaker = config.requireSignedTaker!;
      }
      if (config.extraInfo != null) request.extraInfo = config.extraInfo!;
      if (config.sourceOfferId != null) {
        request.sourceOfferId = config.sourceOfferId!;
      }
      return (await _offersClient.postOffer(request, options: _opts)).offer;
    } on GrpcError catch (e) {
      throw HavenoError(e.message ?? e.toString(), e.code);
    }
  }

  /// Edit a posted offer with the given [config].
  Future<void> editOffer(EditOfferConfig config) async {
    try {
      await _ensureChannel();
      final request = EditOfferRequest()..offerId = config.offerId;
      if (config.assetCode != null) request.currencyCode = config.assetCode!;
      if (config.paymentAccountId != null) {
        request.paymentAccountId = config.paymentAccountId!;
      }
      if (config.price != null) request.price = config.price.toString();
      if (config.marketPriceMarginPct != null) {
        request.marketPriceMarginPct = config.marketPriceMarginPct!;
      }
      if (config.triggerPrice != null) {
        request.triggerPrice = config.triggerPrice.toString();
      }
      if (config.extraInfo != null) request.extraInfo = config.extraInfo!;
      await _offersClient.editOffer(request, options: _opts);
    } on GrpcError catch (e) {
      throw HavenoError(e.message ?? e.toString(), e.code);
    }
  }

  /// Deactivate an offer.
  Future<void> deactivateOffer(String offerId) async {
    try {
      await _ensureChannel();
      await _offersClient.deactivateOffer(
        DeactivateOfferRequest()..offerId = offerId,
        options: _opts,
      );
    } on GrpcError catch (e) {
      throw HavenoError(e.message ?? e.toString(), e.code);
    }
  }

  /// Activate an offer.
  Future<void> activateOffer(String offerId) async {
    try {
      await _ensureChannel();
      await _offersClient.activateOffer(
        ActivateOfferRequest()..offerId = offerId,
        options: _opts,
      );
    } on GrpcError catch (e) {
      throw HavenoError(e.message ?? e.toString(), e.code);
    }
  }

  /// Remove a posted offer, releasing its reserved funds.
  Future<void> removeOffer(String offerId) async {
    try {
      await _ensureChannel();
      await _offersClient.cancelOffer(
        CancelOfferRequest()..id = offerId,
        options: _opts,
      );
    } on GrpcError catch (e) {
      throw HavenoError(e.message ?? e.toString(), e.code);
    }
  }

  /// Take an offer.
  Future<TradeInfo> takeOffer(String offerId, String paymentAccountId) async {
    try {
      await _ensureChannel();
      return (await _tradesClient.takeOffer(
        TakeOfferRequest()
          ..offerId = offerId
          ..paymentAccountId = paymentAccountId,
        options: _opts,
      )).trade;
    } on GrpcError catch (e) {
      throw HavenoError(e.message ?? e.toString(), e.code);
    }
  }

  /// Get the offer with the given id, or null when this user has no such offer.
  Future<OfferInfo?> getMyOffer(String offerId) async {
    try {
      await _ensureChannel();
      final reply = await _offersClient.getMyOffer(
        GetMyOfferRequest()..id = offerId,
        options: _opts,
      );
      return reply.hasOffer() ? reply.offer : null;
    } on GrpcError catch (e) {
      throw HavenoError(e.message ?? e.toString(), e.code);
    }
  }

  /// Get the user's posted offers for the given asset code and direction.
  Future<List<OfferInfo>> getMyOffers(
    String assetCode, {
    String direction = 'buy',
  }) async {
    try {
      await _ensureChannel();
      return (await _offersClient.getMyOffers(
        GetMyOffersRequest()
          ..direction = direction
          ..currencyCode = assetCode,
        options: _opts,
      )).offers;
    } on GrpcError catch (e) {
      throw HavenoError(e.message ?? e.toString(), e.code);
    }
  }

  /// Get the available offers for the given asset code and direction.
  Future<List<OfferInfo>> getOffers(
    String assetCode, {
    String direction = 'buy',
  }) async {
    try {
      await _ensureChannel();
      return (await _offersClient.getOffers(
        GetOffersRequest()
          ..direction = direction
          ..currencyCode = assetCode,
        options: _opts,
      )).offers;
    } on GrpcError catch (e) {
      throw HavenoError(e.message ?? e.toString(), e.code);
    }
  }

  // ---------------------------------------------------------------------
  /// Send a chat message to the peer of a trade.
  Future<void> sendChatMessage(String tradeId, String message) async {
    try {
      await _ensureChannel();
      final request = SendChatMessageRequest()
        ..tradeId = tradeId
        ..message = message;
      await _tradesClient.sendChatMessage(request, options: _opts);
    } on GrpcError catch (e) {
      throw HavenoError(e.message ?? e.toString(), e.code);
    }
  }

  // Trades
  // ---------------------------------------------------------------------

  /// Get a trade by id.
  Future<TradeInfo> getTrade(String tradeId) async {
    try {
      await _ensureChannel();
      return (await _tradesClient.getTrade(
        GetTradeRequest()..tradeId = tradeId,
        options: _opts,
      )).trade;
    } on GrpcError catch (e) {
      throw HavenoError(e.message ?? e.toString(), e.code);
    }
  }

  /// Get trades, optionally filtered by [category].
  Future<List<TradeInfo>> getTrades([
    GetTradesRequest_Category? category,
  ]) async {
    try {
      await _ensureChannel();
      final request = GetTradesRequest();
      if (category != null) request.category = category;
      return (await _tradesClient.getTrades(request, options: _opts)).trades;
    } on GrpcError catch (e) {
      throw HavenoError(e.message ?? e.toString(), e.code);
    }
  }

  /// Confirm a payment is sent.
  Future<void> confirmPaymentSent(String tradeId) async {
    try {
      await _ensureChannel();
      await _tradesClient.confirmPaymentSent(
        ConfirmPaymentSentRequest()..tradeId = tradeId,
        options: _opts,
      );
    } on GrpcError catch (e) {
      throw HavenoError(e.message ?? e.toString(), e.code);
    }
  }

  /// Confirm a payment is received.
  Future<void> confirmPaymentReceived(String tradeId) async {
    try {
      await _ensureChannel();
      await _tradesClient.confirmPaymentReceived(
        ConfirmPaymentReceivedRequest()..tradeId = tradeId,
        options: _opts,
      );
    } on GrpcError catch (e) {
      throw HavenoError(e.message ?? e.toString(), e.code);
    }
  }

  /// Request that a trade be cancelled.
  Future<void> requestCancelTrade(String tradeId) async {
    try {
      await _ensureChannel();
      await _tradesClient.requestCancelTrade(
        RequestCancelTradeRequest()..tradeId = tradeId,
        options: _opts,
      );
    } on GrpcError catch (e) {
      throw HavenoError(e.message ?? e.toString(), e.code);
    }
  }

  /// Confirm that a trade is cancelled.
  Future<void> confirmCancelTrade(String tradeId) async {
    try {
      await _ensureChannel();
      await _tradesClient.confirmCancelTrade(
        ConfirmCancelTradeRequest()..tradeId = tradeId,
        options: _opts,
      );
    } on GrpcError catch (e) {
      throw HavenoError(e.message ?? e.toString(), e.code);
    }
  }

  /// Decline a trade cancellation request.
  Future<void> declineCancelTrade(String tradeId) async {
    try {
      await _ensureChannel();
      await _tradesClient.declineCancelTrade(
        DeclineCancelTradeRequest()..tradeId = tradeId,
        options: _opts,
      );
    } on GrpcError catch (e) {
      throw HavenoError(e.message ?? e.toString(), e.code);
    }
  }

  /// Complete a trade.
  Future<void> completeTrade(String tradeId) async {
    try {
      await _ensureChannel();
      await _tradesClient.completeTrade(
        CompleteTradeRequest()..tradeId = tradeId,
        options: _opts,
      );
    } on GrpcError catch (e) {
      throw HavenoError(e.message ?? e.toString(), e.code);
    }
  }

  /// Get all trade statistics.
  Future<List<TradeStatistics3>> getTradeStatistics() async {
    try {
      await _ensureChannel();
      return (await _getTradeStatisticsClient.getTradeStatistics(
        GetTradeStatisticsRequest(),
        options: _opts,
      )).tradeStatistics;
    } on GrpcError catch (e) {
      throw HavenoError(e.message ?? e.toString(), e.code);
    }
  }

  // ---------------------------------------------------------------------
  // Disputes
  // ---------------------------------------------------------------------

  /// Get a dispute by trade id.
  Future<Dispute> getDispute(String tradeId) async {
    try {
      await _ensureChannel();
      return (await _disputesClient.getDispute(
        GetDisputeRequest()..tradeId = tradeId,
        options: _opts,
      )).dispute;
    } on GrpcError catch (e) {
      throw HavenoError(e.message ?? e.toString(), e.code);
    }
  }

  /// Get all disputes.
  Future<List<Dispute>> getDisputes() async {
    try {
      await _ensureChannel();
      return (await _disputesClient.getDisputes(
        GetDisputesRequest(),
        options: _opts,
      )).disputes;
    } on GrpcError catch (e) {
      throw HavenoError(e.message ?? e.toString(), e.code);
    }
  }

  /// Open a dispute for a trade.
  Future<void> openDispute(String tradeId) async {
    try {
      await _ensureChannel();
      await _disputesClient.openDispute(
        OpenDisputeRequest()..tradeId = tradeId,
        options: _opts,
      );
    } on GrpcError catch (e) {
      throw HavenoError(e.message ?? e.toString(), e.code);
    }
  }

  /// Resolve a dispute with the given winner.
  Future<void> resolveDispute(
    String tradeId,
    DisputeResult_Winner winner,
  ) async {
    try {
      await _ensureChannel();
      await _disputesClient.resolveDispute(
        ResolveDisputeRequest()
          ..tradeId = tradeId
          ..winner = winner,
        options: _opts,
      );
    } on GrpcError catch (e) {
      throw HavenoError(e.message ?? e.toString(), e.code);
    }
  }

  /// Send a dispute chat message.
  Future<void> sendDisputeChatMessage(
    String disputeId,
    String message,
    List<Attachment> attachments,
  ) async {
    try {
      await _ensureChannel();
      await _disputesClient.sendDisputeChatMessage(
        SendDisputeChatMessageRequest()
          ..disputeId = disputeId
          ..message = message
          ..attachments.addAll(attachments),
        options: _opts,
      );
    } on GrpcError catch (e) {
      throw HavenoError(e.message ?? e.toString(), e.code);
    }
  }

  /// Get the chat messages of a dispute.
  Future<List<ChatMessage>> getChatMessages(String disputeId) async {
    try {
      await _ensureChannel();
      return (await _tradesClient.getChatMessages(
        GetChatMessagesRequest()..tradeId = disputeId,
        options: _opts,
      )).message;
    } on GrpcError catch (e) {
      throw HavenoError(e.message ?? e.toString(), e.code);
    }
  }

  // ---------------------------------------------------------------------
  // Notifications
  // ---------------------------------------------------------------------

  /// Add a notification listener, which receives every notification the
  /// daemon emits while the client is connected.
  Future<void> addNotificationListener(
    void Function(NotificationMessage) listener,
  ) async {
    _notificationListeners.add(listener);
    await _updateNotificationListenerRegistration();
  }

  /// Remove a notification listener.
  Future<void> removeNotificationListener(
    void Function(NotificationMessage) listener,
  ) async {
    _notificationListeners.remove(listener);
    await _updateNotificationListenerRegistration();
  }

  /// Send a notification to the daemon's notification queue.
  Future<void> sendNotification(NotificationMessage notification) async {
    try {
      await _ensureChannel();
      await _notificationsClient.sendNotification(
        SendNotificationRequest()..notification = notification,
        options: _opts,
      );
    } on GrpcError catch (e) {
      throw HavenoError(e.message ?? e.toString(), e.code);
    }
  }

  Future<void> _updateNotificationListenerRegistration() async {
    await _ensureChannel();
    final shouldListen = _notificationListeners.isNotEmpty;
    if (shouldListen && _notificationSubscription == null) {
      final stream = _notificationsClient.registerNotificationListener(
        RegisterNotificationListenerRequest(),
        options: _opts,
      );
      _notificationSubscription = stream.listen(
        _onNotification,
        onError: (Object e) {
          _notificationSubscription = null;
        },
      );
    } else if (!shouldListen && _notificationSubscription != null) {
      await _notificationSubscription!.cancel();
      _notificationSubscription = null;
    }
  }

  void _onNotification(NotificationMessage notification) {
    for (final listener in List.of(_notificationListeners)) {
      listener(notification);
    }
  }

  // ---------------------------------------------------------------------
  // Shutdown
  // ---------------------------------------------------------------------

  /// Shut down the Haveno daemon.
  Future<void> shutdownServer() async {
    try {
      await _ensureChannel();
      await _shutdownServerClient.stop(StopRequest(), options: _opts);
    } on GrpcError catch (e) {
      throw HavenoError(e.message ?? e.toString(), e.code);
    }
  }
}

/// Configuration for posting an offer.
class PostOfferConfig {
  /// The direction of the offer.
  OfferDirection? direction;

  /// The amount to offer, in atomic units.
  BigInt? amount;

  /// The minimum amount to accept, in atomic units.
  BigInt? minAmount;

  /// The asset code to trade.
  String? assetCode;

  /// The payment account to reserve funds from.
  String? paymentAccountId;

  /// The security deposit as a percentage.
  double? securityDepositPct;

  /// A fixed price, or null to use the market price.
  double? price;

  /// The margin from the market price as a percentage.
  double? marketPriceMarginPct;

  /// The price at which the offer triggers.
  double? triggerPrice;

  /// Whether to reserve the exact offer amount.
  bool? reserveExactAmount;

  /// Whether the offer is private.
  bool? isPrivateOffer;

  /// Whether a buyer can take without a deposit.
  bool? buyerAsTakerWithoutDeposit;

  /// Whether the taker must be signed.
  bool? requireSignedTaker;

  /// Extra information shown with the offer.
  String? extraInfo;

  /// The offer id to clone from.
  String? sourceOfferId;
}

/// Configuration for editing an offer.
class EditOfferConfig {
  /// The id of the offer to edit.
  final String offerId;

  /// The asset code to trade.
  final String? assetCode;

  /// The payment account to reserve funds from.
  final String? paymentAccountId;

  /// A fixed price, or null to use the market price.
  final double? price;

  /// The margin from the market price as a percentage.
  final double? marketPriceMarginPct;

  /// The price at which the offer triggers.
  final double? triggerPrice;

  /// Extra information shown with the offer.
  final String? extraInfo;

  /// Creates a config for editing an offer.
  EditOfferConfig({
    required this.offerId,
    this.assetCode,
    this.paymentAccountId,
    this.price,
    this.marketPriceMarginPct,
    this.triggerPrice,
    this.extraInfo,
  });
}

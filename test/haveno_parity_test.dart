import 'package:fixnum/fixnum.dart';
import 'package:haveno_dart_rpc/haveno_dart.dart';
import 'package:haveno_dart_rpc/src/proto/grpc.pb.dart' as grpc;
import 'package:test/test.dart';

void main() {
  group('the serialization of the messages', () {
    test('a payment account round-trips its fields', () {
      final account = PaymentAccount()
        ..id = 'test-id'
        ..accountName = 'test name'
        ..paymentMethod = (PaymentMethod()..id = 'XMR');
      final bytes = account.writeToBuffer();
      final back = PaymentAccount.fromBuffer(bytes);
      expect(back.id, 'test-id');
      expect(back.accountName, 'test name');
      expect(back.paymentMethod.id, 'XMR');
    });

    test('a chat message request round-trips its fields', () {
      final request = SendChatMessageRequest()
        ..tradeId = 'trade-1'
        ..message = 'hello';
      final back = SendChatMessageRequest.fromBuffer(request.writeToBuffer());
      expect(back.tradeId, 'trade-1');
      expect(back.message, 'hello');
    });

    test('a wallet height reply round-trips its fields', () {
      final reply = grpc.GetWalletHeightReply()..height = Int64(123456);
      final back = grpc.GetWalletHeightReply.fromBuffer(reply.writeToBuffer());
      expect(back.height, Int64(123456));
    });

    test('a transaction round-trips its hash and fee', () {
      final tx = XmrTx()
        ..hash = 'abc123'
        ..fee = '1000';
      final back = XmrTx.fromBuffer(tx.writeToBuffer());
      expect(back.hash, 'abc123');
      expect(back.fee, '1000');
    });

    test('an offer round-trips its id and direction', () {
      final offer = OfferInfo()
        ..id = 'offer-1'
        ..direction = 'BUY';
      final back = OfferInfo.fromBuffer(offer.writeToBuffer());
      expect(back.id, 'offer-1');
      expect(back.direction, 'BUY');
    });
  });

  group('the parity surface', () {
    test('the ts reference names exist as methods', () {
      final client = HavenoClient('http://localhost:8080', 'password');
      // the connection family that the ts library names
      expect(client.addMoneroConnection, isA<Function>());
      expect(client.removeMoneroConnection, isA<Function>());
      expect(client.getMoneroConnections, isA<Function>());
      expect(client.getMoneroConnection, isA<Function>());
      expect(client.setMoneroConnection, isA<Function>());
      expect(client.checkMoneroConnection, isA<Function>());
      expect(client.getMoneroNodeSettings, isA<Function>());
      expect(client.isMoneroNodeOnline, isA<Function>());
      expect(client.isConnectedToMonero, isA<Function>());
      expect(client.createCryptoPaymentAccount, isA<Function>());
      // the account, wallet, and chat surface
      expect(client.backupAccount, isA<Function>());
      expect(client.getPaymentAccount, isA<Function>());
      expect(client.getWalletHeights, isA<Function>());
      expect(client.getXmrTx, isA<Function>());
      expect(client.sendChatMessage, isA<Function>());
    });
  });
}

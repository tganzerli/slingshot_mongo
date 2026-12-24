/// Data used as a BSON key or as ObjectId bytes must stay inside its field.
///
/// A key ends at the first NUL and an ObjectId has no length prefix, so a key
/// with a NUL, or an ObjectId longer than 12 bytes, would be read back as
/// fields the caller never wrote. No native library needed.
library;

import 'dart:convert';
import 'dart:typed_data';

import 'package:slingshot_mongo/src/decoder/bson_reader.dart';
import 'package:slingshot_mongo/src/decoder/bson_value.dart';
import 'package:slingshot_mongo/src/decoder/bson_writer.dart';
import 'package:test/test.dart';

/// Fails showing the document that would have been sent.
void _refuses(Map<String, Object?> doc, String message) {
  Object? error;
  String? sent;
  try {
    final bytes = BsonWriter.encodeDocument(doc);
    try {
      sent = '${BsonReader(bytes).readDocument().toMap()}';
    } catch (e) {
      sent = 'unreadable: $e';
    }
  } on ArgumentError catch (e) {
    error = e;
  }
  expect(error, isNotNull, reason: 'encoded; reads back as $sent');
  expect(error.toString(), contains(message));
}

ObjectId _oid(int length) => ObjectId(Uint8List(length));

void main() {
  group('a NUL in a key', () {
    test('of a JSON body cannot add fields', () {
      final body = jsonDecode(r'{"nick\u0000\u0008admin\u0000\u0001\nz": null}')
          as Map<String, Object?>;
      expect(body, hasLength(1));
      _refuses(body, 'NUL character at index 4');
    });

    for (final (name, key, at) in [
      ('alone', '\u0000', 0),
      ('first', '\u0000abc', 0),
      ('in the middle', 'ab\u0000c', 2),
      ('last', 'abc\u0000', 3),
      ('before a non-ASCII character', 'a\u0000é', 1),
      ('after a non-ASCII character', 'é\u0000a', 1),
      ('far after a non-ASCII character', 'chave 中 longa\u0000', 13),
    ]) {
      test('is refused: $name', () {
        _refuses({'ok': 1, key: 2}, 'NUL character at index $at');
      });
    }

    test('is refused at every level, and whatever the value type', () {
      const message = 'NUL character at index 1';
      const key = 'a\u0000b';
      _refuses({
        'd': {key: 1}
      }, message);
      _refuses({
        'd': BsonDocument({key: 1})
      }, message);
      _refuses({
        'l': [
          1,
          {key: 1}
        ]
      }, message);
      for (final value in [
        null,
        's',
        true,
        1,
        1 << 40,
        1.5,
        _oid(12),
        DateTime.utc(2026),
        BsonDocument({}),
        <String, Object?>{},
        Uint8List(1),
        <Object?>[],
      ]) {
        _refuses({key: value}, message);
      }
    });

    test('is not echoed in the message', () {
      expect(
          () => BsonWriter.encodeDocument({'secret\u0000b': 1}),
          throwsA(isA<ArgumentError>().having(
              (e) => e.toString(), 'message', isNot(contains('secret')))));
    });
  });

  group('an ObjectId', () {
    test('with extra bytes cannot add fields', () {
      // What a 40-digit hex id from a URL becomes: 12 bytes, then
      // `08 "admin" 00 01`.
      final bytes = Uint8List.fromList(
          [...List.filled(12, 7), 0x08, ...ascii.encode('admin'), 0, 1]);
      _refuses({'_id': ObjectId(bytes)}, 'must have 12 bytes, got 20');
    });

    for (final length in [0, 11, 13, 24]) {
      test('of $length bytes is refused', () {
        _refuses({'_id': _oid(length)}, 'must have 12 bytes, got $length');
        _refuses({
          'l': [_oid(length)]
        }, 'must have 12 bytes, got $length');
      });
    }
  });

  test('an unsupported value is refused without echoing the key', () {
    for (final doc in <Map<String, Object?>>[
      {'secret\n': Duration.zero},
      {
        'secret': {'secret2': Duration.zero}
      },
      {
        'secret': [Duration.zero]
      },
    ]) {
      expect(
          () => BsonWriter.encodeDocument(doc),
          throwsA(isA<ArgumentError>().having((e) => '$e', 'message',
              allOf(contains('Duration'), isNot(contains('secret'))))));
    }
  });

  test('a NUL inside a String value is still data', () {
    final doc = {'a': 'x\u0000\u0008admin\u0000\u0001', 'é': '\u0000'};
    final back = BsonReader(BsonWriter.encodeDocument(doc)).readDocument();
    expect(back.toMap(), doc);
  });

  test('the writer stays usable after a refusal', () {
    final expected = BsonWriter.encodeDocument({'n': 1});
    _refuses({'pad': 'x' * 5000, 'a\u0000': 1}, 'NUL character');
    expect(BsonWriter.encodeDocument({'n': 1}), expected);
    _refuses({'pad': 'x' * 5000, 'id': _oid(13)}, 'must have 12 bytes');
    expect(BsonWriter.encodeDocument({'n': 1}), expected);
  });
}

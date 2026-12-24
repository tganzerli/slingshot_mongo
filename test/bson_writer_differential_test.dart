/// Differential test of the BSON writer: every case is encoded by the current
/// [BsonWriter] and by the frozen previous writer, and the bytes must be
/// identical. A round-trip cannot
/// catch differences the reader accepts (int32 vs int64, binary subtype), so
/// this compares bytes.
library;

import 'dart:collection';
import 'dart:math';
import 'dart:typed_data';

import 'package:slingshot_mongo/src/decoder/bson_value.dart';
import 'package:slingshot_mongo/src/decoder/bson_writer.dart';
import 'package:test/test.dart';

import 'support/legacy_bson_writer.dart';

void _same(Map<String, Object?> doc, {String? reason}) {
  final legacy = LegacyBsonWriter.encodeDocument(doc);
  final current = BsonWriter.encodeDocument(doc);
  expect(current, equals(legacy), reason: reason ?? '$doc');
}

ObjectId _oid(int seed) =>
    ObjectId(Uint8List.fromList(List.generate(12, (i) => (seed + i) & 0xff)));

/// A map whose iteration encodes another document, to exercise a writer that
/// keeps state across calls: the inner encode runs while the outer one is in
/// progress.
class _ReentrantMap extends MapBase<String, Object?> {
  _ReentrantMap(this._inner);
  final Map<String, Object?> _inner;
  @override
  Object? operator [](Object? key) => _inner[key];
  @override
  void operator []=(String key, Object? value) => _inner[key] = value;
  @override
  void clear() => _inner.clear();
  @override
  Iterable<String> get keys {
    BsonWriter.encodeDocument({'nested': 'call', 'n': 1});
    return _inner.keys;
  }

  @override
  Object? remove(Object? key) => _inner.remove(key);
}

Object? _randomValue(Random r, int depth) {
  final kinds = depth >= 4 ? 10 : 13;
  switch (r.nextInt(kinds)) {
    case 0:
      return null;
    case 1:
      return r.nextBool();
    case 2:
      return r.nextInt(1 << 31) - (1 << 30);
    case 3:
      // Around and beyond the int32 bounds, both signs.
      const edges = [
        -2147483649,
        -2147483648,
        -2147483647,
        2147483646,
        2147483647,
        2147483648,
        9007199254740992,
        -9007199254740992,
      ];
      return edges[r.nextInt(edges.length)] + r.nextInt(3) - 1;
    case 4:
      return r.nextDouble() * 1e6 - 5e5;
    case 5:
      return _randomString(r, ascii: true);
    case 6:
      return _randomString(r, ascii: false);
    case 7:
      return _oid(r.nextInt(256));
    case 8:
      return DateTime.fromMillisecondsSinceEpoch(r.nextInt(1 << 32) * 1000,
          isUtc: r.nextBool());
    case 9:
      return Uint8List.fromList(
          List.generate(r.nextInt(40), (_) => r.nextInt(256)));
    case 10:
      return _randomDoc(r, depth + 1);
    case 11:
      return [
        for (var i = 0; i < r.nextInt(12); i++) _randomValue(r, depth + 1)
      ];
    default:
      return BsonDocument(_randomDoc(r, depth + 1));
  }
}

String _randomString(Random r, {required bool ascii}) {
  final n = r.nextInt(ascii ? 140 : 30);
  final sb = StringBuffer();
  for (var i = 0; i < n; i++) {
    if (ascii || r.nextInt(3) > 0) {
      sb.writeCharCode(0x20 + r.nextInt(0x5f));
    } else {
      const pool = [
        0xe9,
        0xe7,
        0x4e2d,
        0x20ac,
        0x1f600,
        0x10348,
        0x7f,
        0x80,
        0x7ff,
        0x800
      ];
      sb.writeCharCode(pool[r.nextInt(pool.length)]);
    }
  }
  return sb.toString();
}

Map<String, Object?> _randomDoc(Random r, int depth) {
  final doc = <String, Object?>{};
  final n = r.nextInt(depth == 0 ? 14 : 6);
  for (var i = 0; i < n; i++) {
    final key = r.nextInt(5) == 0 ? _randomString(r, ascii: false) : 'k$i';
    doc[key] = _randomValue(r, depth);
  }
  return doc;
}

void main() {
  group('edges', () {
    test('empty document and empty values', () {
      _same({});
      _same({'s': ''});
      _same({'': 'empty key'});
      _same({'b': Uint8List(0)});
      _same({'d': <String, Object?>{}});
      _same({'a': <Object?>[]});
    });

    test('strings: accents, 3-byte, surrogate pairs, boundaries', () {
      _same({'s': 'héllo'});
      _same({'s': '中文字符'});
      _same({'s': 'emoji 😀 and 𐍈'});
      _same({'s': '\u007f\u0080߿ࠀ￿'});
      _same({'s': 'x' * 100 + 'é'});
      _same({'é': 1, 'chave 中': 'v'});
      _same({'s': 'a\u0000b'});
      // Lone surrogates: utf8.encode writes U+FFFD in both writers.
      final lone = String.fromCharCodes([0x61, 0xD800, 0x62]);
      final loneLow = String.fromCharCodes([0xDC00]);
      _same({'s': lone, 't': loneLow});
      _same({lone: 1, loneLow: 'v'});
    });

    test('integers around the int32/int64 boundary', () {
      for (final v in [
        0,
        1,
        -1,
        -2147483648,
        2147483647,
        -2147483649,
        2147483648,
        9007199254740992,
        -9007199254740992,
        9223372036854775807,
        -9223372036854775808,
      ]) {
        _same({'v': v}, reason: '$v');
      }
    });

    test('doubles: NaN, infinities, negative zero', () {
      for (final v in [
        0.0,
        -0.0,
        double.nan,
        double.infinity,
        double.negativeInfinity,
        1.5,
        double.minPositive,
        double.maxFinite
      ]) {
        _same({'v': v}, reason: '$v');
      }
    });

    test('datetime local and UTC, ObjectId, BsonDocument, binary', () {
      _same({'t': DateTime(2026, 11, 10, 9, 30)});
      _same({'t': DateTime.utc(1969, 12, 31, 23, 59, 59, 999)});
      _same({'o': _oid(7)});
      _same({
        'd': BsonDocument({'x': 1, 'y': 'z'})
      });
      _same({'b': Uint8List.fromList(List.generate(300, (i) => i & 0xff))});
    });

    test('nesting five levels deep', () {
      Map<String, Object?> doc = {'leaf': 'x'};
      for (var i = 0; i < 5; i++) {
        doc = {
          'level$i': doc,
          'n': i,
          'arr': [doc, i]
        };
      }
      _same(doc);
    });

    test('arrays of 0, 1 and 1 500 elements, and of documents', () {
      _same({
        'a': [42]
      });
      _same({'a': List.generate(1500, (i) => i)});
      _same({'a': List.generate(1500, (i) => 'v$i')});
      _same({
        'a': [
          for (var i = 0; i < 20; i++) {'i': i, 's': 's$i'}
        ]
      });
    });

    test('document larger than 1 MiB, then a small one', () {
      _same({'big': 'y' * (3 << 20), 'n': 1});
      _same({'small': 1});
      _same({'big': Uint8List(2 << 20)});
      _same({'small': 'after'});
    });

    test('reentrant encode during iteration', () {
      _same(_ReentrantMap({
        'a': 1,
        'b': 'two',
        'c': {'d': 3}
      }));
      _same({
        'outer': _ReentrantMap({'x': 'y'})
      });
    });

    test('YCSB record, as the microbench encodes it', () {
      _same({'_id': 4242, for (var f = 0; f < 10; f++) 'f$f': 'x' * 100});
    });

    // The previous message repeated the key; the current one does not.
    test('unsupported type: same exception type', () {
      Object? legacyError, currentError;
      try {
        LegacyBsonWriter.encodeDocument({'k': Object()});
      } catch (e) {
        legacyError = e;
      }
      try {
        BsonWriter.encodeDocument({'k': Object()});
      } catch (e) {
        currentError = e;
      }
      expect(currentError, isA<ArgumentError>());
      expect(legacyError, isA<ArgumentError>());
      // The writer stays usable after a failed encode.
      _same({'after': 'failure'});
    });

    test('failure deep in a filled buffer leaves no residue', () {
      final failing = <Map<String, Object?>>[
        {
          'a': 'x' * 5000,
          'l': [1, 2, Object()]
        },
        {
          'a': 'x' * 5000,
          'd': {'n': 1, 'bad': Object()}
        },
        {'big': 'y' * (2 << 20), 'bad': Object()},
      ];
      for (final doc in failing) {
        Object? legacyError, currentError;
        try {
          LegacyBsonWriter.encodeDocument(doc);
        } catch (e) {
          legacyError = e;
        }
        try {
          BsonWriter.encodeDocument(doc);
        } catch (e) {
          currentError = e;
        }
        expect(currentError, isA<ArgumentError>());
        expect(legacyError, isA<ArgumentError>());
        // A document longer than the aborted one, then a short one.
        _same({'next': 'z' * 6000, 'n': 2});
        _same({'s': 1});
      }
    });
  });

  test('10 000 random documents (seed 20261110)', () {
    final r = Random(20261110);
    for (var i = 0; i < 10000; i++) {
      final doc = _randomDoc(r, 0);
      final legacy = LegacyBsonWriter.encodeDocument(doc);
      final current = BsonWriter.encodeDocument(doc);
      if (!_bytesEqual(legacy, current)) {
        fail('document $i differs: $doc');
      }
    }
  });
}

bool _bytesEqual(Uint8List a, Uint8List b) {
  if (a.length != b.length) return false;
  for (var i = 0; i < a.length; i++) {
    if (a[i] != b[i]) return false;
  }
  return true;
}

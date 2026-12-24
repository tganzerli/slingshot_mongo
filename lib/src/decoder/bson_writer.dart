/// BSON encoder for the MongoDB driver.
///
/// Encodes a `Map<String, Object?>` into a BSON document buffer, ready to
/// hand to the native submit primitives (`mongo_pool_submit_*`) as
/// `(Pointer<Uint8>, length)`. The inverse of `bson_reader.dart`.
///
/// Supported Dart value types → BSON:
///   String→utf8, int→int32/int64, double→double, bool→bool, null→null,
///   [ObjectId]→objectId, DateTime→UTC datetime, Map/[BsonDocument]→document,
///   List→array, Uint8List→binary (subtype 0).
///
/// The writer fills one growable buffer with a cursor, like `BsonReader`
/// reads one: lengths are reserved and patched once known, nested documents
/// and arrays go into the same buffer, integers are written in place, and
/// ASCII keys and strings are copied code unit by code unit (`utf8.encode`
/// only runs for a string that is not ASCII). For every document both accept,
/// the bytes are identical to the previous writer's, which
/// `test/bson_writer_differential_test.dart` checks against a frozen copy.
///
/// BSON gives no length for a key, which ends at the first NUL, nor for an
/// [ObjectId], always 12 bytes. A key with a NUL or an [ObjectId] of another
/// size would be read back as other fields, so both throw [ArgumentError].
library;

import 'dart:convert';
import 'dart:typed_data';

import 'bson_value.dart';

/// Encodes BSON documents. Use [encodeDocument].
class BsonWriter {
  static const _int32Min = -2147483648;
  static const _int32Max = 2147483647;

  /// The idle scratch buffer, reused across calls; `null` while an encode
  /// holds it, so a reentrant call gets a buffer of its own.
  static _Buf? _scratch;

  /// Encodes [doc] into a complete BSON document buffer.
  static Uint8List encodeDocument(Map<String, Object?> doc) {
    final buf = _scratch ?? _Buf();
    _scratch = null;
    try {
      buf.reset();
      _writeDocument(buf, doc);
      return buf.takeCopy();
    } finally {
      buf.shrinkIfLarge();
      _scratch = buf;
    }
  }

  static void _writeDocument(_Buf b, Map<String, Object?> doc) {
    final start = b.reserve4();
    doc.forEach((key, value) => _writeValue(b, value, key, 0));
    b.byte(0);
    b.patchInt32(start, b.length - start);
  }

  /// Writes one element: type byte, key, value. An array element has no
  /// [key]; its key is the decimal [index].
  static void _writeValue(_Buf b, Object? value, String? key, int index) {
    if (value == null) {
      _head(b, 0x0A, key, index);
      return;
    }
    if (value is String) {
      _head(b, 0x02, key, index);
      final at = b.reserve4();
      final n = b.utf8Of(value);
      b.byte(0);
      b.patchInt32(at, n + 1);
    } else if (value is bool) {
      _head(b, 0x08, key, index);
      b.byte(value ? 1 : 0);
    } else if (value is int) {
      if (value >= _int32Min && value <= _int32Max) {
        _head(b, 0x10, key, index);
        b.int32(value);
      } else {
        _head(b, 0x12, key, index);
        b.int64(value);
      }
    } else if (value is double) {
      _head(b, 0x01, key, index);
      b.float64(value);
    } else if (value is ObjectId) {
      final size = value.bytes.length;
      if (size != 12) {
        throw ArgumentError('ObjectId must have 12 bytes, got $size');
      }
      _head(b, 0x07, key, index);
      b.bytes(value.bytes);
    } else if (value is DateTime) {
      _head(b, 0x09, key, index);
      b.int64(value.millisecondsSinceEpoch);
    } else if (value is BsonDocument) {
      _head(b, 0x03, key, index);
      _writeDocument(b, value.toMap());
    } else if (value is Map<String, Object?>) {
      _head(b, 0x03, key, index);
      _writeDocument(b, value);
    } else if (value is Uint8List) {
      // Before List: Uint8List implements List<int>.
      _head(b, 0x05, key, index);
      b.int32(value.length);
      b.byte(0); // subtype: generic
      b.bytes(value);
    } else if (value is List) {
      _head(b, 0x04, key, index);
      final start = b.reserve4();
      for (var i = 0; i < value.length; i++) {
        _writeValue(b, value[i], null, i);
      }
      b.byte(0);
      b.patchInt32(start, b.length - start);
    } else {
      // The key may come from outside, so the message does not repeat it.
      throw ArgumentError('Unsupported BSON value type: ${value.runtimeType}');
    }
  }

  static void _head(_Buf b, int type, String? key, int index) {
    b.byte(type);
    if (key != null) {
      b.cstring(key);
    } else {
      b.decimal(index);
      b.byte(0); // cstring NUL
    }
  }
}

/// A growable byte buffer with a write cursor.
final class _Buf {
  static const _initial = 4096;

  /// Above this capacity the buffer goes back to [_initial] after the call,
  /// so one large document does not stay resident.
  static const _keepMax = 1 << 20;

  Uint8List _b;
  ByteData _d;
  int _n = 0;

  _Buf() : this._(Uint8List(_initial));
  _Buf._(Uint8List b)
      : _b = b,
        _d = ByteData.sublistView(b);

  int get length => _n;

  void reset() => _n = 0;

  void _ensure(int k) {
    final need = _n + k;
    if (need <= _b.length) return;
    var cap = _b.length * 2;
    while (cap < need) {
      cap *= 2;
    }
    _b = Uint8List(cap)..setRange(0, _n, _b);
    _d = ByteData.sublistView(_b);
  }

  void byte(int v) {
    _ensure(1);
    _b[_n++] = v;
  }

  void int32(int v) {
    _ensure(4);
    _d.setInt32(_n, v, Endian.little);
    _n += 4;
  }

  void int64(int v) {
    _ensure(8);
    _d.setInt64(_n, v, Endian.little);
    _n += 8;
  }

  void float64(double v) {
    _ensure(8);
    _d.setFloat64(_n, v, Endian.little);
    _n += 8;
  }

  void bytes(List<int> src) {
    final len = src.length;
    _ensure(len);
    _b.setRange(_n, _n + len, src);
    _n += len;
  }

  /// Reserves 4 bytes for a length written later by [patchInt32].
  int reserve4() {
    _ensure(4);
    final at = _n;
    _n += 4;
    return at;
  }

  void patchInt32(int at, int v) => _d.setInt32(at, v, Endian.little);

  /// Writes the decimal digits of a non-negative [v] (an array index).
  void decimal(int v) {
    if (v < 10) {
      byte(0x30 + v);
      return;
    }
    var digits = 1;
    for (var t = v; t >= 10; t ~/= 10) {
      digits++;
    }
    _ensure(digits);
    var p = _n + digits;
    for (var t = v; p > _n; t ~/= 10) {
      _b[--p] = 0x30 + t % 10;
    }
    _n += digits;
  }

  /// Writes [s] as UTF-8 (no terminator) and returns the byte count.
  int utf8Of(String s) {
    final len = s.length;
    _ensure(len);
    final b = _b;
    var n = _n;
    for (var i = 0; i < len; i++) {
      final c = s.codeUnitAt(i);
      if (c >= 0x80) {
        final u = utf8.encode(s);
        bytes(u);
        return u.length;
      }
      b[n++] = c;
    }
    _n = n;
    return len;
  }

  /// Writes [key] as UTF-8 and its NUL terminator; refuses a NUL inside it.
  void cstring(String key) {
    final len = key.length;
    _ensure(len + 1);
    final b = _b;
    var n = _n;
    for (var i = 0; i < len; i++) {
      final c = key.codeUnitAt(i);
      if (c == 0) _nulInKey(i);
      if (c >= 0x80) {
        final nul = key.indexOf('\u0000', i);
        if (nul >= 0) _nulInKey(nul);
        bytes(utf8.encode(key));
        byte(0);
        return;
      }
      b[n++] = c;
    }
    b[n++] = 0;
    _n = n;
  }

  // The key may come from outside, so the message does not repeat it.
  static Never _nulInKey(int at) =>
      throw ArgumentError('BSON key has a NUL character at index $at');

  Uint8List takeCopy() => _b.sublist(0, _n);

  void shrinkIfLarge() {
    if (_b.length <= _keepMax) return;
    _b = Uint8List(_initial);
    _d = ByteData.sublistView(_b);
    _n = 0;
  }
}

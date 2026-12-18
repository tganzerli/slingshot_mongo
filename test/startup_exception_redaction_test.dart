/// The startup exception must not print the password of the connection
/// string it was given. Pure unit tests, no server.
library;

import 'package:slingshot_mongo/src/native/mongo_native_pool.dart';
import 'package:test/test.dart';

void main() {
  const secret = 's3cr3t';

  for (final (name, uri, kept) in [
    (
      'userinfo',
      'mongodb://root:$secret@127.0.0.1:27017/?authSource=admin',
      'mongodb://root:***@127.0.0.1:27017/?authSource=admin'
    ),
    (
      'srv',
      'mongodb+srv://u:$secret@cluster.example.net/app',
      'mongodb+srv://u:***@cluster.example.net/app'
    ),
    (
      'password with @ encoded',
      'mongodb://u:p%40$secret@h/',
      'mongodb://u:***@h/'
    ),
    ('raw @ in the password', 'mongodb://u:p@$secret@h/', 'mongodb://u:***@h/'),
    (
      'query password',
      'mongodb://h/?authMechanism=PLAIN&password=$secret&tls=true',
      'tls=true'
    ),
  ]) {
    test('masks the password: $name', () {
      final text = MongoNativePoolStartupException(uri).toString();
      expect(text, isNot(contains(secret)));
      expect(text, contains(kept));
    });
  }

  test('a URI without password is unchanged', () {
    const u = 'mongodb://127.0.0.1:27017/?authSource=admin';
    expect(redactMongoUri(u), u);
  });

  test('the field keeps the full string for deliberate use', () {
    const u = 'mongodb://root:$secret@h/';
    expect(MongoNativePoolStartupException(u).uri, u);
  });
}

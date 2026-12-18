import 'dart:io';

/// Connection string for the integration tests. Defaults to the local
/// development container; set `SLINGSHOT_MONGO_URI` to point elsewhere.
final String mongoTestUri = Platform.environment['SLINGSHOT_MONGO_URI'] ??
    'mongodb://root:123@127.0.0.1:27017/?authSource=admin';

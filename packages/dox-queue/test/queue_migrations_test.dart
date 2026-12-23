import 'dart:io';

import 'package:dox_queue/migrations.dart';
import 'package:test/test.dart';

void main() {
  late Directory folder;

  setUp(() {
    folder = Directory.systemTemp.createTempSync('dox_queue_migrations_');
  });

  tearDown(() {
    folder.deleteSync(recursive: true);
  });

  /// the detection of a folder with these files
  QueueMigrations of(Map<String, String> files) {
    for (MapEntry<String, String> file in files.entries) {
      File('${folder.path}/${file.key}').writeAsStringSync(file.value);
    }
    return QueueMigrations(folder);
  }

  void expectTables(
    QueueMigrations found, {
    required bool jobs,
    required bool batches,
  }) {
    expect(found.hasJobsTables, jobs, reason: 'jobs tables');
    expect(found.hasBatchTable, batches, reason: 'batch table');
  }

  const String calls =
      'await QueueTables.up(schema);\n'
      'await QueueTables.upBatches(schema);\n';

  test('no folder and no migration: no table', () {
    expectTables(
      QueueMigrations(Directory('${folder.path}/none')),
      jobs: false,
      batches: false,
    );
    expectTables(of(<String, String>{}), jobs: false, batches: false);
  });

  for (MapEntry<String, String> text in <String, String>{
    'https://': "String a = 'https://x';",
    '--': "String a = 'a--b';",
    '/*': "String a = 'images/*';\nString b = 'a*/b';",
    '/* mid line': "String a = 'images/*'; /* not at the start",
  }.entries) {
    test('a string with ${text.key} hides no call', () {
      String source = '${text.value}\n$calls';
      expectTables(
        of(<String, String>{'1_a.dart': source}),
        jobs: true,
        batches: true,
      );
    });
  }

  test('the calls on the line of a string', () {
    expectTables(
      of(<String, String>{
        '1_a.dart':
            "log('https://x'); await QueueTables.up(schema);\n"
            "log('a--b'); await QueueTables.upBatches(schema);\n",
      }),
      jobs: true,
      batches: true,
    );
  });

  test('a split call', () {
    expectTables(
      of(<String, String>{
        '1_a.dart': 'await QueueTables\n    .up(schema);',
        '2_b.dart': 'await QueueTables\n    .upBatches(\n  schema,\n);',
      }),
      jobs: true,
      batches: true,
    );
  });

  test('upBatches is not up', () {
    expectTables(
      of(<String, String>{'1_a.dart': 'QueueTables.upBatches(schema);'}),
      jobs: false,
      batches: true,
    );
  });

  test('a .sql migration by hand', () {
    expectTables(
      of(<String, String>{
        '1_queue.sql':
            '-- up\nCREATE TABLE failed_jobs (id INT);\n'
            'CREATE TABLE job_batches (id TEXT);\n',
      }),
      jobs: true,
      batches: true,
    );
  });

  test('a Dart migration by hand', () {
    expectTables(
      of(<String, String>{
        '1_a.dart': "await schema.create('failed_jobs', table);",
      }),
      jobs: true,
      batches: false,
    );
  });

  test('a comment on its own line does not count', () {
    expectTables(
      of(<String, String>{
        '1_a.dart':
            '  // QueueTables.up(schema) and job_batches\n'
            '/// the failed_jobs table\n'
            '/* QueueTables.upBatches(schema);\n'
            '   failed_jobs */\n'
            '/* job_batches */\n',
        '2_b.sql': '-- failed_jobs\n  --job_batches\n/*\nfailed_jobs\n*/\n',
      }),
      jobs: false,
      batches: false,
    );
  });

  test('code after the end of a comment counts', () {
    expectTables(
      of(<String, String>{
        '1_a.dart':
            '/* old */ await QueueTables.up(schema);\n'
            '/*\n*/ await QueueTables.upBatches(schema);\n',
      }),
      jobs: true,
      batches: true,
    );
  });

  test('migrations.dart and other files do not count', () {
    expectTables(
      of(<String, String>{'migrations.dart': calls, 'README.md': calls}),
      jobs: false,
      batches: false,
    );
  });
}

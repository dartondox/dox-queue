import 'dart:io';

import 'package:dox_annotation/command.dart';
import 'package:dox_queue_database/commands.dart';
import 'package:test/test.dart';

void main() {
  late Directory folder;

  setUp(() {
    folder = Directory.systemTemp.createTempSync('dox_queue_table_');
  });

  tearDown(() {
    exitCode = 0;
    folder.deleteSync(recursive: true);
  });

  List<File> added(String end) => folder
      .listSync()
      .whereType<File>()
      .where((File file) => file.path.endsWith(end))
      .toList();

  test('commands has queue:table', () {
    expect(commands.map((Command c) => c.name), contains('queue:table'));
  });

  test('does not add a second one to an app from the template', () async {
    /// the template has a 9-digit time in this file name
    File('${folder.path}/2026_10_25_000000000_create_queue_tables.dart')
        .writeAsStringSync(
          'await QueueTables.up(schema);\n'
          'await QueueTables.upBatches(schema);\n',
        );
    await QueueTableCommand(migrations: MigrationFile(folder: folder))
        .run(<String>[]);
    expect(folder.listSync(), hasLength(1));
    expect(exitCode, 1);
  });

  test('adds only the batch tables to an older migration', () async {
    File old =
        File('${folder.path}/2026_10_25_000000000_create_queue_tables.dart')
          ..writeAsStringSync(
            '/// no QueueTables.upBatches(schema) here\n'
            'await QueueTables.up(schema);\n',
          );
    QueueTableCommand command = QueueTableCommand(
      migrations: MigrationFile(folder: folder),
    );
    await command.run(<String>[]);
    List<File> added = folder
        .listSync()
        .whereType<File>()
        .where((File file) => file.path != old.path)
        .toList();
    expect(added, hasLength(1));
    expect(added.first.path, endsWith('_create_job_batches_table.dart'));
    String source = added.first.readAsStringSync();
    expect(source, contains('class CreateJobBatchesTable extends Migration'));
    expect(source, contains('QueueTables.upBatches(schema)'));
    expect(source, contains('QueueTables.downBatches(schema)'));
    expect(source, isNot(contains('QueueTables.up(schema)')));
    expect(source, isNot(contains('QueueTables.down(schema)')));
    expect(exitCode, 0);

    await command.run(<String>[]);
    expect(folder.listSync(), hasLength(2));
    expect(exitCode, 1);
  });

  test('a SQL migration of job_batches counts as the batch table', () async {
    File('${folder.path}/2026_10_25_000000000_create_queue_tables.dart')
        .writeAsStringSync('await QueueTables.up(schema);');
    File('${folder.path}/2026_10_26_000000_batches.sql')
        .writeAsStringSync('-- up\nCREATE TABLE job_batches (id TEXT);\n');
    await QueueTableCommand(migrations: MigrationFile(folder: folder))
        .run(<String>[]);
    expect(folder.listSync(), hasLength(2));
    expect(exitCode, 1);
  });

  test('text in a comment or in migrations.dart does not count', () async {
    File('${folder.path}/2026_10_25_000000000_create_queue_tables.dart')
        .writeAsStringSync(
          'await QueueTables.up(schema);\n'
          '// then QueueTables.upBatches(schema)\n'
          '/* await QueueTables.upBatches(schema);\n'
          '   job_batches */\n',
        );
    File('${folder.path}/2026_10_26_000000_other.sql')
        .writeAsStringSync('-- up\n  --job_batches\n');
    File('${folder.path}/migrations.dart')
        .writeAsStringSync("import '2026_01_01_000000_job_batches.dart';\n");
    await QueueTableCommand(migrations: MigrationFile(folder: folder))
        .run(<String>[]);
    expect(added('_create_job_batches_table.dart'), hasLength(1));
  });

  test('a queue migration with another name counts', () async {
    File('${folder.path}/2026_10_25_000000_jobs.dart')
        .writeAsStringSync('await QueueTables.up(schema);');
    await QueueTableCommand(migrations: MigrationFile(folder: folder))
        .run(<String>[]);
    expect(folder.listSync(), hasLength(2));
    expect(added('_create_job_batches_table.dart'), hasLength(1));
  });

  test('an app with only the batch table gets the jobs tables only', () async {
    File('${folder.path}/2026_10_25_000000_create_job_batches_table.dart')
        .writeAsStringSync(QueueTableCommand.batchesSource);
    QueueTableCommand command = QueueTableCommand(
      migrations: MigrationFile(folder: folder),
    );
    await command.run(<String>[]);
    List<File> files = added('_create_queue_tables.dart');
    expect(files, hasLength(1));
    String source = files.single.readAsStringSync();
    expect(source, contains('QueueTables.up(schema)'));
    expect(source, contains('QueueTables.down(schema)'));
    expect(source, isNot(contains('Batches(schema)')));
    expect(exitCode, 0);

    await command.run(<String>[]);
    expect(folder.listSync(), hasLength(2));
    expect(exitCode, 1);
  });

  test('a create_queue_tables migration with no known table', () async {
    File('${folder.path}/2026_10_25_000000_create_queue_tables.dart')
        .writeAsStringSync('await myTables(schema);');
    await QueueTableCommand(migrations: MigrationFile(folder: folder))
        .run(<String>[]);
    expect(folder.listSync(), hasLength(1));
    expect(exitCode, 1);
  });

  test('writes the migration once', () async {
    QueueTableCommand command = QueueTableCommand(
      migrations: MigrationFile(folder: folder),
    );
    await command.run(<String>[]);
    List<File> files = folder.listSync().whereType<File>().toList();
    expect(files, hasLength(1));
    expect(files.first.path, endsWith('_create_queue_tables.dart'));
    expect(files.first.readAsStringSync(), contains('QueueTables.up(schema)'));
    expect(
      files.first.readAsStringSync(),
      contains('QueueTables.upBatches(schema)'),
    );
    expect(exitCode, 0);

    await command.run(<String>[]);
    expect(folder.listSync(), hasLength(1));
    expect(exitCode, 1);
  });

  test('queue:install has the same migration as queue:table', () {
    /// the workspace path: the published package has no ../dox-queue
    File install = File(
      '../dox-queue/lib/src/commands/queue_install_command.dart',
    );
    expect(install.existsSync(), isTrue, reason: 'run from the package folder');
    expect(
      install.readAsStringSync(),
      contains(QueueTableCommand.source),
      reason: 'copy QueueTableCommand.source into queue:install again',
    );
  });
}

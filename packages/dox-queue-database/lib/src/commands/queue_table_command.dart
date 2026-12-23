import 'dart:io';

import 'package:dox_annotation/command.dart';

/// `dox queue:table`: write a migration that makes the `jobs` and
/// `failed_jobs` tables of the database driver, and the `job_batches`
/// table of `Queue.batch()` (`QueueTables`). When the app has an older
/// queue migration with no `job_batches` table, it writes a migration
/// for that table only.
class QueueTableCommand extends Command {
  /// [migrations] is `MigrationFile()` (`db/migration`) by default
  QueueTableCommand({MigrationFile? migrations})
    : _migrations = migrations ?? MigrationFile();

  final MigrationFile _migrations;

  @override
  String get name => 'queue:table';

  @override
  String get description =>
      'Create a migration for the jobs, failed_jobs and job_batches tables';

  @override
  Future<void> run(List<String> args) async {
    String? path = _migrations.create('create_queue_tables', source);
    if (path == null && !_hasBatches()) {
      path = _migrations.create('create_job_batches_table', batchesSource);
    }
    if (path == null) {
      print('The queue table migrations are already in db/migration.');
      exitCode = 1;
      return;
    }
    String file = File(path).uri.pathSegments.last;
    print('\x1B[32m$file migration created successfully.\x1B[0m');
    print('Run `dox migrate`.');
  }

  /// true when a migration makes the `job_batches` table: with
  /// `QueueTables.upBatches`, or with the table name (SQL or by hand).
  /// Comment lines do not count.
  bool _hasBatches() {
    for (File file in _migrations.folder.listSync().whereType<File>()) {
      if (!file.path.endsWith('.dart') && !file.path.endsWith('.sql')) {
        continue;
      }
      for (String line in file.readAsLinesSync()) {
        String code = line.trimLeft();
        if (code.startsWith('//') || code.startsWith('-- ')) continue;
        if (code.contains('upBatches(') || code.contains('job_batches')) {
          return true;
        }
      }
    }
    return false;
  }

  /// the migration of the batch table only
  static const String batchesSource = '''
// ignore_for_file: file_names
import 'package:dox_migration/dox_migration.dart';
import 'package:dox_queue_database/dox_queue_database.dart';

/// The job_batches table of `Queue.batch()`.
class CreateJobBatchesTable extends Migration {
  @override
  Future<void> up(Schema schema) async {
    await QueueTables.upBatches(schema);
  }

  @override
  Future<void> down(Schema schema) async {
    await QueueTables.downBatches(schema);
  }
}
''';

  /// the migration file
  static const String source = '''
// ignore_for_file: file_names
import 'package:dox_migration/dox_migration.dart';
import 'package:dox_queue_database/dox_queue_database.dart';

/// The jobs, failed_jobs and job_batches tables of dox_queue_database.
class CreateQueueTables extends Migration {
  @override
  Future<void> up(Schema schema) async {
    await QueueTables.up(schema);
    await QueueTables.upBatches(schema);
  }

  @override
  Future<void> down(Schema schema) async {
    await QueueTables.downBatches(schema);
    await QueueTables.down(schema);
  }
}
''';
}

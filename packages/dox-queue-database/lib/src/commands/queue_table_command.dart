import 'dart:io';

import 'package:dox_annotation/command.dart';
import 'package:dox_queue/migrations.dart';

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
    QueueMigrations found = QueueMigrations(_migrations.folder);
    bool hasJobs = found.hasJobsTables;
    bool hasBatches = found.hasBatchTable;
    String? path;
    if (!hasJobs) {
      path = _migrations.create(
        'create_queue_tables',
        hasBatches ? tablesSource : source,
      );
      if (path == null) {
        print(
          'db/migration has a create_queue_tables migration, but it does not '
          'show the jobs tables. Nothing was written. Check that file.',
        );
        exitCode = 1;
        return;
      }
    } else if (!hasBatches) {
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

  /// the migration for an app that has the batch table already
  static const String tablesSource = '''
// ignore_for_file: file_names
import 'package:dox_migration/dox_migration.dart';
import 'package:dox_queue_database/dox_queue_database.dart';

/// The jobs and failed_jobs tables of dox_queue_database.
class CreateQueueTables extends Migration {
  @override
  Future<void> up(Schema schema) async {
    await QueueTables.up(schema);
  }

  @override
  Future<void> down(Schema schema) async {
    await QueueTables.down(schema);
  }
}
''';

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

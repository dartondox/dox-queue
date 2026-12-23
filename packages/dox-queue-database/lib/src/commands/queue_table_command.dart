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
    bool hasTables = _migrationsHave(<String>['QueueTables.up(']);
    bool hasBatches = _migrationsHave(<String>['upBatches(', 'job_batches']);
    String? path;
    if (!hasTables) {
      path = _migrations.create(
        'create_queue_tables',
        hasBatches ? tablesSource : source,
      );
    }
    if (path == null && !hasBatches) {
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

  /// true when the code of a migration has one of [marks]. Comments and
  /// the generated `migrations.dart` do not count.
  bool _migrationsHave(List<String> marks) {
    if (!_migrations.folder.existsSync()) return false;
    for (File file in _migrations.folder.listSync().whereType<File>()) {
      String name = file.uri.pathSegments.last;
      if (name == 'migrations.dart') continue;
      if (!name.endsWith('.dart') && !name.endsWith('.sql')) continue;
      String code = file.readAsStringSync().replaceAll(_comment, '');
      if (marks.any(code.contains)) return true;
    }
    return false;
  }

  /// `// ...`, SQL `-- ...` and `/* ... */`
  static final RegExp _comment = RegExp(r'//.*|--.*|/\*[\s\S]*?\*/');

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

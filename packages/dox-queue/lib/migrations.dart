/// Which queue tables the migrations of an app make, for the commands of
/// dox_queue and dox_queue_database.
library;

import 'dart:io';

/// Reads the migrations of [folder] (`db/migration`): each `.dart` and
/// `.sql` file but `migrations.dart`. It looks at the text only. A line
/// that is only a comment does not count. All other text counts, so when
/// in doubt a table is there and the commands write no migration for it.
class QueueMigrations {
  const QueueMigrations(this.folder);

  final Directory folder;

  static final RegExp _jobs = RegExp(r'QueueTables\s*\.\s*up\s*\(|failed_jobs');

  static final RegExp _batches = RegExp(
    r'QueueTables\s*\.\s*upBatches\s*\(|job_batches',
  );

  /// true when a migration makes the `jobs` and `failed_jobs` tables
  bool get hasJobsTables => _code().any(_jobs.hasMatch);

  /// true when a migration makes the `job_batches` table
  bool get hasBatchTable => _code().any(_batches.hasMatch);

  /// the code of each migration
  Iterable<String> _code() sync* {
    if (!folder.existsSync()) return;
    for (File file in folder.listSync().whereType<File>()) {
      String name = file.uri.pathSegments.last;
      if (name == 'migrations.dart') continue;
      bool sql = name.endsWith('.sql');
      if (!sql && !name.endsWith('.dart')) continue;
      yield _withoutComments(file.readAsLinesSync(), sql ? '--' : '//');
    }
  }

  /// [lines] with no line that starts a comment, and no `/* */` block
  /// that starts at the beginning of a line. A comment after code stays:
  /// `//`, `--` and `/*` can be in a string.
  String _withoutComments(List<String> lines, String lineComment) {
    StringBuffer code = StringBuffer();
    bool inBlock = false;
    for (String line in lines) {
      String rest = line.trimLeft();
      if (!inBlock && rest.startsWith('/*')) {
        inBlock = true;
        rest = rest.substring(2);
      }
      if (inBlock) {
        int end = rest.indexOf('*/');
        if (end < 0) continue;
        inBlock = false;
        rest = rest.substring(end + 2).trimLeft();
      }
      if (!rest.startsWith(lineComment)) code.writeln(rest);
    }
    return code.toString();
  }
}

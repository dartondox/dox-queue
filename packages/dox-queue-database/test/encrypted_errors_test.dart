import 'package:dox_core/dox_core.dart' show AppConfig, Dox, LoggerConfig;
import 'package:dox_orm/dox_orm.dart';
import 'package:dox_queue/dox_queue.dart';
import 'package:dox_queue_database/dox_queue_database.dart';
import 'package:test/test.dart';

import 'support.dart';

/// a value that `DateTime.parse` quotes in its error
const String secret = 'card-4111-secret';

List<String> caught = <String>[];

/// its decoder throws on [secret], like after a change of the job class
class SecretJob extends DoxJob with ShouldBeEncrypted {
  SecretJob(this.card);

  final String card;

  @override
  Future<void> handle() async {}
}

/// the same, not encrypted
class PlainJob extends DoxJob {
  PlainJob(this.card);

  final String card;

  @override
  Future<void> handle() async {}
}

class OkJob extends DoxJob {
  OkJob();

  @override
  Future<void> handle() async {}
}

class Catch extends DoxJob with CatchesError {
  Catch();

  @override
  Future<void> handle() async => caught.add('$caughtError');
}

JobRegistry registry = JobRegistry(<JobCodec>[
  JobCodec(
    'SecretJob',
    SecretJob,
    (DoxJob job) => <String, Object?>{'card': (job as SecretJob).card},
    (Map<String, Object?> data) {
      DateTime.parse(data['card'] as String);
      return SecretJob(data['card'] as String);
    },
  ),
  JobCodec(
    'PlainJob',
    PlainJob,
    (DoxJob job) => <String, Object?>{'card': (job as PlainJob).card},
    (Map<String, Object?> data) {
      DateTime.parse(data['card'] as String);
      return PlainJob(data['card'] as String);
    },
  ),
  JobCodec('OkJob', OkJob, (_) => <String, Object?>{}, (_) => OkJob()),
  JobCodec('Catch', Catch, (_) => <String, Object?>{}, (_) => Catch()),
]);

const String safe =
    'Bad state: The encrypted data of the job SecretJob can not be read '
    '(FormatException).';

void main() {
  setUpAll(() {
    setUpTestApp();
    // with the log on: it is part of the output of each test
    Dox().initialize(
      AppConfig(
        appKey: 'k' * 32,
        totalIsolate: 1,
        logger: LoggerConfig(enabled: true),
      ),
    );
  });

  for (TestStore store in testStores) {
    group(store.name, skip: store.skip, () {
      /// every error text and stack of the queue events
      List<String> events = <String>[];

      setUp(() async {
        await store.reset();
        String? name = store.isRedis ? null : store.name;
        Schema schema = Schema(SqlQueryBuilder().getDBDriver(name));
        await QueueTables.downBatches(schema);
        await QueueTables.upBatches(schema);
        Queue.configure(store.config(jobs: registry));
        caught.clear();
        events.clear();
        void keep(QueueEvent e) => events.add('${e.error}\n${e.stack}');
        Queue.failing(keep);
        Queue.batchFailed(keep);
      });

      tearDown(() async {
        Queue.forgetListeners();
        await Queue.close();
      });

      /// run [body] and every job, and give all the text they left: the
      /// log, the events, the callbacks and the failed jobs
      Future<String> outputOf(Future<void> Function() body) async {
        String log = await logOf(() async {
          await body();
          await Worker(
            driver: Queue.driver,
            jobs: registry,
            options: const WorkerOptions(stopWhenEmpty: true),
          ).run();
        });
        List<FailedJob> failed = await Queue.driver.failed();
        return <String>[
          log,
          ...events,
          ...caught,
          for (FailedJob job in failed) job.error,
        ].join('\n');
      }

      void expectSafe(String output) {
        expect(output, contains(safe));
        expect(output, isNot(contains(secret)));
      }

      test('a worker', () async {
        String output = await outputOf(() => SecretJob(secret).dispatch());
        expectSafe(output);
        expect((await Queue.driver.failed()).single.error, startsWith(safe));
        // the stack of the decoder stays
        expect(output, contains('DateTime.parse'));
      });

      test('a plain job keeps its full error', () async {
        String output = await outputOf(() => PlainJob(secret).dispatch());
        expect(output, contains(secret));
      });

      test('a batch and its catch job', () async {
        String output = await outputOf(
          () =>
              Queue.batch(<DoxJob>[SecretJob(secret)])
                  .catchError(Catch())
                  .dispatch(),
        );
        expectSafe(output);
        expect(caught, <String>[safe]);
      });

      test('the next job of a chain and its catch job', () async {
        String output = await outputOf(
          () =>
              Queue.chain(<DoxJob>[OkJob(), SecretJob(secret)])
                  .catchError(Catch())
                  .dispatch(),
        );
        expectSafe(output);
        expect(caught, <String>[safe]);
      });

      test('a then job of a batch', () async {
        expectSafe(
          await outputOf(
            () =>
                Queue.batch(<DoxJob>[OkJob()])
                    .then(SecretJob(secret))
                    .dispatch(),
          ),
        );
      });

      test('a catch job of a chain', () async {
        expectSafe(
          await outputOf(
            () =>
                Queue.chain(<DoxJob>[OkJob(), SecretJob(secret)])
                    .catchError(SecretJob(secret))
                    .dispatch(),
          ),
        );
      });

      test('the sync driver with serializeSync', () async {
        Queue.configure(QueueConfig(jobs: registry, serializeSync: true));
        await expectLater(
          SecretJob(secret).dispatch(),
          throwsA(predicate((Object? e) => '$e' == safe)),
        );
      });

      test('data that is not JSON is not quoted', () async {
        String output = await outputOf(
          () => Queue.driver.push(
            JobPayload(
              id: JobPayload.newId(),
              job: 'SecretJob',
              queue: 'default',
              data: Queue.encryptData(secret, 'SecretJob'),
            ),
          ),
        );
        expectSafe(output);
      });
    });
  }
}

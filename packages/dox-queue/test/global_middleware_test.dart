import 'dart:async';

import 'package:dox_queue/dox_queue.dart';
import 'package:test/test.dart';

final List<String> steps = <String>[];

class Named extends JobMiddleware {
  const Named(this.name);

  final String name;

  @override
  Future<void> handle(DoxJob job, JobNext next) async {
    steps.add('$name in');
    await runZoned(next, zoneValues: <Object, Object>{#mw: name});
    steps.add('$name out');
  }
}

class Throwing extends JobMiddleware {
  const Throwing();

  @override
  Future<void> handle(DoxJob job, JobNext next) => throw StateError('mw');
}

class PlainJob extends DoxJob {
  @override
  Future<void> handle() async => steps.add('handle ${Zone.current[#mw]}');
}

class OwnJob extends DoxJob with HasMiddleware {
  @override
  List<JobMiddleware> get middleware => <JobMiddleware>[const Named('own')];

  @override
  Future<void> handle() async => steps.add('handle ${Zone.current[#mw]}');
}

void main() {
  setUp(steps.clear);
  tearDown(JobMiddleware.global.clear);

  test('global middleware runs around every job, before its own', () async {
    JobMiddleware.global.add(const Named('global'));
    await Queue.dispatchSync(PlainJob());
    expect(steps, <String>['global in', 'handle global', 'global out']);
    steps.clear();
    await Queue.dispatchSync(OwnJob());
    expect(steps, <String>[
      'global in',
      'own in',
      'handle own',
      'own out',
      'global out',
    ]);
  });

  test('a throwing global middleware fails the job', () async {
    JobMiddleware.global.add(const Throwing());
    await expectLater(Queue.dispatchSync(PlainJob()), throwsStateError);
    expect(steps, isEmpty);
  });

  test('QueueEvent.removeListener removes one listener', () async {
    List<String> seen = <String>[];
    void listener(QueueEvent e) => seen.add(e.type.name);
    QueueEvent.listen(QueueEventType.looping, listener);
    await const QueueEvent(QueueEventType.looping).fire();
    expect(QueueEvent.removeListener(QueueEventType.looping, listener), isTrue);
    expect(
      QueueEvent.removeListener(QueueEventType.looping, listener),
      isFalse,
    );
    await const QueueEvent(QueueEventType.looping).fire();
    expect(seen, <String>['looping']);
  });

  test('no global middleware: the job runs as before', () async {
    await Queue.dispatchSync(PlainJob());
    expect(steps, <String>['handle null']);
  });
}

import logging

import pytest

import remoulade
from remoulade.cancel import MessageCanceled
from remoulade.middleware import MiddlewareError, SkipMessage, WorkerThreadLogging

DEBUG, INFO, WARNING, ERROR = logging.DEBUG, logging.INFO, logging.WARNING, logging.ERROR


@pytest.fixture()
def process(stub_broker, stub_worker, caplog):
    """Process a message with the given actor and return the logs of the middleware."""

    def _process(actor, *args, **options):
        caplog.set_level(logging.DEBUG, logger="remoulade")
        stub_broker.declare_actor(actor)
        message = actor.send_with_options(args=args, **options)
        stub_broker.join(actor.queue_name)
        stub_worker.join()
        return message, [r for r in caplog.records if r.name.endswith(".WorkerThreadLogging")]

    return _process


def test_successful_message_logs(process):
    # Given an actor that succeeds
    @remoulade.actor
    def do_work(arg):
        return 1

    # When I process a message with a long argument
    message, records = process(do_work, "a" * 10_000)

    # Then its reception, start and end are logged
    assert [(r.levelname, r.message.split(" do_work")[0]) for r in records] == [
        ("DEBUG", "Received message"),
        ("INFO", "Started Actor"),
        ("INFO", "Finished Actor"),
    ]
    # And each log identifies the message, with a truncated input
    for record in records:
        assert message.message_id in record.message
        assert record.message_id == message.message_id
        assert len(record.input["args"]) == 1000
        assert record.input["kwargs"] == "{}"
    # And only the end has the runtime
    assert [hasattr(r, "runtime") for r in records] == [False, False, True]


def test_failed_message_logs(process):
    # Given an actor that always fails and is retried once
    @remoulade.actor(max_retries=1, min_backoff=1, max_backoff=1)
    def do_work(arg):
        raise ValueError("boom")

    # When I process a message with a long argument
    message, records = process(do_work, "a" * 10_000)

    # Then the failure is a warning as long as the message is retried, then an error
    failures = [r for r in records if r.message.startswith("Failed to process message")]
    assert [r.levelname for r in failures] == ["WARNING", "ERROR"]
    # And it has the exception, the message and more of its input than the other logs
    for record in failures:
        assert record.message.endswith("with unhandled ValueError")
        assert record.exc_info[0] is ValueError
        assert record.message_id == message.message_id
        assert len(record.input["args"]) == 5000


@pytest.mark.parametrize(
    ("exception", "expected"),
    [(SkipMessage(), "was skipped"), (MessageCanceled(), "has been canceled")],
)
def test_unprocessed_message_logs(process, exception, expected):
    # Given an actor whose messages are skipped or canceled
    @remoulade.actor
    def do_work():
        raise exception

    # When I process a message
    message, records = process(do_work)

    # Then it is a warning, not a failure
    assert [(r.levelname, r.message_id) for r in records if expected in r.message] == [("WARNING", message.message_id)]
    assert not [r for r in records if "Failed" in r.message]


@pytest.mark.parametrize(
    ("middleware_options", "actor_options", "message_options", "started", "finished"),
    [
        ({}, {}, {}, ["INFO"], ["INFO"]),
        # The most specific level applies
        ({"log_level": DEBUG}, {}, {}, ["DEBUG"], ["DEBUG"]),
        ({"log_level": DEBUG}, {"log_level": WARNING}, {}, ["WARNING"], ["WARNING"]),
        ({"log_level": DEBUG}, {"log_level": WARNING}, {"log_level": ERROR}, ["ERROR"], ["ERROR"]),
        # One log only: the other one keeps the level it would have without the option
        ({"started_log_level": DEBUG}, {}, {}, ["DEBUG"], ["INFO"]),
        ({"log_level": DEBUG}, {"finished_log_level": WARNING}, {}, ["DEBUG"], ["WARNING"]),
        ({"started_log_level": DEBUG}, {"log_level": WARNING}, {}, ["WARNING"], ["WARNING"]),
        ({}, {"log_level": WARNING}, {"started_log_level": ERROR}, ["ERROR"], ["WARNING"]),
        # None disables the log
        ({"log_level": None}, {}, {}, [], []),
        ({}, {"started_log_level": None, "finished_log_level": DEBUG}, {}, [], ["DEBUG"]),
        ({}, {"finished_log_level": None}, {}, ["INFO"], []),
        ({}, {}, {"log_level": None}, [], []),
        ({"log_level": None}, {"log_level": INFO}, {}, ["INFO"], ["INFO"]),
    ],
)
def test_log_levels(stub_broker, process, middleware_options, actor_options, message_options, started, finished):
    # Given log levels at the middleware, actor and message levels
    stub_broker.add_middleware(WorkerThreadLogging(**middleware_options))

    @remoulade.actor(**actor_options)
    def do_work():
        return 1

    # When I process a message
    _, records = process(do_work, **message_options)

    # Then the start and the end of the actor are logged at the expected level
    assert [r.levelname for r in records if "Started Actor" in r.message] == started
    assert [r.levelname for r in records if "Finished Actor" in r.message] == finished


@pytest.mark.parametrize("option", ["started_log_level", "finished_log_level"])
@pytest.mark.parametrize("level", [logging.DEBUG, None])
def test_log_level_cannot_be_combined(stub_broker, option, level):
    # Given log_level and an option that sets one of the two logs
    options = {"log_level": logging.INFO, option: level}

    # When I set both on the middleware, then it raises
    with pytest.raises(MiddlewareError, match="cannot be combined"):
        WorkerThreadLogging(**options)

    # When I set both on an actor, then its declaration raises
    @remoulade.actor(**options)
    def invalid():
        pass

    with pytest.raises(MiddlewareError, match="cannot be combined"):
        stub_broker.declare_actor(invalid)
    assert "invalid" not in stub_broker.actors

    # When I set both on a message, then sending it raises
    @remoulade.actor
    def valid():
        pass

    stub_broker.declare_actor(valid)
    with pytest.raises(MiddlewareError, match="cannot be combined"):
        valid.send_with_options(**options)


def test_build_extra(stub_broker):
    # Given that I have an actor
    @remoulade.actor
    def do_work():
        return 1

    # and the actor is declared
    stub_broker.declare_actor(do_work)

    # I build a message
    message = do_work.message()

    # I build the extra
    extra = WorkerThreadLogging().build_extra(message)

    # I expect the extra to look like this
    assert extra == {"message_id": message.message_id, "input": {"args": "()", "kwargs": "{}"}}


def test_build_extra_metadata(stub_broker):
    # Given that I have an actor
    @remoulade.actor
    def do_work():
        return 1

    # and the actor is declared
    stub_broker.declare_actor(do_work)

    # I build a message with logging_metadata
    message = do_work.message_with_options(logging_metadata={"id": "1"})

    # I build the extra
    extra = WorkerThreadLogging().build_extra(message)

    # I expect the find the logging_metadata in the extra
    assert extra == {"id": "1", "message_id": message.message_id, "input": {"args": "()", "kwargs": "{}"}}


def test_build_extra_override(stub_broker):
    # Given that I have an actor
    @remoulade.actor
    def do_work():
        return 1

    # and the actor is declared
    stub_broker.declare_actor(do_work)

    # I build a message with logging_metadata that has a key already used in the extra
    message = do_work.message_with_options(logging_metadata={"message_id": "1"})

    # I build the extra
    extra = WorkerThreadLogging().build_extra(message)

    # I expect the 'message_id' value to be the message.message_id
    assert extra == {"message_id": message.message_id, "input": {"args": "()", "kwargs": "{}"}}

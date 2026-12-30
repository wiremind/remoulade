import remoulade
from remoulade.middleware import WorkerThreadLogging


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

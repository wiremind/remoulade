import json
import logging
import os
import re
import threading
import time
from unittest.mock import Mock, patch

import pytest
from psycopg import sql as psycopg_sql
from pydantic import BaseModel
from sqlalchemy import JSON, Column, Integer, MetaData, Table, func
from sqlalchemy.exc import OperationalError
from sqlalchemy.sql import select, text

import remoulade
from remoulade import Message, QueueJoinTimeout, UnsupportedMessageEncoding, Worker, group
from remoulade.brokers.postgres import PostgresBroker, _PostgresListener
from remoulade.encoder import Encoder, MessageData
from remoulade.errors import QueueNotFound
from remoulade.helpers.pgmq_names import QUEUE_NAME_MAX_LENGTH, pgmq_table_name, physical_queue_name
from remoulade.middleware import Middleware
from remoulade.results import Results
from remoulade.results.backends import StubBackend

TEST_POSTGRES_URL = os.getenv("REMOULADE_TEST_DB_URL") or "postgresql://remoulade@localhost:5544/test"


def _count_messages(broker, queue_name="default"):
    queue_table = Table(pgmq_table_name(queue_name), MetaData(), Column("msg_id", Integer), schema="pgmq")
    with broker.client.session() as session:
        return session.execute(select(func.count()).select_from(queue_table)).scalar_one()


def _first_payload(broker, queue_name="default"):
    queue_table = Table(
        pgmq_table_name(queue_name),
        MetaData(),
        Column("msg_id", Integer),
        Column("message", JSON),
        schema="pgmq",
    )
    with broker.client.session() as session:
        row = session.execute(select(queue_table.c.message).order_by(queue_table.c.msg_id).limit(1)).one()
    return row[0]


def _count_archived_messages(broker, queue_name="default"):
    archive_table = Table(pgmq_table_name(queue_name, "a"), MetaData(), Column("msg_id", Integer), schema="pgmq")
    with broker.client.session() as session:
        return session.execute(select(func.count()).select_from(archive_table)).scalar_one()


def _queue_exists(broker, queue_name):
    with broker.client.session() as session:
        query = text("SELECT EXISTS(SELECT 1 FROM pgmq.list_queues() WHERE queue_name = :queue_name)")
        return session.execute(query, {"queue_name": physical_queue_name(queue_name)}).scalar_one()


def _expected_payload(message):
    return json.loads(message.encode_in_bytes().decode("utf-8"))


class _StubTransaction:
    """Stand-in for ``engine.begin()`` that yields a controllable connection.

    ``declare_queue`` always opens its own transaction and runs queue
    operations against that connection, so tests inject a fake connection to
    assert on the ``conn`` argument forwarded to the PGMQ client.
    """

    def __init__(self, connection):
        self._connection = connection

    def __enter__(self):
        return self._connection

    def __exit__(self, exc_type, exc, tb):
        return None


class _FakeListener:
    """Stand-in for the broker's shared LISTEN/NOTIFY listener.

    Lets tests control listener availability deterministically without opening
    a real psycopg connection or starting the dispatch thread.
    """

    def __init__(self, available):
        self.available = available

    def register(self, queue_name, event):
        pass

    def unregister(self, queue_name, event):
        pass

    def close(self):
        pass


def _install_listener(broker, *, available):
    """Replace the broker's shared listener with a controllable fake."""
    listener = _FakeListener(available)
    broker._listener = listener
    return listener


def test_postgres_broker_uses_provided_url():
    broker_url = TEST_POSTGRES_URL
    broker = PostgresBroker(url=broker_url)

    assert broker.url == broker_url


def test_postgres_broker_creates_partitioned_queue_with_default_intervals():
    broker = PostgresBroker(
        url=TEST_POSTGRES_URL,
        middleware=[],
    )
    broker.client.validate_queue_name = Mock()
    broker.client.create_partitioned_queue = Mock()
    broker.client.create_queue = Mock()
    broker.client.enable_notify = Mock()
    broker._queue_exists = Mock(return_value=False)

    conn = Mock()
    broker.client.engine.begin = Mock(return_value=_StubTransaction(conn))

    broker.declare_queue("default")

    broker.client.validate_queue_name.assert_called_once_with("default", conn=conn)
    broker.client.create_partitioned_queue.assert_called_once_with(
        "default",
        partition_interval="1 day",
        retention_interval="7 days",
        conn=conn,
    )
    broker.client.enable_notify.assert_called_once_with("default", throttle_interval_ms=250, conn=conn)
    broker.client.create_queue.assert_not_called()


def test_postgres_broker_uses_current_transaction_connection_for_queue_creation():
    broker = PostgresBroker(url=TEST_POSTGRES_URL, middleware=[])
    broker.client.validate_queue_name = Mock()
    broker.client.create_partitioned_queue = Mock()
    broker.client.enable_notify = Mock()
    broker._queue_exists = Mock(return_value=False)

    transaction_connection = Mock()

    broker.client.engine.begin = Mock(return_value=_StubTransaction(transaction_connection))

    with broker.tx():
        broker.declare_queue("default")

    broker.client.validate_queue_name.assert_called_once_with("default", conn=transaction_connection)
    broker.client.create_partitioned_queue.assert_called_once_with(
        "default",
        partition_interval="1 day",
        retention_interval="7 days",
        conn=transaction_connection,
    )
    broker.client.enable_notify.assert_called_once_with(
        "default",
        throttle_interval_ms=250,
        conn=transaction_connection,
    )


def test_postgres_broker_checks_queue_existence_on_its_transaction_connection():
    broker = PostgresBroker(url=TEST_POSTGRES_URL, middleware=[])
    broker.client.validate_queue_name = Mock()
    broker.client.create_partitioned_queue = Mock()
    broker.client.enable_notify = Mock()
    broker.client.create_indexes = Mock()
    broker.client.enable_infinite_time_partitions = Mock()
    broker.client.list_queues = Mock(return_value=[])

    transaction_connection = Mock()
    broker.client.engine.begin = Mock(return_value=_StubTransaction(transaction_connection))

    broker.declare_queue("default")

    # Reads through the transaction declare_queue opened, instead of taking a second
    # connection from the pool while that transaction holds one.
    broker.client.list_queues.assert_called_once_with(conn=transaction_connection)


def test_postgres_broker_counts_messages_outside_the_current_transaction():
    """Counting on the caller's transaction would see sends no worker can consume yet."""
    broker = PostgresBroker(url=TEST_POSTGRES_URL, middleware=[])
    broker.queues["default"] = None
    broker.client.metrics = Mock(return_value=Mock(queue_length=0))

    transaction_connection = Mock()
    broker.client.engine.begin = Mock(return_value=_StubTransaction(transaction_connection))

    with broker.tx():
        broker.join("default", min_successes=1, idle_time=0)

    broker.client.metrics.assert_called_once_with("default")


def test_postgres_broker_enables_notify_on_postgresql_queue_init():
    broker = PostgresBroker(url=TEST_POSTGRES_URL, middleware=[])
    broker.client.validate_queue_name = Mock()
    broker.client.create_partitioned_queue = Mock()
    broker.client.enable_notify = Mock()
    broker._queue_exists = Mock(return_value=False)

    conn = Mock()
    broker.client.engine.begin = Mock(return_value=_StubTransaction(conn))

    broker.declare_queue("default")

    broker.client.create_partitioned_queue.assert_called_once_with(
        "default",
        partition_interval="1 day",
        retention_interval="7 days",
        conn=conn,
    )
    broker.client.enable_notify.assert_called_once_with("default", throttle_interval_ms=250, conn=conn)


def test_postgres_broker_does_not_fail_when_enable_notify_raises(caplog):
    broker = PostgresBroker(url=TEST_POSTGRES_URL, middleware=[])
    broker.client.validate_queue_name = Mock()
    broker.client.create_partitioned_queue = Mock()
    broker.client.enable_notify = Mock(side_effect=RuntimeError("notify unavailable"))
    broker._queue_exists = Mock(return_value=False)
    broker.client.create_indexes = Mock()
    broker.client.enable_infinite_time_partitions = Mock()

    broker.declare_queue("default")

    assert "default" in broker.queues
    assert "Failed to enable LISTEN/NOTIFY" in caplog.text


def test_postgres_broker_declare_queue_is_idempotent_when_queue_already_exists():
    broker = PostgresBroker(url=TEST_POSTGRES_URL, middleware=[])
    broker.client.validate_queue_name = Mock()
    broker.client.create_partitioned_queue = Mock()
    broker.client.enable_notify = Mock()
    broker._queue_exists = Mock(return_value=True)
    broker.client.create_indexes = Mock()
    broker.client.enable_infinite_time_partitions = Mock()

    broker.declare_queue("default")

    broker.client.create_partitioned_queue.assert_not_called()
    broker.client.enable_notify.assert_not_called()
    # The queue itself is left alone, but its indexes are still ensured: a queue
    # created by a version of remoulade that predates one of them gains it here
    # instead of seq scanning every partition forever.
    # Called on the declaration's own transaction, which is closed by now, so the
    # connection is checked for being that one rather than compared to it.
    broker.client.create_indexes.assert_called_once()
    assert broker.client.create_indexes.call_args.args[0] == "default"
    assert broker.client.create_indexes.call_args.args[1] is not None
    assert "default" in broker.queues


def test_postgres_broker_poll_only_mode_opens_no_listener_and_skips_enable_notify():
    broker = PostgresBroker(url=TEST_POSTGRES_URL, middleware=[], enable_listen_notify=False)
    broker.client.validate_queue_name = Mock()
    broker.client.create_partitioned_queue = Mock()
    broker.client.enable_notify = Mock()
    broker._queue_exists = Mock(return_value=False)
    broker.client.create_indexes = Mock()
    broker.client.enable_infinite_time_partitions = Mock()

    broker.declare_queue("default")

    assert broker._listener is None
    broker.client.enable_notify.assert_not_called()


def test_postgres_broker_poll_only_consumer_never_reports_listener_available():
    broker = PostgresBroker(url=TEST_POSTGRES_URL, middleware=[], enable_listen_notify=False)
    broker.queues["default"] = None

    message = Message(queue_name="default", actor_name="do_work", args=(9,), kwargs={}, options={})
    broker.client.read = Mock(return_value=None)
    broker.client.read_with_poll = Mock(return_value=[Mock(msg_id=9, message=_expected_payload(message))])

    consumer = broker.consume("default", prefetch=1, timeout=200)
    consumed = next(consumer)

    assert consumed is not None
    assert consumer._listener_available is False
    broker.client.read.assert_not_called()
    broker.client.read_with_poll.assert_called_once()
    consumer.close()


def test_postgres_consumer_rejects_negative_timeout():
    broker = PostgresBroker(url=TEST_POSTGRES_URL, middleware=[], enable_listen_notify=False)
    broker.queues["default"] = None

    with pytest.raises(ValueError, match="timeout must be greater than or equal to 0"):
        broker.consume("default", prefetch=1, timeout=-1)

    broker.close()


def test_postgres_consumer_rejects_prefetch_below_one():
    broker = PostgresBroker(url=TEST_POSTGRES_URL, middleware=[], enable_listen_notify=False)
    broker.queues["default"] = None

    with pytest.raises(ValueError, match="prefetch must be greater than or equal to 1"):
        broker.consume("default", prefetch=0, timeout=200)

    broker.close()


def test_postgres_poll_only_consumer_reads_immediately_when_timeout_is_zero():
    broker = PostgresBroker(url=TEST_POSTGRES_URL, middleware=[], enable_listen_notify=False)
    broker.queues["default"] = None
    broker.client.read = Mock(return_value=None)
    broker.client.read_with_poll = Mock(return_value=None)

    consumer = broker.consume("default", prefetch=1, timeout=0)

    # A zero timeout is non-blocking: the polling fallback must do a single
    # immediate read and return None at once instead of polling for ~1s.
    assert next(consumer) is None
    broker.client.read.assert_called_once()
    broker.client.read_with_poll.assert_not_called()
    consumer.close()


def test_postgres_broker_shares_a_single_listener_across_consumers():
    broker = PostgresBroker(url=TEST_POSTGRES_URL, middleware=[])
    broker.queues["first"] = None
    broker.queues["second"] = None
    listener = _install_listener(broker, available=True)
    listener.register = Mock()
    listener.unregister = Mock()

    first = broker.consume("first", prefetch=1, timeout=0)
    second = broker.consume("second", prefetch=1, timeout=0)

    assert first.broker._listener is second.broker._listener
    assert listener.register.call_count == 2
    registered_queues = {call.args[0] for call in listener.register.call_args_list}
    assert registered_queues == {"first", "second"}

    first.close()
    second.close()
    assert listener.unregister.call_count == 2


def test_postgres_broker_forwards_pool_size_to_client():
    broker = PostgresBroker(url=TEST_POSTGRES_URL, middleware=[], pool_size=3)

    assert broker.client.engine.pool.size() == 3


def test_postgres_broker_uses_custom_partition_settings_when_provided():
    broker = PostgresBroker(
        url=TEST_POSTGRES_URL,
        middleware=[],
        archive_partition_interval_in_days=2,
        archive_retention_interval_in_days=14,
    )
    broker.client.validate_queue_name = Mock()
    broker.client.create_partitioned_queue = Mock()
    broker.client.enable_notify = Mock()
    broker._queue_exists = Mock(return_value=False)

    conn = Mock()
    broker.client.engine.begin = Mock(return_value=_StubTransaction(conn))

    broker.declare_queue("default")

    broker.client.create_partitioned_queue.assert_called_once_with(
        "default",
        partition_interval="2 days",
        retention_interval="14 days",
        conn=conn,
    )


def test_postgres_broker_rejects_non_json_message_encoders():
    broker = PostgresBroker(url=TEST_POSTGRES_URL, middleware=[])

    class _MessageWithInvalidJson(Encoder):
        def _encode_in_json(self, data):
            raise TypeError("not json")

        def decode_json(self, data):
            return data

        def encode_in_bytes(self, data: MessageData) -> bytes:
            return b""

        def decode_bytes(self, data: bytes) -> MessageData:
            return {}

    with pytest.raises(UnsupportedMessageEncoding):
        broker._encode_message(_MessageWithInvalidJson())


def test_postgres_broker_rejects_nested_non_json_safe_payloads():
    broker = PostgresBroker(url=TEST_POSTGRES_URL, middleware=[])
    old_encoder = remoulade.get_encoder()

    class _NestedInvalidJsonEncoder(Encoder):
        def _encode_in_json(self, data):
            return {**data, "options": {"nested": {1}}}

        def decode_json(self, data):
            return data

        def encode_in_bytes(self, data: MessageData) -> bytes:
            return b""

        def decode_bytes(self, data: bytes) -> MessageData:
            return {}

    remoulade.set_encoder(_NestedInvalidJsonEncoder())
    try:
        message = Message(queue_name="default", actor_name="do_work", args=(), kwargs={}, options={})

        with pytest.raises(UnsupportedMessageEncoding):
            broker._encode_message(message)
    finally:
        remoulade.set_encoder(old_encoder)


def test_postgres_broker_enqueue_many_sends_one_send_batch_per_queue():
    broker = PostgresBroker(url=TEST_POSTGRES_URL, middleware=[])
    broker.client = Mock()
    broker.queues = {"default": None, "other": None}

    messages = [
        Message(queue_name="default", actor_name="do_work", args=(1,), kwargs={}, options={}),
        Message(queue_name="default", actor_name="do_work", args=(2,), kwargs={}, options={}),
        Message(queue_name="other", actor_name="do_work", args=(3,), kwargs={}, options={}),
    ]

    returned = broker._enqueue_many(messages)

    assert returned == messages
    # one send_batch per queue, no per-message send
    broker.client.send.assert_not_called()
    assert broker.client.send_batch.call_count == 2
    calls_by_queue = {call.args[0]: call.args[1] for call in broker.client.send_batch.call_args_list}
    assert [payload["args"] for payload in calls_by_queue["default"]] == [(1,), (2,)]
    assert [payload["args"] for payload in calls_by_queue["other"]] == [(3,)]


def test_postgres_broker_enqueue_many_sends_one_send_batch_per_message_delay():
    broker = PostgresBroker(url=TEST_POSTGRES_URL, middleware=[])
    broker.client = Mock()
    broker.queues = {"default": None}

    messages = [
        Message(queue_name="default", actor_name="do_work", args=(1,), kwargs={}, options={"delay": 1000}),
        Message(queue_name="default", actor_name="do_work", args=(2,), kwargs={}, options={}),
        Message(queue_name="default", actor_name="do_work", args=(3,), kwargs={}, options={"delay": 1000}),
    ]

    broker.enqueue_many(messages)

    # one send_batch per distinct delay, the delayed one with a visibility date, the other without
    batches = [
        ([payload["args"] for payload in call.args[1]], call.kwargs["delay"] is not None)
        for call in broker.client.send_batch.call_args_list
    ]
    assert batches == [([(1,), (3,)], True), ([(2,)], False)]
    payloads = [payload for call in broker.client.send_batch.call_args_list for payload in call.args[1]]
    assert all("delay" not in payload["options"] for payload in payloads)


def test_postgres_broker_enqueue_many_raises_for_unknown_queue():
    broker = PostgresBroker(url=TEST_POSTGRES_URL, middleware=[])
    broker.client = Mock()
    broker.queues = {"default": None}

    with pytest.raises(QueueNotFound):
        broker._enqueue_many([Message(queue_name="missing", actor_name="do_work", args=(), kwargs={}, options={})])

    broker.client.send_batch.assert_not_called()


def test_postgres_broker_rejects_non_positive_enqueue_batch_size():
    with pytest.raises(ValueError, match="enqueue_batch_size must be greater than 0"):
        PostgresBroker(url=TEST_POSTGRES_URL, middleware=[], enqueue_batch_size=0)


def test_postgres_broker_enqueue_many_chunks_send_batch_by_enqueue_batch_size():
    broker = PostgresBroker(url=TEST_POSTGRES_URL, middleware=[], enqueue_batch_size=2)
    broker.client = Mock()
    broker.queues = {"default": None}

    messages = [
        Message(queue_name="default", actor_name="do_work", args=(index,), kwargs={}, options={}) for index in range(5)
    ]

    broker._enqueue_many(messages)

    # 5 messages, batch size 2 -> chunks of 2, 2, 1
    assert broker.client.send_batch.call_count == 3
    chunk_args = [[payload["args"] for payload in call.args[1]] for call in broker.client.send_batch.call_args_list]
    assert chunk_args == [[(0,), (1,)], [(2,), (3,)], [(4,)]]


@pytest.mark.usefixtures("postgres_broker")
def test_postgres_broker_group_run_enqueues_every_message_in_a_single_batch(postgres_broker):
    postgres_broker.declare_queue("default")

    messages = [Message(queue_name="default", actor_name="do_work", args=(i,), kwargs={}, options={}) for i in range(5)]
    with (
        patch.object(postgres_broker.client, "send_batch", wraps=postgres_broker.client.send_batch) as spy_batch,
        patch.object(postgres_broker.client, "send", wraps=postgres_broker.client.send) as spy_send,
    ):
        group(messages).run()

    assert _count_messages(postgres_broker) == 5
    spy_batch.assert_called_once()  # a single INSERT for the whole group
    spy_send.assert_not_called()


@pytest.mark.usefixtures("postgres_broker")
def test_postgres_broker_enqueue_stores_a_standard_remoulade_payload_as_jsonb(postgres_broker):
    message = Message(queue_name="default", actor_name="do_work", args=(1, 2), kwargs={"debug": True}, options={})
    postgres_broker.declare_queue(message.queue_name)

    postgres_broker.enqueue(message)

    assert _count_messages(postgres_broker) == 1
    assert _first_payload(postgres_broker) == _expected_payload(message)


@pytest.mark.usefixtures("postgres_broker")
def test_postgres_broker_uses_native_visibility_delay_without_delay_queue(postgres_broker):
    message = Message(queue_name="default", actor_name="do_work", args=(), kwargs={}, options={})
    postgres_broker.declare_queue(message.queue_name)

    postgres_broker.enqueue(message, delay=250)

    assert postgres_broker.client.read("default", vt=1) is None

    time.sleep(0.35)
    delayed = postgres_broker.client.read("default", vt=1)

    assert delayed is not None
    assert delayed.message == _expected_payload(message)


@pytest.mark.usefixtures("postgres_broker")
def test_postgres_broker_transactions_commit_and_rollback_messages(postgres_broker):
    @remoulade.actor
    def do_work():
        return 1

    postgres_broker.declare_actor(do_work)

    with postgres_broker.tx():
        do_work.send()

    with pytest.raises(ValueError), postgres_broker.tx():
        do_work.send()
        raise ValueError("rollback")

    assert _count_messages(postgres_broker) == 1


def test_postgres_consumer_uses_notification_path_when_listener_is_available():
    broker = PostgresBroker(url=TEST_POSTGRES_URL, middleware=[])
    broker.queues["default"] = None
    _install_listener(broker, available=True)

    message = Message(queue_name="default", actor_name="do_work", args=(1,), kwargs={}, options={})
    payload = _expected_payload(message)
    broker.client.read = Mock(return_value=Mock(msg_id=1, message=payload))
    broker.client.read_with_poll = Mock(return_value=[])

    consumer = broker.consume("default", prefetch=1, timeout=200)
    consumer._notify_event.wait = Mock(return_value=False)

    consumed = next(consumer)

    assert consumed is not None
    assert consumed.message_id == message.message_id
    broker.client.read.assert_called_once_with("default", vt=30, qty=1)
    broker.client.read_with_poll.assert_not_called()
    consumer._notify_event.wait.assert_not_called()
    assert consumer._listener_available is True
    consumer.close()


def test_postgres_consumer_falls_back_to_polling_when_listener_is_unavailable():
    broker = PostgresBroker(url=TEST_POSTGRES_URL, middleware=[])
    broker.queues["default"] = None
    _install_listener(broker, available=False)

    message = Message(queue_name="default", actor_name="do_work", args=(2,), kwargs={}, options={})
    payload = _expected_payload(message)
    broker.client.read = Mock(return_value=None)
    broker.client.read_with_poll = Mock(return_value=[Mock(msg_id=2, message=payload)])

    consumer = broker.consume("default", prefetch=1, timeout=200)
    consumed = next(consumer)

    assert consumed is not None
    assert consumed.message_id == message.message_id
    broker.client.read.assert_not_called()
    broker.client.read_with_poll.assert_called_once_with(
        "default",
        vt=30,
        qty=1,
        max_poll_seconds=1,
        poll_interval_ms=200,
    )
    consumer.close()


def test_postgres_consumer_keeps_listener_path_after_an_empty_cycle():
    broker = PostgresBroker(url=TEST_POSTGRES_URL, middleware=[])
    broker.queues["default"] = None
    _install_listener(broker, available=True)

    broker.client.read = Mock(return_value=None)
    broker.client.read_with_poll = Mock(return_value=[])

    consumer = broker.consume("default", prefetch=1, timeout=200)
    consumer._notify_event.wait = Mock(return_value=False)

    consumed = next(consumer)

    assert consumed is None
    assert consumer._listener_available is True
    assert broker.client.read.call_count == 2
    broker.client.read_with_poll.assert_not_called()
    consumer._notify_event.wait.assert_called_once_with(0.2)
    consumer.close()


def test_postgres_consumer_uses_broker_visibility_timeout_for_reads():
    broker = PostgresBroker(url=TEST_POSTGRES_URL, middleware=[], visibility_timeout_ms=17_000)
    broker.queues["default"] = None
    _install_listener(broker, available=False)

    message = Message(queue_name="default", actor_name="do_work", args=(5,), kwargs={}, options={})
    payload = _expected_payload(message)
    broker.client.read = Mock(return_value=None)
    broker.client.read_with_poll = Mock(return_value=[Mock(msg_id=5, message=payload)])

    consumer = broker.consume("default", prefetch=1, timeout=200)
    consumed = next(consumer)

    assert consumed is not None
    broker.client.read_with_poll.assert_called_once_with(
        "default",
        vt=17,
        qty=1,
        max_poll_seconds=1,
        poll_interval_ms=200,
    )
    consumer.close()


def test_postgres_consumer_tracks_all_prefetched_messages_for_heartbeat(monkeypatch):
    def _fake_start_heartbeat(self):
        self._heartbeat_thread = None

    monkeypatch.setattr("remoulade.brokers.postgres._PostgresConsumer._start_heartbeat", _fake_start_heartbeat)

    broker = PostgresBroker(url=TEST_POSTGRES_URL, middleware=[])
    broker.queues["default"] = None
    _install_listener(broker, available=False)

    first_message = Message(queue_name="default", actor_name="do_work", args=(1,), kwargs={}, options={})
    second_message = Message(queue_name="default", actor_name="do_work", args=(2,), kwargs={}, options={})
    broker.client.read = Mock(return_value=None)
    broker.client.read_with_poll = Mock(
        return_value=[
            Mock(msg_id=1, message=_expected_payload(first_message)),
            Mock(msg_id=2, message=_expected_payload(second_message)),
        ]
    )
    broker.client.set_vt = Mock()

    consumer = broker.consume("default", prefetch=2, timeout=200)
    consumed = next(consumer)

    assert consumed is not None
    assert consumed.message_id == first_message.message_id
    with consumer._heartbeat_message_ids_lock:
        assert consumer._heartbeat_message_ids == {1, 2}

    consumer.close()


def test_postgres_consumer_close_requeues_buffered_prefetched_messages(monkeypatch):
    def _fake_start_heartbeat(self):
        self._heartbeat_thread = None

    monkeypatch.setattr("remoulade.brokers.postgres._PostgresConsumer._start_heartbeat", _fake_start_heartbeat)

    broker = PostgresBroker(url=TEST_POSTGRES_URL, middleware=[])
    broker.queues["default"] = None
    _install_listener(broker, available=False)

    first_message = Message(queue_name="default", actor_name="do_work", args=(1,), kwargs={}, options={})
    second_message = Message(queue_name="default", actor_name="do_work", args=(2,), kwargs={}, options={})
    broker.client.read = Mock(return_value=None)
    broker.client.read_with_poll = Mock(
        return_value=[
            Mock(msg_id=1, message=_expected_payload(first_message)),
            Mock(msg_id=2, message=_expected_payload(second_message)),
        ]
    )
    broker.client.set_vt = Mock()

    consumer = broker.consume("default", prefetch=2, timeout=200)
    consumed = next(consumer)

    assert consumed is not None
    assert consumed.message_id == first_message.message_id

    consumer.close()

    broker.client.set_vt.assert_called_once_with("default", [2], 0)


def test_postgres_consumer_caps_in_flight_messages_at_prefetch(monkeypatch):
    def _fake_start_heartbeat(self):
        self._heartbeat_thread = None

    monkeypatch.setattr("remoulade.brokers.postgres._PostgresConsumer._start_heartbeat", _fake_start_heartbeat)

    broker = PostgresBroker(url=TEST_POSTGRES_URL, middleware=[])
    broker.queues["default"] = None
    _install_listener(broker, available=False)

    first_message = Message(queue_name="default", actor_name="do_work", args=(1,), kwargs={}, options={})
    second_message = Message(queue_name="default", actor_name="do_work", args=(2,), kwargs={}, options={})
    broker.client.read = Mock(return_value=None)
    broker.client.read_with_poll = Mock(
        return_value=[
            Mock(msg_id=1, message=_expected_payload(first_message)),
            Mock(msg_id=2, message=_expected_payload(second_message)),
        ]
    )
    broker.client.set_vt = Mock()

    consumer = broker.consume("default", prefetch=2, timeout=10)

    assert next(consumer) is not None
    assert next(consumer) is not None

    # Both messages are unacked: the consumer is at capacity and must not
    # read again until a slot is freed.
    assert next(consumer) is None
    broker.client.read_with_poll.assert_called_once()

    consumer.close()


def test_postgres_consumer_resumes_reading_when_an_ack_frees_capacity(monkeypatch):
    def _fake_start_heartbeat(self):
        self._heartbeat_thread = None

    monkeypatch.setattr("remoulade.brokers.postgres._PostgresConsumer._start_heartbeat", _fake_start_heartbeat)

    broker = PostgresBroker(url=TEST_POSTGRES_URL, middleware=[])
    broker.queues["default"] = None
    _install_listener(broker, available=False)

    first_message = Message(queue_name="default", actor_name="do_work", args=(1,), kwargs={}, options={})
    second_message = Message(queue_name="default", actor_name="do_work", args=(2,), kwargs={}, options={})
    broker.client.read = Mock(return_value=None)
    broker.client.read_with_poll = Mock(
        side_effect=[
            [
                Mock(msg_id=1, message=_expected_payload(first_message)),
                Mock(msg_id=2, message=_expected_payload(second_message)),
            ],
            [],
        ]
    )
    broker.client.set_vt = Mock()
    broker.client.archive = Mock()

    consumer = broker.consume("default", prefetch=2, timeout=10)

    first = next(consumer)
    assert first is not None
    assert next(consumer) is not None
    assert next(consumer) is None  # at capacity, no read issued

    consumer.ack(first)

    assert next(consumer) is None  # one slot free again: reads, queue is empty
    assert broker.client.read_with_poll.call_count == 2
    # Only the freed slot may be requested, keeping in-flight <= prefetch.
    assert broker.client.read_with_poll.call_args.kwargs["qty"] == 1

    consumer.close()


def test_postgres_consumer_falls_back_to_polling_when_listener_stops_during_wait():
    broker = PostgresBroker(url=TEST_POSTGRES_URL, middleware=[])
    broker.queues["default"] = None
    listener = _install_listener(broker, available=True)

    message = Message(queue_name="default", actor_name="do_work", args=(3,), kwargs={}, options={})
    payload = _expected_payload(message)
    broker.client.read = Mock(return_value=None)
    broker.client.read_with_poll = Mock(return_value=[Mock(msg_id=3, message=payload)])

    consumer = broker.consume("default", prefetch=1, timeout=200)

    def _wait_and_stop(_timeout):
        listener.available = False
        return False

    consumer._notify_event.wait = Mock(side_effect=_wait_and_stop)

    consumed = next(consumer)

    assert consumed is not None
    assert consumed.message_id == message.message_id
    broker.client.read.assert_called_once_with("default", vt=30, qty=1)
    broker.client.read_with_poll.assert_called_once_with(
        "default",
        vt=30,
        qty=1,
        max_poll_seconds=1,
        poll_interval_ms=200,
    )
    consumer.close()


def test_postgres_consumer_heartbeat_extends_inflight_message_visibility():
    broker = PostgresBroker(
        url=TEST_POSTGRES_URL,
        middleware=[],
        visibility_timeout_ms=2_000,
        heartbeat_interval_ms=50,
    )
    broker.queues["default"] = None
    _install_listener(broker, available=False)

    message = Message(queue_name="default", actor_name="do_work", args=(7,), kwargs={}, options={})
    payload = _expected_payload(message)
    broker.client.read = Mock(return_value=None)
    broker.client.read_with_poll = Mock(return_value=[Mock(msg_id=7, message=payload)])
    broker.client.set_vt = Mock()
    broker.client.archive = Mock()

    consumer = broker.consume("default", prefetch=1, timeout=200)
    consumed = next(consumer)
    assert consumed is not None

    deadline = time.monotonic() + 1.0
    while broker.client.set_vt.call_count == 0 and time.monotonic() < deadline:
        time.sleep(0.01)

    assert broker.client.set_vt.call_count >= 1
    queue_name, msg_ids, vt = broker.client.set_vt.call_args.args
    assert queue_name == "default"
    assert msg_ids == [7]
    assert vt == 2

    consumer.ack(consumed)
    consumer.close()


def test_postgres_consumer_decodes_payload_with_global_encoder(pydantic_encoder):
    class InputSchema(BaseModel):
        value: int

    broker = PostgresBroker(url=TEST_POSTGRES_URL, middleware=[])
    remoulade.set_broker(broker)
    broker.client.validate_queue_name = Mock()
    broker.client.create_partitioned_queue = Mock()
    broker.client.enable_notify = Mock()
    broker._queue_exists = Mock(return_value=False)
    broker.client.create_indexes = Mock()
    broker.client.enable_infinite_time_partitions = Mock()
    _install_listener(broker, available=False)

    @remoulade.actor(actor_name="typed.actor", queue_name="default")
    def typed_actor(payload: InputSchema):
        return payload.value

    broker.declare_actor(typed_actor)

    message = Message(
        queue_name="default",
        actor_name="typed.actor",
        args=(InputSchema(value=42),),
        kwargs={},
        options={},
    )
    payload = _expected_payload(message)
    broker.client.read = Mock(return_value=None)
    broker.client.read_with_poll = Mock(return_value=[Mock(msg_id=1, message=payload)])

    consumer = broker.consume("default", prefetch=1, timeout=200)
    consumed = next(consumer)

    assert consumed is not None
    assert isinstance(consumed.args[0], InputSchema)
    assert consumed.args[0].value == 42
    consumer.close()


@pytest.mark.usefixtures("postgres_broker")
def test_postgres_consumer_reads_messages_and_acks_with_delete(postgres_broker):
    message = Message(queue_name="default", actor_name="do_work", args=(42,), kwargs={}, options={})
    postgres_broker.declare_queue(message.queue_name)
    postgres_broker.enqueue(message)

    consumer = postgres_broker.consume("default", prefetch=2, timeout=200)
    consumed_message = next(consumer)
    assert consumed_message is not None
    assert consumed_message.message_id == message.message_id

    consumer.ack(consumed_message)
    consumer.close()

    assert _count_messages(postgres_broker) == 0


@pytest.mark.usefixtures("postgres_broker")
def test_postgres_consumer_nack_archives_messages(postgres_broker):
    message = Message(queue_name="default", actor_name="do_work", args=(), kwargs={}, options={})
    postgres_broker.declare_queue(message.queue_name)
    postgres_broker.enqueue(message)

    consumer = postgres_broker.consume("default", prefetch=1, timeout=200)
    consumed_message = next(consumer)

    assert consumed_message is not None
    consumer.nack(consumed_message)
    consumer.close()

    assert _count_messages(postgres_broker) == 0
    assert _count_archived_messages(postgres_broker) == 1


@pytest.mark.usefixtures("postgres_broker")
def test_postgres_consumer_requeue_restores_visibility_with_set_vt(postgres_broker):
    message = Message(queue_name="default", actor_name="do_work", args=(), kwargs={}, options={})
    postgres_broker.declare_queue(message.queue_name)
    postgres_broker.enqueue(message)

    consumer = postgres_broker.consume("default", prefetch=1, timeout=200)
    consumed_message = next(consumer)

    assert consumed_message is not None
    consumer.requeue([consumed_message])

    replayed_message = next(consumer)
    assert replayed_message is not None
    assert replayed_message.message_id == message.message_id

    consumer.ack(replayed_message)
    consumer.close()

    assert _count_messages(postgres_broker) == 0


@pytest.mark.usefixtures("postgres_broker")
def test_postgres_broker_declare_queue_creates_msg_id_index_on_all_partitions(postgres_broker):
    postgres_broker.declare_queue("default")

    with postgres_broker.client.session() as session:
        tables = (
            session.execute(
                text(
                    "SELECT tablename FROM pg_indexes "
                    "WHERE schemaname = 'pgmq' AND indexdef LIKE '%USING btree (msg_id)' "
                    "AND (tablename = 'q_default' OR tablename LIKE 'q\\_default\\_p%')"
                )
            )
            .scalars()
            .all()
        )

    assert "q_default" in tables  # the partitioned parent
    assert len(tables) > 1  # propagated to at least one partition


@pytest.mark.usefixtures("postgres_broker")
def test_postgres_broker_declare_queue_enables_infinite_time_partitions(postgres_broker):
    postgres_broker.declare_queue("default")
    with postgres_broker.client.session() as session:
        session.execute(text("UPDATE partman.part_config SET infinite_time_partitions = false"))
        session.commit()
    postgres_broker.queues.clear()  # a queue created before the flag existed, seen by a new worker

    postgres_broker.declare_queue("default")

    with postgres_broker.client.session() as session:
        flags = session.execute(
            text(
                "SELECT parent_table, infinite_time_partitions FROM partman.part_config"
                " WHERE parent_table IN ('pgmq.q_default', 'pgmq.a_default')"
            )
        ).all()
    assert sorted(flags) == [("pgmq.a_default", True), ("pgmq.q_default", True)]


@pytest.mark.usefixtures("postgres_broker")
def test_postgres_broker_skips_infinite_time_partitions_when_default_partition_has_rows(postgres_broker, caplog):
    postgres_broker.declare_queue("default")
    with postgres_broker.client.session() as session:
        session.execute(text("UPDATE partman.part_config SET infinite_time_partitions = false"))
        session.execute(
            text(
                "INSERT INTO pgmq.a_default (msg_id, vt, enqueued_at, archived_at, message)"
                " VALUES (1, now(), now() + interval '1 year', now() + interval '1 year', '{}')"
            )
        )
        session.commit()
    postgres_broker.queues.clear()

    postgres_broker.declare_queue("default")

    with postgres_broker.client.session() as session:
        flags = session.execute(
            text("SELECT parent_table, infinite_time_partitions FROM partman.part_config ORDER BY parent_table")
        ).all()
    assert flags == [("pgmq.a_default", False), ("pgmq.q_default", True)]
    assert "pgmq.a_default_default holds rows" in caplog.text


def _make_queue_idle(broker):
    """Leave the default queue as one that went idle: flag off, no partition from today on."""
    broker.declare_queue("default")
    with broker.client.session() as session:
        session.execute(text("UPDATE partman.part_config SET infinite_time_partitions = false"))
        for table in ("q_default", "a_default"):
            partitions = session.execute(
                text(
                    "SELECT partition_tablename FROM partman.show_partitions(:parent_table)"
                    " WHERE right(partition_tablename, 8) >= to_char(now(), 'YYYYMMDD')"
                ),
                {"parent_table": f"pgmq.{table}"},
            ).scalars()
            for partition in partitions.all():
                session.execute(text(f'DROP TABLE pgmq."{partition}"'))
        session.commit()
    broker.queues.clear()


@pytest.mark.usefixtures("postgres_broker")
def test_postgres_broker_declare_queue_creates_the_missing_partitions_of_an_idle_queue(postgres_broker):
    _make_queue_idle(postgres_broker)

    postgres_broker.declare_queue("default")
    postgres_broker.client.send("default", {})

    with postgres_broker.client.session() as session:
        assert session.execute(text("SELECT count(*) FROM pgmq.q_default_default")).scalar_one() == 0
        session.execute(text("SELECT partman.run_maintenance()"))


@pytest.mark.usefixtures("postgres_broker")
def test_postgres_broker_retries_infinite_time_partitions_after_a_concurrent_maintenance(postgres_broker, caplog):
    _make_queue_idle(postgres_broker)
    flags = text("SELECT DISTINCT infinite_time_partitions FROM partman.part_config")

    with postgres_broker.client.session() as session:
        session.execute(text("SELECT pg_advisory_xact_lock(hashtext('pg_partman run_maintenance'))"))
        postgres_broker.declare_queue("default")
        assert session.execute(flags).scalars().all() == [False]
    assert "created no partition for now() on pgmq.q_default" in caplog.text

    postgres_broker.queues.clear()
    postgres_broker.declare_queue("default")

    with postgres_broker.client.session() as session:
        assert session.execute(flags).scalars().all() == [True]


@pytest.mark.usefixtures("postgres_broker")
@pytest.mark.parametrize(
    ("table", "columns", "move_rows"),
    [
        ("a_default", "msg_id, archived_at", "CALL partman.partition_data_proc('pgmq.a_default')"),
        (
            "q_default",
            "read_ct, enqueued_at",
            "SELECT partman.partition_data_time('pgmq.q_default', p_override_system_value := true)",
        ),
    ],
)
def test_postgres_broker_warns_about_rows_in_the_default_partition_when_the_flag_is_on(
    postgres_broker, caplog, table, columns, move_rows
):
    postgres_broker.declare_queue("default")
    with postgres_broker.client.session() as session:
        session.execute(
            text(
                f"INSERT INTO pgmq.{table} ({columns}, vt, message)"  # noqa: S608
                " VALUES (1, now() + interval '1 year', now(), '{}')"
            )
        )
        session.commit()
    postgres_broker.queues.clear()

    postgres_broker.declare_queue("default")

    assert f"pgmq.{table}_default holds rows" in caplog.text
    assert move_rows in caplog.text


@pytest.mark.usefixtures("postgres_broker")
def test_enable_infinite_time_partitions_does_not_wait_for_a_maintenance(postgres_broker):
    _make_queue_idle(postgres_broker)

    with postgres_broker.client.session() as session:
        session.execute(text("UPDATE partman.part_config SET maintenance_last_run = now()"))
        with pytest.raises(OperationalError, match="lock timeout"):
            postgres_broker.client.enable_infinite_time_partitions("q_default", lock_timeout="100ms")


def test_postgres_broker_declares_queue_when_infinite_time_partitions_fails(caplog):
    broker = PostgresBroker(url=TEST_POSTGRES_URL, middleware=[])
    broker.client.engine.begin = Mock(return_value=_StubTransaction(Mock()))
    broker.client.validate_queue_name = Mock()
    broker.client.create_indexes = Mock()
    broker.client.enable_infinite_time_partitions = Mock(side_effect=RuntimeError("permission denied"))
    broker._queue_exists = Mock(return_value=True)

    broker.declare_queue("default")

    assert "default" in broker.queues
    assert "Failed to enable infinite_time_partitions" in caplog.text


def test_enable_infinite_time_partitions_is_a_noop_without_pg_partman():
    broker = PostgresBroker(url=TEST_POSTGRES_URL, middleware=[])
    connection = Mock()
    connection.execute.return_value.scalar_one.return_value = None
    broker.client.engine.begin = Mock(return_value=_StubTransaction(connection))

    broker.client.enable_infinite_time_partitions("q_default")

    connection.execute.assert_called_once()


@pytest.mark.usefixtures("postgres_broker")
def test_postgres_worker_processes_native_delayed_messages_without_delay_queue(postgres_broker):
    seen = []

    @remoulade.actor
    def do_work(value):
        seen.append(value)

    postgres_broker.declare_actor(do_work)
    worker = Worker(postgres_broker, worker_timeout=100, worker_threads=2)
    worker.start()
    try:
        do_work.send_with_options(args=(3,), delay=150)
        postgres_broker.join(do_work.queue_name, timeout=10_000)
        assert seen == [3]
        worker.join()
    finally:
        worker.stop()


@pytest.mark.usefixtures("postgres_broker")
def test_postgres_broker_join_times_out_while_processing_invisible_message(postgres_broker):
    started = threading.Event()
    release = threading.Event()

    @remoulade.actor
    def do_work():
        started.set()
        release.wait(timeout=5)

    postgres_broker.declare_actor(do_work)

    worker = Worker(postgres_broker, worker_timeout=100, worker_threads=1)
    worker.start()
    try:
        do_work.send()
        assert started.wait(timeout=2)

        with pytest.raises(QueueJoinTimeout):
            postgres_broker.join(do_work.queue_name, timeout=100)

        release.set()
        postgres_broker.join(do_work.queue_name, timeout=5_000)
        worker.join()
    finally:
        release.set()
        worker.stop()


@pytest.mark.usefixtures("postgres_broker")
def test_postgres_worker_processes_a_two_actor_pipeline(postgres_broker):
    seen: list[tuple[str, int]] = []

    @remoulade.actor
    def first_actor(value):
        seen.append(("first", value))
        return value + 1

    @remoulade.actor
    def second_actor(value):
        seen.append(("second", value))

    postgres_broker.declare_actor(first_actor)
    postgres_broker.declare_actor(second_actor)

    worker = Worker(postgres_broker, worker_timeout=100, worker_threads=1)
    worker.start()
    try:
        remoulade.pipeline([first_actor.message(1), second_actor.message()]).run()

        postgres_broker.join(second_actor.queue_name, timeout=10_000)
        worker.join()

        assert seen == [("first", 1), ("second", 2)]
    finally:
        worker.stop()


@pytest.mark.usefixtures("postgres_broker")
def test_postgres_consumer_listener_wakes_on_enqueue_with_listen_notify(postgres_broker):
    message = Message(queue_name="default", actor_name="do_work", args=(99,), kwargs={}, options={})
    postgres_broker.declare_queue(message.queue_name)
    consumer = postgres_broker.consume(message.queue_name, prefetch=1, timeout=1500)

    if not consumer._listener_available:
        pytest.skip("LISTEN/NOTIFY listener unavailable in this environment.")

    consumed_messages = []

    def _consume_once():
        consumed_messages.append(next(consumer))

    thread = threading.Thread(target=_consume_once)
    thread.start()
    try:
        time.sleep(0.15)
        postgres_broker.enqueue(message)
        thread.join(timeout=3)
        assert not thread.is_alive()
        assert consumed_messages
        consumed = consumed_messages[0]
        assert consumed is not None
        assert consumed.message_id == message.message_id
        consumer.ack(consumed)
    finally:
        consumer.close()


class _FakeConnection:
    """Minimal psycopg connection stand-in for listener reconnection tests."""

    def __init__(self, *, raise_on_notify=False, on_notify=None):
        self.raise_on_notify = raise_on_notify
        self.on_notify = on_notify
        self.listened = []
        self.closed = False

    def execute(self, statement):
        self.listened.append(statement)

    def notifies(self, timeout=0.5, stop_after=1):
        if self.raise_on_notify:
            self.raise_on_notify = False
            raise RuntimeError("connection lost")
        if self.on_notify is not None:
            self.on_notify()
        return []

    def close(self):
        self.closed = True


def test_listener_open_connection_relistens_every_registered_channel(monkeypatch):
    listener = _PostgresListener("postgresql://localhost/test", logging.getLogger("test"))
    listener._channel_to_queue = {
        listener._channel_for("first"): "first",
        listener._channel_for("second"): "second",
    }
    connection = _FakeConnection()
    monkeypatch.setattr("remoulade.brokers.postgres.psycopg.connect", Mock(return_value=connection))

    assert listener._open_connection() is True
    assert listener.available is True
    assert listener._connection is connection
    assert len(connection.listened) == 2


def test_listener_open_connection_failure_keeps_listener_unavailable(monkeypatch, caplog):
    listener = _PostgresListener("postgresql://localhost/test", logging.getLogger("test"))
    monkeypatch.setattr("remoulade.brokers.postgres.psycopg.connect", Mock(side_effect=OSError("database is down")))

    with caplog.at_level(logging.WARNING):
        assert listener._open_connection() is False

    assert listener.available is False
    assert listener._connection is None
    assert "Failed to open shared LISTEN/NOTIFY connection" in caplog.text


def test_listener_reconnects_after_a_connection_drop(monkeypatch):
    monkeypatch.setattr("remoulade.brokers.postgres.LISTENER_RECONNECT_BACKOFF_MIN_S", 0.01)
    monkeypatch.setattr("remoulade.brokers.postgres.LISTENER_RECONNECT_BACKOFF_MAX_S", 0.01)

    recovered = threading.Event()
    healthy_connection = _FakeConnection(on_notify=recovered.set)
    connections = [_FakeConnection(raise_on_notify=True), healthy_connection]
    connect = Mock(side_effect=connections)
    monkeypatch.setattr("remoulade.brokers.postgres.psycopg.connect", connect)

    listener = _PostgresListener("postgresql://localhost/test", logging.getLogger("test"))
    listener.register("default", threading.Event())
    try:
        assert recovered.wait(timeout=2)
        assert listener.available is True
        assert connect.call_count >= 2
        assert connections[0].closed is True
        assert len(healthy_connection.listened) == 1
    finally:
        listener.close()


def test_listener_recovers_when_initial_connection_fails(monkeypatch):
    monkeypatch.setattr("remoulade.brokers.postgres.LISTENER_RECONNECT_BACKOFF_MIN_S", 0.01)
    monkeypatch.setattr("remoulade.brokers.postgres.LISTENER_RECONNECT_BACKOFF_MAX_S", 0.01)

    recovered = threading.Event()
    healthy_connection = _FakeConnection(on_notify=recovered.set)
    connect = Mock(side_effect=[OSError("database is down"), healthy_connection])
    monkeypatch.setattr("remoulade.brokers.postgres.psycopg.connect", connect)

    listener = _PostgresListener("postgresql://localhost/test", logging.getLogger("test"))
    listener.register("default", threading.Event())
    try:
        assert recovered.wait(timeout=2)
        assert listener.available is True
        assert connect.call_count >= 2
    finally:
        listener.close()


def test_listener_close_stops_the_dispatch_thread(monkeypatch):
    connection = _FakeConnection()
    monkeypatch.setattr("remoulade.brokers.postgres.psycopg.connect", Mock(return_value=connection))

    listener = _PostgresListener("postgresql://localhost/test", logging.getLogger("test"))
    listener.register("default", threading.Event())

    listener.close()

    assert listener.available is False
    assert connection.closed is True
    assert listener._thread is not None
    assert listener._thread.is_alive() is False


# End-to-end tests running a real Worker against PGMQ, exercising the
# middleware-driven behaviours (retries, results, groups) that the unit tests
# above stub out. These validate the broker's ack/nack/requeue/heartbeat
# interplay through the full message lifecycle, not just in isolation.


@pytest.mark.usefixtures("postgres_broker")
def test_postgres_worker_retries_failed_message_then_succeeds(postgres_broker):
    attempts = []

    @remoulade.actor(max_retries=3, min_backoff=50, max_backoff=50, jitter=False)
    def flaky():
        attempts.append(1)
        if len(attempts) < 2:
            raise RuntimeError("boom")

    postgres_broker.declare_actor(flaky)

    worker = Worker(postgres_broker, worker_timeout=100, worker_threads=1)
    worker.start()
    try:
        flaky.send()
        postgres_broker.join(flaky.queue_name, timeout=10_000)
        worker.join()

        # The actor ran twice: the failed attempt, then the retry that succeeded.
        assert len(attempts) == 2
        # The failed attempt is archived (acked) and a delayed retry enqueued;
        # the successful retry is archived too. Nothing is left in the queue.
        assert _count_messages(postgres_broker) == 0
        assert _count_archived_messages(postgres_broker) == 2
    finally:
        worker.stop()


@pytest.mark.usefixtures("postgres_broker")
def test_postgres_worker_archives_message_when_retries_exhausted(postgres_broker):
    attempts = []

    @remoulade.actor(max_retries=1, min_backoff=50, max_backoff=50, jitter=False)
    def always_fails():
        attempts.append(1)
        raise RuntimeError("boom")

    postgres_broker.declare_actor(always_fails)

    worker = Worker(postgres_broker, worker_timeout=100, worker_threads=1)
    worker.start()
    try:
        always_fails.send()
        postgres_broker.join(always_fails.queue_name, timeout=10_000)
        worker.join()

        # max_retries=1 -> one initial attempt plus one retry, then it is failed.
        assert len(attempts) == 2
        # Both the acked retry-source and the nacked exhausted message end up
        # archived; an empty queue proves the nack does not leave the message
        # invisible to be redelivered forever (PostgresBroker has no DLQ).
        assert _count_messages(postgres_broker) == 0
        assert _count_archived_messages(postgres_broker) == 2
    finally:
        worker.stop()


@pytest.mark.usefixtures("postgres_broker")
def test_postgres_worker_stores_and_retrieves_actor_result(postgres_broker):
    postgres_broker.add_middleware(Results(backend=StubBackend()))

    @remoulade.actor(store_results=True)
    def do_work():
        return 42

    postgres_broker.declare_actor(do_work)

    worker = Worker(postgres_broker, worker_timeout=100, worker_threads=1)
    worker.start()
    try:
        message = do_work.send()
        postgres_broker.join(do_work.queue_name, timeout=10_000)
        worker.join()

        assert message.result.get(block=True) == 42
    finally:
        worker.stop()


@pytest.mark.usefixtures("postgres_broker")
def test_postgres_worker_runs_group_with_results(postgres_broker):
    postgres_broker.add_middleware(Results(backend=StubBackend()))

    @remoulade.actor(store_results=True)
    def square(value):
        return value * value

    postgres_broker.declare_actor(square)

    worker = Worker(postgres_broker, worker_timeout=100, worker_threads=4)
    worker.start()
    try:
        g = group([square.message(value) for value in range(4)])
        g.run()
        postgres_broker.join(square.queue_name, timeout=10_000)
        worker.join()

        assert sorted(g.results.get(block=True)) == [0, 1, 4, 9]
    finally:
        worker.stop()


def test_listener_wakes_all_consumers_on_a_queue_and_unregister_spares_siblings():
    listener = _PostgresListener("postgresql://localhost/test", logging.getLogger("test"))
    # Skip starting the dispatch thread: this test only exercises wake routing.
    listener._started = True

    first, second = threading.Event(), threading.Event()
    listener.register("default", first)
    listener.register("default", second)
    channel = listener._channel_for("default")

    # A notification on the shared queue wakes every registered consumer.
    listener._wake_channel(channel)
    assert first.is_set()
    assert second.is_set()
    first.clear()
    second.clear()

    # One consumer leaving must not stop notifications for its sibling.
    listener.unregister("default", first)
    listener._wake_channel(channel)
    assert not first.is_set()
    assert second.is_set()

    # The channel routing is dropped only once the last consumer leaves.
    listener.unregister("default", second)
    assert channel not in listener._channel_to_queue
    assert "default" not in listener._events


class _DeclareRecorder(Middleware):
    def __init__(self):
        self.declared = []

    def before_declare_queue(self, broker, queue_name):
        self.declared.append(("before", queue_name))

    def after_declare_queue(self, broker, queue_name):
        self.declared.append(("after", queue_name))


class _RecordingListener(_FakeListener):
    def __init__(self, available):
        super().__init__(available)
        self.calls = []

    def register(self, queue_name, event):
        self.calls.append(("register", queue_name))

    def unregister(self, queue_name, event):
        self.calls.append(("unregister", queue_name))


def test_postgres_broker_declares_a_dotted_queue_under_its_pgmq_name():
    recorder = _DeclareRecorder()
    broker = PostgresBroker(url=TEST_POSTGRES_URL, middleware=[recorder])
    broker.client.validate_queue_name = Mock()
    broker.client.list_queues = Mock(return_value=[])
    broker.client.create_partitioned_queue = Mock()
    broker.client.enable_notify = Mock()
    broker.client.create_indexes = Mock()
    conn = Mock()
    broker.client.engine.begin = Mock(return_value=_StubTransaction(conn))

    broker.declare_queue("etl.low")

    assert conn.execute.call_args.args[1] == {"k": "remoulade.declare_queue.etl__low"}
    broker.client.validate_queue_name.assert_called_once_with("etl__low", conn=conn)
    broker.client.list_queues.assert_called_once_with(conn=conn)
    broker.client.create_partitioned_queue.assert_called_once_with(
        "etl__low",
        partition_interval="1 day",
        retention_interval="7 days",
        conn=conn,
    )
    broker.client.enable_notify.assert_called_once_with("etl__low", throttle_interval_ms=250, conn=conn)
    broker.client.create_indexes.assert_called_once_with("etl__low", conn)
    assert list(broker.queues) == ["etl.low"]
    assert recorder.declared == [("before", "etl.low"), ("after", "etl.low")]


def test_postgres_broker_finds_an_existing_dotted_queue_by_its_pgmq_name():
    broker = PostgresBroker(url=TEST_POSTGRES_URL, middleware=[])
    broker.client.validate_queue_name = Mock()
    broker.client.list_queues = Mock(return_value=[Mock(queue_name="etl__low")])
    broker.client.create_partitioned_queue = Mock()
    broker.client.create_indexes = Mock()
    broker.client.engine.begin = Mock(return_value=_StubTransaction(Mock()))

    broker.declare_queue("etl.low")

    broker.client.create_partitioned_queue.assert_not_called()
    assert broker.client.create_indexes.call_args.args[0] == "etl__low"


@pytest.mark.parametrize("queue_name", ["etl__low", "etl_.low", "Etl.low", "sales.DQ", "a." * 16 + "a"])
def test_postgres_broker_refuses_to_declare_an_ambiguous_queue_name(queue_name):
    broker = PostgresBroker(url=TEST_POSTGRES_URL, middleware=[])
    broker.client.engine.begin = Mock()

    with pytest.raises(ValueError, match="not a usable queue name"):
        broker.declare_queue(queue_name)

    broker.client.engine.begin.assert_not_called()
    assert broker.queues == {}


def test_postgres_broker_sends_flushes_and_counts_on_the_pgmq_name_of_a_dotted_queue():
    broker = PostgresBroker(url=TEST_POSTGRES_URL, middleware=[])
    broker.queues["etl.low"] = None
    broker.client.send = Mock()
    broker.client.send_batch = Mock()
    broker.client.purge = Mock()
    broker.client.metrics = Mock(return_value=Mock(queue_length=0))
    first = Message(queue_name="etl.low", actor_name="do_work", args=(1,), kwargs={}, options={})
    second = Message(queue_name="etl.low", actor_name="do_work", args=(2,), kwargs={}, options={})

    broker.enqueue(first)
    broker.enqueue_many([first, second])
    broker.flush("etl.low")
    broker.join("etl.low", min_successes=1, idle_time=0)

    assert broker.client.send.call_args.args[0] == "etl__low"
    assert broker.client.send_batch.call_args.args[0] == "etl__low"
    assert len(broker.client.send_batch.call_args.args[1]) == 2
    broker.client.purge.assert_called_once_with("etl__low", conn=None)
    broker.client.metrics.assert_called_once_with("etl__low")


@pytest.mark.parametrize("listener_available", [True, False])
def test_postgres_consumer_reads_and_acks_on_the_pgmq_name_of_a_dotted_queue(listener_available):
    broker = PostgresBroker(
        url=TEST_POSTGRES_URL,
        middleware=[],
        visibility_timeout_ms=2_000,
        heartbeat_interval_ms=50,
    )
    broker.queues["etl.low"] = None
    listener = _RecordingListener(available=listener_available)
    broker._listener = listener

    first = Message(queue_name="etl.low", actor_name="do_work", args=(1,), kwargs={}, options={})
    second = Message(queue_name="etl.low", actor_name="do_work", args=(2,), kwargs={}, options={})
    rows = [Mock(msg_id=1, message=_expected_payload(first)), Mock(msg_id=2, message=_expected_payload(second))]
    broker.client.read = Mock(return_value=rows)
    broker.client.read_with_poll = Mock(return_value=rows)
    broker.client.set_vt = Mock()
    broker.client.archive = Mock()

    consumer = broker.consume("etl.low", prefetch=2, timeout=200)
    consumed = next(consumer)
    deadline = time.monotonic() + 1.0
    while broker.client.set_vt.call_count == 0 and time.monotonic() < deadline:
        time.sleep(0.01)
    consumer.ack(consumed)
    consumer.close()

    reader = broker.client.read if listener_available else broker.client.read_with_poll
    assert reader.call_args.args[0] == "etl__low"
    assert broker.client.set_vt.call_count >= 2
    assert {call.args[0] for call in broker.client.set_vt.call_args_list} == {"etl__low"}
    broker.client.set_vt.assert_called_with("etl__low", [2], 0)
    broker.client.archive.assert_called_once_with("etl__low", 1)
    assert listener.calls == [("register", "etl.low"), ("unregister", "etl.low")]
    assert consumer.queue_name == "etl.low"


def test_listener_listens_on_the_lowercase_pgmq_channel_of_a_dotted_queue():
    listener = _PostgresListener("postgresql://localhost/test", logging.getLogger("test"))
    listener._started = True
    event = threading.Event()

    listener.register("etl.low", event)
    connection = _FakeConnection()
    listener._connection = connection
    listener._drain_pending_listen()
    listener._wake_channel("pgmq.q_etl__low.INSERT")

    assert listener._channel_for("etl.low") == "pgmq.q_etl__low.INSERT"
    assert listener._channel_to_queue == {"pgmq.q_etl__low.INSERT": "etl.low"}
    assert set(listener._events) == {"etl.low"}
    assert connection.listened == [
        psycopg_sql.SQL("LISTEN {}").format(psycopg_sql.Identifier("pgmq.q_etl__low.INSERT")),
    ]
    assert event.is_set()


@pytest.mark.usefixtures("postgres_broker")
def test_postgres_broker_creates_a_dotted_queue_under_its_pgmq_name(postgres_broker):
    postgres_broker.declare_queue("etl.low")

    queue_names = {queue.queue_name for queue in postgres_broker.client.list_queues()}
    with postgres_broker.client.session() as session:
        parent_tables = set(
            session.execute(
                text("SELECT parent_table FROM partman.part_config WHERE parent_table LIKE 'pgmq.%etl%'")
            ).scalars()
        )
        index_names = set(
            session.execute(
                text(
                    "SELECT indexname FROM pg_indexes "
                    "WHERE schemaname = 'pgmq' AND tablename IN ('q_etl__low', 'a_etl__low')"
                )
            ).scalars()
        )

    assert "etl.low" in postgres_broker.queues
    assert "etl__low" in queue_names
    assert "etl.low" not in queue_names
    assert _queue_exists(postgres_broker, "etl.low")
    assert parent_tables == {"pgmq.q_etl__low", "pgmq.a_etl__low"}
    assert {"q_etl__low_msg_id_idx", "a_etl__low_msg_id_idx"} <= index_names

    postgres_broker.queues.pop("etl.low")
    postgres_broker.declare_queue("etl.low")
    assert {queue.queue_name for queue in postgres_broker.client.list_queues()} == queue_names


@pytest.mark.usefixtures("postgres_broker")
def test_postgres_consumer_consumes_requeues_and_archives_on_a_dotted_queue(postgres_broker):
    message = Message(queue_name="etl.low", actor_name="do_work", args=(1,), kwargs={}, options={})
    postgres_broker.declare_queue("etl.low")
    postgres_broker.enqueue(message)

    assert _count_messages(postgres_broker, "etl.low") == 1
    assert _first_payload(postgres_broker, "etl.low") == _expected_payload(message)
    assert postgres_broker._count_enqueued_messages("etl.low") == 1

    consumer = postgres_broker.consume("etl.low", prefetch=1, timeout=200)
    try:
        consumed = next(consumer)
        assert consumed is not None
        consumer.requeue([consumed])
        replayed = next(consumer)
        assert replayed is not None
        assert replayed.message_id == message.message_id
        consumer.ack(replayed)
    finally:
        consumer.close()

    assert _count_messages(postgres_broker, "etl.low") == 0
    assert _count_archived_messages(postgres_broker, "etl.low") == 1


@pytest.mark.usefixtures("postgres_broker")
def test_postgres_broker_joins_and_flushes_a_dotted_queue(postgres_broker):
    postgres_broker.declare_queue("etl.low")
    postgres_broker.enqueue_many(
        [Message(queue_name="etl.low", actor_name="do_work", args=(i,), kwargs={}, options={}) for i in range(3)]
    )

    assert _count_messages(postgres_broker, "etl.low") == 3
    with pytest.raises(QueueJoinTimeout):
        postgres_broker.join("etl.low", min_successes=1, idle_time=10, timeout=100)

    postgres_broker.flush("etl.low")

    assert _count_messages(postgres_broker, "etl.low") == 0
    postgres_broker.join("etl.low", min_successes=1, idle_time=10, timeout=1_000)


@pytest.mark.usefixtures("postgres_broker")
@pytest.mark.parametrize("queue_name", ["etl.low", "default"])
def test_postgres_consumer_is_woken_on_the_pgmq_channel_of_its_queue(postgres_broker, queue_name):
    message = Message(queue_name=queue_name, actor_name="do_work", args=(99,), kwargs={}, options={})
    postgres_broker.declare_queue(queue_name)
    consumer = postgres_broker.consume(queue_name, prefetch=1, timeout=20_000)
    assert consumer._listener_available

    consumed_messages = []
    thread = threading.Thread(target=lambda: consumed_messages.append(next(consumer)))
    thread.start()
    try:
        time.sleep(0.3)
        started = time.monotonic()
        postgres_broker.enqueue(message)
        with postgres_broker.client.engine.begin() as connection:
            connection.execute(
                text("SELECT pg_notify('pgmq.' || pgmq.format_table_name(:queue, 'q') || '.INSERT', NULL)"),
                {"queue": physical_queue_name(queue_name)},
            )
        thread.join(timeout=5)
        elapsed = time.monotonic() - started

        assert not thread.is_alive()
        assert elapsed < 5
        assert consumed_messages[0] is not None
        assert consumed_messages[0].message_id == message.message_id
        consumer.ack(consumed_messages[0])
    finally:
        consumer.close()
        thread.join(timeout=5)


@pytest.mark.usefixtures("postgres_broker")
def test_postgres_metrics_name_a_dotted_queue_by_its_pgmq_name(postgres_broker):
    postgres_broker.declare_queue("etl.low")
    postgres_broker.enqueue(Message(queue_name="etl.low", actor_name="do_work", args=(), kwargs={}, options={}))

    metrics = {metric.queue_name: metric for metric in postgres_broker.client.metrics_all()}

    assert "etl__low" in metrics
    assert metrics["etl__low"].queue_length == 1
    assert postgres_broker.client.metrics("etl__low").queue_length == 1


@pytest.mark.usefixtures("postgres_broker")
def test_postgres_worker_processes_an_actor_on_a_dotted_queue(postgres_broker):
    seen = []

    @remoulade.actor(queue_name="etl.low")
    def do_work(value):
        seen.append(value)

    postgres_broker.declare_actor(do_work)
    worker = Worker(postgres_broker, worker_timeout=100, worker_threads=1)
    worker.start()
    try:
        do_work.send(5)
        postgres_broker.join("etl.low", timeout=10_000)
        worker.join()
    finally:
        worker.stop()

    assert seen == [5]
    assert _count_archived_messages(postgres_broker, "etl.low") == 1


DOTTED_QUEUE_NAMES = ["read.high", "read.medium", "read.low", "write.high", "notify.cayzn", "notify.target_env"]


def _partition_names(broker, table_name):
    query = text(
        "SELECT child.relname FROM pg_inherits "
        "JOIN pg_class AS parent ON parent.oid = pg_inherits.inhparent "
        "JOIN pg_class AS child ON child.oid = pg_inherits.inhrelid "
        "JOIN pg_namespace ON pg_namespace.oid = parent.relnamespace "
        "WHERE pg_namespace.nspname = 'pgmq' AND parent.relname = :table_name"
    )
    with broker.client.session() as session:
        return set(session.execute(query, {"table_name": table_name}).scalars())


@pytest.mark.usefixtures("postgres_broker")
def test_postgres_broker_partitions_every_dotted_queue_under_its_pgmq_name(postgres_broker):
    for queue_name in DOTTED_QUEUE_NAMES:
        postgres_broker.declare_queue(queue_name)

    pgmq_queue_names = {queue.queue_name for queue in postgres_broker.client.list_queues()}
    with postgres_broker.client.session() as session:
        parent_tables = set(
            session.execute(
                text("SELECT parent_table FROM partman.part_config WHERE parent_table LIKE 'pgmq.%'")
            ).scalars()
        )

    assert list(postgres_broker.queues) == DOTTED_QUEUE_NAMES
    assert pgmq_queue_names == {
        "read__high",
        "read__medium",
        "read__low",
        "write__high",
        "notify__cayzn",
        "notify__target_env",
    }
    assert parent_tables == {
        f"pgmq.{pgmq_table_name(queue_name, prefix)}" for queue_name in DOTTED_QUEUE_NAMES for prefix in ("q", "a")
    }
    for queue_name in DOTTED_QUEUE_NAMES:
        for prefix in ("q", "a"):
            table_name = pgmq_table_name(queue_name, prefix)
            partition_names = _partition_names(postgres_broker, table_name)
            assert partition_names
            assert all(partition_name.startswith(f"{table_name}_") for partition_name in partition_names)


@pytest.mark.usefixtures("postgres_broker")
def test_postgres_broker_keeps_neighbouring_queue_names_apart(postgres_broker):
    neighbours = ["a.b", "a_b", "a-b"]
    for queue_name in neighbours:
        postgres_broker.declare_queue(queue_name)
    postgres_broker.enqueue(Message(queue_name="a.b", actor_name="do_work", args=(), kwargs={}, options={}))

    with pytest.raises(ValueError, match="must not contain"):
        postgres_broker.declare_queue("a__b")

    assert {queue.queue_name for queue in postgres_broker.client.list_queues()} == {"a__b", "a_b", "a-b"}
    assert list(postgres_broker.queues) == neighbours
    assert [_count_messages(postgres_broker, queue_name) for queue_name in neighbours] == [1, 0, 0]


@pytest.mark.usefixtures("postgres_broker")
def test_postgres_broker_delays_a_message_on_a_dotted_queue(postgres_broker):
    message = Message(queue_name="read.low", actor_name="do_work", args=(), kwargs={}, options={})
    postgres_broker.declare_queue("read.low")
    postgres_broker.enqueue(message, delay=60_000)

    with postgres_broker.client.session() as session:
        seconds_until_visible = session.execute(
            text('SELECT EXTRACT(EPOCH FROM vt - clock_timestamp()) FROM pgmq."q_read__low"')
        ).scalar_one()
    consumer = postgres_broker.consume("read.low", prefetch=1, timeout=0)
    try:
        assert next(consumer) is None
    finally:
        consumer.close()

    assert 50 < seconds_until_visible <= 60
    assert _count_messages(postgres_broker, "read.low") == 1


@pytest.mark.usefixtures("postgres_broker")
def test_postgres_worker_retries_with_backoff_on_a_dotted_queue(postgres_broker):
    attempts = []

    @remoulade.actor(queue_name="read.low", max_retries=3, min_backoff=50, max_backoff=50, jitter=False)
    def flaky():
        attempts.append(1)
        if len(attempts) < 2:
            raise RuntimeError("boom")

    postgres_broker.declare_actor(flaky)
    worker = Worker(postgres_broker, worker_timeout=100, worker_threads=1)
    worker.start()
    try:
        flaky.send()
        postgres_broker.join("read.low", timeout=10_000)
        worker.join()
    finally:
        worker.stop()

    assert len(attempts) == 2
    assert _count_messages(postgres_broker, "read.low") == 0
    assert _count_archived_messages(postgres_broker, "read.low") == 2


@pytest.mark.usefixtures("postgres_broker")
def test_postgres_worker_escalates_a_retry_to_another_dotted_queue(postgres_broker):
    attempts = []

    @remoulade.actor(
        queue_name="read.low",
        alternative_queues=["read.medium", "read.high"],
        escalation_queue_mapping={"read.low": "read.medium", "read.medium": "read.high"},
        max_retries=3,
        min_backoff=50,
        max_backoff=50,
        jitter=False,
    )
    def flaky():
        attempts.append(1)
        if len(attempts) < 2:
            raise RuntimeError("boom")

    postgres_broker.declare_actor(flaky)
    worker = Worker(postgres_broker, worker_timeout=100, worker_threads=1)
    worker.start()
    try:
        flaky.send()
        postgres_broker.join("read.low", timeout=10_000)
        postgres_broker.join("read.medium", timeout=10_000)
        worker.join()
    finally:
        worker.stop()

    assert len(attempts) == 2
    assert [_count_messages(postgres_broker, name) for name in ("read.low", "read.medium", "read.high")] == [0, 0, 0]
    assert [_count_archived_messages(postgres_broker, name) for name in ("read.low", "read.medium", "read.high")] == [
        1,
        1,
        0,
    ]


@pytest.mark.usefixtures("postgres_broker")
def test_postgres_worker_processes_an_actor_on_its_dotted_alternative_queues(postgres_broker):
    seen = []

    @remoulade.actor(queue_name="read.medium", alternative_queues=["write.high", "read.high", "read.low"])
    def do_work(value):
        seen.append(value)

    postgres_broker.declare_actor(do_work)
    worker = Worker(postgres_broker, worker_timeout=100, worker_threads=1)
    worker.start()
    try:
        do_work.send(1)
        do_work.send_with_options(args=(2,), queue_name="read.low")
        do_work.send_with_options(args=(3,), queue_name="write.high")
        for queue_name in do_work.queue_names:
            postgres_broker.join(queue_name, timeout=10_000)
        worker.join()
    finally:
        worker.stop()

    assert sorted(seen) == [1, 2, 3]
    assert {
        queue_name: _count_archived_messages(postgres_broker, queue_name) for queue_name in do_work.queue_names
    } == {
        "read.medium": 1,
        "write.high": 1,
        "read.high": 0,
        "read.low": 1,
    }


@pytest.mark.usefixtures("postgres_broker")
def test_postgres_worker_runs_a_pipeline_across_dotted_queues(postgres_broker):
    seen = []

    @remoulade.actor(queue_name="read.high")
    def first_actor(value):
        seen.append(("first", value))
        return value + 1

    @remoulade.actor(queue_name="write.high")
    def second_actor(value):
        seen.append(("second", value))

    postgres_broker.declare_actor(first_actor)
    postgres_broker.declare_actor(second_actor)
    worker = Worker(postgres_broker, worker_timeout=100, worker_threads=1)
    worker.start()
    try:
        remoulade.pipeline([first_actor.message(1), second_actor.message()]).run()
        postgres_broker.join("read.high", timeout=10_000)
        postgres_broker.join("write.high", timeout=10_000)
        worker.join()
    finally:
        worker.stop()

    assert seen == [("first", 1), ("second", 2)]
    assert _count_archived_messages(postgres_broker, "read.high") == 1
    assert _count_archived_messages(postgres_broker, "write.high") == 1


@pytest.mark.usefixtures("postgres_broker")
def test_postgres_worker_enqueues_on_failure_onto_a_dotted_queue(postgres_broker):
    failures = []

    @remoulade.actor(queue_name="notify.cayzn")
    def on_failure(actor_name, exception_name, exception_args, args, kwargs):
        failures.append((actor_name, exception_name))

    @remoulade.actor(queue_name="read.low")
    def fail_actor():
        raise RuntimeError("boom")

    postgres_broker.declare_actor(on_failure)
    postgres_broker.declare_actor(fail_actor)
    worker = Worker(postgres_broker, worker_timeout=100, worker_threads=1)
    worker.start()
    try:
        fail_actor.send_with_options(on_failure=on_failure)
        postgres_broker.join("read.low", timeout=10_000)
        postgres_broker.join("notify.cayzn", timeout=10_000)
        worker.join()
    finally:
        worker.stop()

    assert failures == [("fail_actor", "RuntimeError")]
    assert _count_archived_messages(postgres_broker, "read.low") == 1
    assert _count_archived_messages(postgres_broker, "notify.cayzn") == 1


LONGEST_PGMQ_QUEUE_NAME = "a." * 15 + "ab"


def _relation_names(broker, schema, pattern):
    query = text(
        "SELECT pg_class.relname FROM pg_class "
        "JOIN pg_namespace ON pg_namespace.oid = pg_class.relnamespace "
        "WHERE pg_namespace.nspname = :schema AND pg_class.relname LIKE :pattern"
    )
    with broker.client.session() as session:
        return set(session.execute(query, {"schema": schema, "pattern": pattern}).scalars())


@pytest.mark.usefixtures("postgres_broker")
@pytest.mark.parametrize(
    "queue_name",
    ["clickhouse.stream.high", "reconciliation-bookings", "notify.target_env", LONGEST_PGMQ_QUEUE_NAME],
)
def test_postgres_broker_keeps_the_identifiers_of_a_long_queue_name_whole(postgres_broker, queue_name):
    postgres_broker.declare_queue(queue_name)
    pgmq_queue_name = physical_queue_name(queue_name)
    queue_table, archive_table = pgmq_table_name(queue_name), pgmq_table_name(queue_name, "a")

    pgmq_relations = _relation_names(postgres_broker, "pgmq", f"%{pgmq_queue_name}%")
    partman_relations = _relation_names(postgres_broker, "partman", f"%{pgmq_queue_name}%")

    assert {queue_table, archive_table, f"{queue_table}_msg_id_idx", f"{archive_table}_msg_id_idx"} <= pgmq_relations
    assert partman_relations == {f"template_pgmq_{queue_table}", f"template_pgmq_{archive_table}"}
    for table_name in (queue_table, archive_table):
        partition_names = _partition_names(postgres_broker, table_name)
        assert f"{table_name}_default" in partition_names
        assert all(
            re.fullmatch(rf"{re.escape(table_name)}_(default|p\d{{8}})", partition_name)
            for partition_name in partition_names
        )


@pytest.mark.usefixtures("postgres_broker")
def test_postgres_broker_keeps_two_longest_queue_names_apart(postgres_broker):
    first, second = LONGEST_PGMQ_QUEUE_NAME, "a." * 15 + "ac"
    postgres_broker.declare_queue(first)
    postgres_broker.declare_queue(second)
    postgres_broker.enqueue(Message(queue_name=second, actor_name="do_work", args=(), kwargs={}, options={}))

    consumer = postgres_broker.consume(second, prefetch=1, timeout=200)
    try:
        consumed = next(consumer)
        assert consumed is not None
        consumer.ack(consumed)
    finally:
        consumer.close()

    assert len(physical_queue_name(first)) == QUEUE_NAME_MAX_LENGTH
    assert [_count_messages(postgres_broker, name) for name in (first, second)] == [0, 0]
    assert [_count_archived_messages(postgres_broker, name) for name in (first, second)] == [0, 1]


@pytest.mark.usefixtures("postgres_broker")
def test_postgres_worker_labels_its_metrics_and_hooks_with_the_queue_name(postgres_broker):
    prometheus = pytest.importorskip("remoulade.middleware.prometheus")
    metrics = prometheus.Prometheus()
    processed_queue_names = []

    class _QueueNameRecorder(Middleware):
        def before_process_message(self, broker, message):
            processed_queue_names.append(message.queue_name)

    postgres_broker.add_middleware(metrics)
    postgres_broker.add_middleware(_QueueNameRecorder())
    attempts = []

    @remoulade.actor(queue_name="read.low", max_retries=1, min_backoff=50, max_backoff=50, jitter=False)
    def flaky():
        attempts.append(1)
        if len(attempts) < 2:
            raise RuntimeError("boom")

    postgres_broker.declare_actor(flaky)
    with patch("prometheus_client.start_http_server"):
        worker = Worker(postgres_broker, worker_timeout=100, worker_threads=1)
        worker.start()
        try:
            flaky.send()
            postgres_broker.join("read.low", timeout=10_000)
            worker.join()
        finally:
            worker.stop()

    labels = {"queue_name": "read.low", "actor_name": "flaky"}
    pgmq_labels = {"queue_name": "read__low", "actor_name": "flaky"}
    assert postgres_broker.get_declared_queues() == {"read.low"}
    assert processed_queue_names == ["read.low", "read.low"]
    assert metrics.registry.get_sample_value("remoulade_message_duration_milliseconds_count", labels) == 2
    assert metrics.registry.get_sample_value("remoulade_message_errors_total", labels) == 1
    assert metrics.registry.get_sample_value("remoulade_message_retries_total", labels) == 1
    assert metrics.registry.get_sample_value("remoulade_message_duration_milliseconds_count", pgmq_labels) is None

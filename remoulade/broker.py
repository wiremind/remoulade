# This file is a part of Remoulade.
#
# Copyright (C) 2017,2018 CLEARTYPE SRL <bogdan@cleartype.io>
#
# Remoulade is free software; you can redistribute it and/or modify it
# under the terms of the GNU Lesser General Public License as published by
# the Free Software Foundation, either version 3 of the License, or (at
# your option) any later version.
#
# Remoulade is distributed in the hope that it will be useful, but WITHOUT
# ANY WARRANTY; without even the implied warranty of MERCHANTABILITY or
# FITNESS FOR A PARTICULAR PURPOSE. See the GNU Lesser General Public
# License for more details.
#
# You should have received a copy of the GNU Lesser General Public License
# along with this program.  If not, see <http://www.gnu.org/licenses/>.
from collections.abc import Iterable
from contextlib import contextmanager, suppress
from queue import Queue
from typing import TYPE_CHECKING, Any, TypeVar

from .cancel import Cancel, CancelBackend
from .concurrent import ConcurrencyBackend, Concurrent
from .errors import (
    ActorNotFound,
    NoCancelBackend,
    NoConcurrencyBackend,
    NoRateLimitBackend,
    NoResultBackend,
    NoStateBackend,
)
from .logging import get_logger
from .middleware import (
    AgeLimit,
    CatchError,
    CurrentMessage,
    Heartbeat,
    LoggingMetadata,
    MaxMemory,
    MaxTasks,
    MiddlewareError,
    Pipelines,
    Retries,
    ShutdownNotifications,
    TimeLimit,
    WorkerThreadLogging,
    default_middleware,
)
from .results import ResultBackend, Results
from .state import MessageState, StateBackend

if TYPE_CHECKING:
    from .actor import Actor
    from .message import Message
    from .middleware import Middleware
    from .rate_limits import RateLimitBackend

    M = TypeVar("M", bound=Middleware)
#: The global broker instance.
global_broker: "Broker | None" = None

#: A list of extra middleware that will be added to every new instance of Broker
extra_default_middleware: "list[Middleware]" = []


def _get_middleware_order():
    #: The order in which middlewares are sorted
    middleware_order = [
        WorkerThreadLogging,
        Heartbeat,
        AgeLimit,
        TimeLimit,
        ShutdownNotifications,
        Pipelines,
        Results,
        CatchError,
        Retries,
        CurrentMessage,
        LoggingMetadata,
        MaxMemory,
        MaxTasks,
        MessageState,
        Cancel,
        Concurrent,
    ]

    # The rate-limit middleware needs the optional "limits" package.
    try:
        from .rate_limits import RateLimitEnqueue, RateLimitProcess

        middleware_order += [RateLimitEnqueue, RateLimitProcess]
    except ImportError:
        pass

    try:
        from .middleware.tracing import OpenTelemetryMiddleware

        middleware_order.insert(0, OpenTelemetryMiddleware)
    except ImportError:
        # Fall back to the legacy external instrumentor if available
        try:
            from opentelemetry.instrumentation.remoulade import _InstrumentationMiddleware

            middleware_order.insert(0, _InstrumentationMiddleware)
        except ImportError:
            pass

    return middleware_order


def get_broker() -> "Broker":
    """Get the global broker instance.  If no global broker is set,
    this initializes a RabbitmqBroker and returns it.

    Returns:
      Broker: The default Broker.
    Raises:
      ValueError if no broker is set
    """
    global global_broker
    if global_broker is None:
        raise ValueError("Broker not found, are you sure you called set_broker(broker) ?")
    return global_broker


def set_broker(broker: "Broker") -> None:
    """Configure the global broker instance.

    Parameters:
      broker(Broker): The broker instance to use by default.
    """
    global global_broker
    global_broker = broker


def change_broker(broker: "Broker") -> None:
    """Change of broker instance

    It will take all the actors of the current broker and add them to the new one

    Parameters:
      broker(Broker): The broker instance to use by default.
    """
    global global_broker
    actors = global_broker.actors.values() if global_broker else []
    global_broker = broker
    declare_actors(actors)


def add_extra_default_middleware(middleware: "Middleware") -> None:
    """Configure an extra middleware instance that will be added by default to all new Broker instances.
    It will also be added to the current global_broker, if it exists.

    Parameters:
      middleware(Middleware): The middleware to add.
    """
    global extra_default_middleware
    extra_default_middleware.append(middleware)

    with suppress(ValueError):
        get_broker().add_middleware(middleware)


def remove_extra_default_middleware(middleware_class: "type[Middleware]") -> None:
    """Remove an extra default middleware so that it won't be added to new Broker instances.
    It will also be removed from the current global_broker, if it exists.

    Parameters:
        middleware_class(Type[Middleware]): The middleware class.
    """
    global extra_default_middleware
    extra_default_middleware = [m for m in extra_default_middleware if not isinstance(m, middleware_class)]

    with suppress(ValueError):
        get_broker().remove_middleware(middleware_class)


def declare_actors(actors: "Iterable[Actor[..., Any]]") -> None:
    """Declare the given actors to the current broker

    Parameters:
      actors(List[Actor]): The actors being declared.
    """
    broker = get_broker()
    for actor in actors:
        broker.declare_actor(actor)


class Broker:
    """Base class for broker implementations.

    Parameters:
      middleware(list[Middleware]): The set of middleware that apply
        to this broker.  If you supply this parameter, you are
        expected to declare *all* middleware.  Most of the time,
        you'll want to use :meth:`.add_middleware` instead.

    Attributes:
      actor_options(set[str]): The names of all the options actors may
        overwrite when they are declared.
    """

    supports_native_delay = False

    def __init__(self, middleware: "Iterable[Middleware] | None" = None):
        self.logger = get_logger(__name__, type(self))
        self.actors: dict[str, Actor[..., Any]] = {}
        self.queues: dict[str, Queue[bytes] | None] = {}
        self.delay_queues: set[str] = set()

        self.actor_options: set[str] = set()
        self.middleware: list[Middleware] = []
        self.group_transaction = False

        if middleware is None:
            middleware = [m() for m in default_middleware]

        for m in middleware:
            self.add_middleware(m)

        for m in extra_default_middleware:
            self.add_middleware(m)

    @property
    def local(self) -> bool:
        return False

    @contextmanager
    def tx(self):
        yield

    def emit_before(self, signal: str, *args: Any, **kwargs: Any) -> None:
        for middleware in self.middleware:
            try:
                getattr(middleware, "before_" + signal)(self, *args, **kwargs)
            except MiddlewareError:
                raise
            except Exception:
                self.logger.critical("Unexpected failure in before_%s.", signal, exc_info=True)

    def emit_after(self, signal: str, *args: Any, **kwargs: Any) -> None:
        for middleware in reversed(self.middleware):
            try:
                getattr(middleware, "after_" + signal)(self, *args, **kwargs)
            except Exception:
                self.logger.critical("Unexpected failure in after_%s.", signal, exc_info=True)

    def get_result_backend(self) -> ResultBackend:
        """Get the ResultBackend associated with the broker

        Raises:
            NoResultBackend: if there is no ResultBackend

        Returns:
            ResultBackend: the result backend
        """
        return self._get_backend("results")

    def get_cancel_backend(self) -> CancelBackend:
        """Get the CancelBackend associated with the broker

        Raises:
            NoCancelBackend: if there is no CancelBackend

        Returns:
            CancelBackend: the cancel backend
        """
        return self._get_backend("cancel")

    def get_state_backend(self) -> StateBackend:
        """Get the StateBackend associated with the broker

        Raises:
            NoStateBackend: if there is no StateBackend

        Returns:
            StateBackend: the state backend
        """
        return self._get_backend("state")

    def get_concurrency_backend(self) -> ConcurrencyBackend:
        """Get the ConcurrencyBackend associated with the broker

        Raises:
            NoConcurrencyBackend: if there is no ConcurrencyBackend

        Returns:
            ConcurrencyBackend: the concurrency backend
        """

        return self._get_backend("concurrency")

    def get_rate_limit_enqueue_backend(self) -> "RateLimitBackend":
        """Get the RateLimitBackend associated with the broker

        Raises:
            NoRateLimitBackend: if there is no RateLimitBackend

        Returns:
            RateLimitBackend: the rate limit backend
        """
        return self._get_backend("rate-limit-enqueue")

    def get_rate_limit_process_backend(self) -> "RateLimitBackend":
        """Get the RateLimitBackend associated with the broker

        Raises:
            NoRateLimitBackend: if there is no RateLimitBackend

        Returns:
            RateLimitBackend: the rate limit backend
        """
        return self._get_backend("rate-limit-process")

    def _get_backend(self, name: str):
        """Get the backend associated with the broker either cancel or results"""
        message = "The default broker doesn't have a %s backend."
        backends = {
            "results": (Results, NoResultBackend(message % "results")),
            "cancel": (Cancel, NoCancelBackend(message % "cancel")),
            "state": (MessageState, NoStateBackend(message % "state")),
            "concurrency": (Concurrent, NoConcurrencyBackend(message % "concurrency")),
        }
        if name.startswith("rate-limit-"):
            # Without the optional "limits" package, the broker has no rate-limit middleware.
            try:
                from .rate_limits import RateLimitEnqueue, RateLimitProcess
            except ImportError:
                raise NoRateLimitBackend(message % "rate-limit") from None
            backends["rate-limit-enqueue"] = (RateLimitEnqueue, NoRateLimitBackend(message % "rate-limit"))
            backends["rate-limit-process"] = (RateLimitProcess, NoRateLimitBackend(message % "rate-limit"))
        try:
            middleware_class, exception = backends[name]
            middleware: Results | Cancel | MessageState | None = self.get_middleware(middleware_class)
            if middleware is not None:
                return middleware.backend
            else:
                raise exception
        except KeyError as e:
            raise ValueError("invalid backend name") from e

    def add_middleware(self, middleware: "Middleware") -> None:
        """Add a middleware object to this broker.  The middleware is
         added to his default position.


        Parameters:
          middleware(Middleware): The middleware.
        """
        middleware_order_count = 0
        added_middleware_count = 0
        middleware_order = _get_middleware_order()

        while added_middleware_count < len(self.middleware) and middleware_order_count < len(middleware_order):
            current_middleware = middleware_order[middleware_order_count]
            if isinstance(middleware, current_middleware):
                if isinstance(self.middleware[added_middleware_count], current_middleware):
                    self.middleware[added_middleware_count] = middleware
                else:
                    self.middleware.insert(added_middleware_count, middleware)
                break
            if isinstance(self.middleware[added_middleware_count], current_middleware):
                added_middleware_count += 1
            middleware_order_count += 1
        else:
            self.middleware.append(middleware)

        self.actor_options |= middleware.actor_options

        for actor_name in self.get_declared_actors():
            middleware.after_declare_actor(self, actor_name)

        for queue_name in self.get_declared_queues():
            middleware.after_declare_queue(self, queue_name)

        for queue_name in self.get_declared_delay_queues():
            middleware.after_declare_delay_queue(self, queue_name)

    def get_middleware(self, middleware_class: "type[M]") -> "M | None":
        for middleware in self.middleware:
            if isinstance(middleware, middleware_class):
                return middleware
        return None

    def remove_middleware(self, middleware_class: "type[Middleware]"):
        """Removes a middleware object from this broker.


        Parameters:
          middleware_class(Type[Middleware]): The middleware class.
        """
        self.middleware = [m for m in self.middleware if not isinstance(m, middleware_class)]

    def close(self):
        """Close this broker and perform any necessary cleanup actions."""

    def consume(self, queue_name: str, prefetch: int = 1, timeout: int = 30000) -> "Consumer":  # pragma: no cover
        """Get an iterator that consumes messages off of the queue.

        Raises:
          QueueNotFound: If the given queue was never declared.

        Parameters:
          queue_name(str): The name of the queue to consume messages off of.
          prefetch(int): The number of messages to prefetch per consumer.
          timeout(int): The amount of time in milliseconds to idle for.

        Returns:
          Consumer: A message iterator.
        """
        raise NotImplementedError

    def declare_actor(self, actor: "Actor[..., Any]") -> None:  # pragma: no cover
        """Declare a new actor on this broker.  Declaring an Actor
        twice replaces the first actor with the second by name.

        Parameters:
          actor(Actor): The actor being declared.
        """
        actor.set_broker(self)
        self.emit_before("declare_actor", actor)
        for queue_name in actor.queue_names:
            self.declare_queue(queue_name)
        self.actors[actor.actor_name] = actor
        self.emit_after("declare_actor", actor)

    def declare_queue(self, queue_name: str) -> None:  # pragma: no cover
        """Declare a queue on this broker.  This method must be
        idempotent.

        Parameters:
          queue_name(str): The name of the queue being declared.
        """
        raise NotImplementedError

    def _apply_delay(self, message: "Message", delay: int | None = None) -> "Message":
        """If your broker doesn't support native delay, you need to override this method"""
        if self.supports_native_delay:
            return message
        else:
            raise NotImplementedError("delay is not supported natively, you need to implement it")

    def _enqueue(self, message: "Message", *, delay: int | None = None) -> "Message":
        raise NotImplementedError

    def _enqueue_many(
        self, messages: list["Message[Any]"], *, delays: list[int | None] | None = None
    ) -> list["Message[Any]"]:
        """Raw batch-enqueue hook, called by :meth:`enqueue_many` after ``emit_before``.

        The default implementation simply loops over :meth:`_enqueue`, so brokers that do not
        override it behave exactly as if each message had been enqueued on its own. Brokers whose
        backend supports a native batch insert (e.g. PGMQ ``send_batch``) should override this to
        collapse the N writes into a single round-trip.

        ``delays[i]`` is the total delay of ``messages[i]``, already applied by :meth:`_apply_delay`;
        None means that no message is delayed.
        """
        raise NotImplementedError

    def _merge_delay_option(
        self, message: "Message[Any]", enqueue_delay: int | None
    ) -> tuple["Message[Any]", int | None]:
        """Return the message without its ``delay`` option, and that option added to the enqueue delay.

        The message is copied only when it has a ``delay`` option, so the caller's message is never
        modified and a message without the option is not copied for nothing.
        """
        if message.options.get("delay") is None:
            return message, enqueue_delay or None

        message = message.copy()
        message_delay = message.options.pop("delay")
        return message, ((enqueue_delay or 0) + message_delay) or None

    def enqueue(self, message: "Message[Any]", *, delay: int | None = None) -> "Message[Any]":  # pragma: no cover
        """Enqueue a message on this broker.

        Parameters:
          message(Message): The message to enqueue.
          delay(int): The number of milliseconds to delay the message for, added to its ``delay``
            option.

        Returns:
          Message: Either the original message or a copy of it.
        """

        message, total_delay = self._merge_delay_option(message, delay)
        message = self._apply_delay(message, total_delay)
        self.emit_before("enqueue", message, total_delay)

        try:
            message = self._enqueue(message, delay=total_delay)
            self.emit_after("enqueue", message, total_delay)
            return message

        except BaseException as e:
            self.emit_after("enqueue", message, total_delay, exception=e)
            raise e from e

    def enqueue_many(self, messages: list["Message[Any]"], *, delay: int | None = None) -> list["Message[Any]"]:
        """Enqueue several messages on this broker, batching the backend write when possible.

        The enqueue middleware still runs once per message, but the ``emit_before`` calls are grouped
        before the (batched) write and the ``emit_after`` calls after it, instead of being interleaved
        per message as in :meth:`enqueue`. This ordering is what lets a broker collapse the N backend
        writes into one (see :meth:`_enqueue_many`). ``group.run()`` uses this to fan out a group in a
        single backend round-trip.

        Each message is delayed by ``delay`` plus its own ``delay`` option. Every message is written
        with a single :meth:`_enqueue_many` call, which receives the delay of each message (the
        ``PostgresBroker`` sends one ``send_batch`` per queue and delay).

        On failure, ``emit_after`` is emitted (with the exception) only for the messages whose
        ``emit_before`` already ran, so tracing spans / message state opened in ``before_enqueue`` are
        always closed. A backend that writes in several statements is not atomic: run the group in a
        transaction (``group_transaction``) so that a failure rolls back every message it reports
        as failed.

        Parameters:
          messages(list[Message]): The messages to enqueue.
          delay(int): The number of milliseconds to delay every message for, added to the ``delay``
            option of each message.

        Returns:
          list[Message]: The enqueued messages, in the order they were given.
        """
        merged = [self._merge_delay_option(message, delay) for message in messages]
        messages = [self._apply_delay(message, total_delay) for message, total_delay in merged]
        delays = [total_delay for _, total_delay in merged]
        emitted_before: list[tuple[Message[Any], int | None]] = []
        try:
            for message, total_delay in zip(messages, delays, strict=True):
                self.emit_before("enqueue", message, total_delay)
                emitted_before.append((message, total_delay))
            messages = self._enqueue_many(messages, delays=delays)
            for message, total_delay in zip(messages, delays, strict=True):
                self.emit_after("enqueue", message, total_delay)
            return messages

        except BaseException as e:
            for message, total_delay in emitted_before:
                self.emit_after("enqueue", message, total_delay, exception=e)
            raise e from e

    def get_actor(self, actor_name: str) -> "Actor[..., Any]":  # pragma: no cover
        """Look up an actor by its name.

        Parameters:
          actor_name(str): The name to look up.

        Raises:
          ActorNotFound: If the actor was never declared.

        Returns:
          Actor: The actor.
        """
        try:
            return self.actors[actor_name]
        except KeyError:
            raise ActorNotFound(actor_name) from None

    def get_declared_actors(self) -> set[str]:  # pragma: no cover
        """Get all declared actors.

        Returns:
          set[str]: The names of all the actors declared so far on
          this Broker.
        """
        return set(self.actors.keys())

    def get_declared_queues(self) -> set[str]:  # pragma: no cover
        """Get all declared queues.

        Returns:
          set[str]: The names of all the queues declared so far on
          this Broker.
        """
        return set(self.queues.keys())

    def get_declared_delay_queues(self) -> set[str]:  # pragma: no cover
        """Get all declared delay queues.

        Returns:
          set[str]: The names of all the delay queues declared so far
          on this Broker.
        """
        return self.delay_queues.copy()

    def flush(self, queue_name: str) -> None:  # pragma: no cover
        """Drop all the messages from a queue.

        Parameters:
          queue_name(str): The name of the queue to flush.
        """
        raise NotImplementedError()

    def flush_all(self) -> None:  # pragma: no cover
        """Drop all messages from all declared queues."""
        raise NotImplementedError()

    def join(self, queue_name: str, *, timeout: int | None = None) -> None:  # pragma: no cover
        """Wait for all the messages on the given queue to be processed.
        This method is only meant to be used in tests to wait for all the messages in a queue to be processed."""
        raise NotImplementedError()


class Consumer:
    """Consumers iterate over messages on a queue.

    Consumers and their MessageProxies are *not* thread-safe.
    """

    def __iter__(self):  # pragma: no cover
        """Returns this instance as a Message iterator."""
        return self

    def ack(self, message):  # pragma: no cover
        """Acknowledge that a message has been processed, removing it
        from the broker.

        Parameters:
          message(MessageProxy): The message to acknowledge.
        """
        raise NotImplementedError

    def nack(self, message):  # pragma: no cover
        """Move a message to the dead-letter queue.

        Parameters:
          message(MessageProxy): The message to reject.
        """
        raise NotImplementedError

    def requeue(self, messages):  # pragma: no cover
        """Move unacked messages back to their queues.  This is called
        by consumer threads when they fail or are shut down.  The
        default implementation does nothing.

        Parameters:
          messages(list[MessageProxy]): The messages to requeue.
        """

    def __next__(self):  # pragma: no cover
        """Retrieve the next message off of the queue.  This method
        blocks until a message becomes available.

        Returns:
          MessageProxy: A transparent proxy around a Message that can
          be used to acknowledge or reject it once it's done being
          processed.
        """
        raise NotImplementedError

    def close(self):
        """Close this consumer and perform any necessary cleanup actions."""


class MessageProxy:
    """Base class for messages returned by :meth:`Broker.consume`."""

    def __init__(self, message):
        self.failed = False
        self._message = message

    def fail(self):
        """Mark this message for rejection."""
        self.failed = True

    @property
    def delivery_id(self):
        """The broker's own id for this delivery, or ``None`` if it has none.

        One per delivery, unlike ``message_id``, which a retry keeps.
        """
        return None

    def __getattr__(self, name):
        return getattr(self._message, name)

    def __str__(self):
        return str(self._message)

    def __lt__(self, other):
        # This can get called if two messages have the same priority
        # in a queue.  If that's the case, we don't care which runs
        # first.
        return True

    def __eq__(self, other):
        if isinstance(other, MessageProxy):
            return self._message == other._message
        return self._message == other

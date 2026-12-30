import logging
from collections.abc import Mapping
from typing import Any

from ..logging import get_logger
from .middleware import Middleware, MiddlewareError

#: Default of the log level parameters, as None is a valid value: it disables the log.
_UNSET: Any = object()


def _check_log_levels(options: Mapping[str, Any]) -> None:
    if "log_level" in options and ("started_log_level" in options or "finished_log_level" in options):
        # The broker only propagates a MiddlewareError
        raise MiddlewareError(
            "log_level sets the level of both logs, it cannot be combined with started_log_level or finished_log_level."
        )


class WorkerThreadLogging(Middleware):
    """Middleware that logs the messages a worker processes.

    The parameters are also options of the actors and of the messages.  The logs of failed, skipped
    and canceled messages keep their own level.

    Parameters:
      log_level(int | None): The level of the ``Started Actor`` and ``Finished Actor`` logs, None to
        disable them.  Defaults to ``logging.INFO``.  It cannot be combined with the parameters below.
      started_log_level(int | None): The level of the ``Started Actor`` log only.
      finished_log_level(int | None): The level of the ``Finished Actor`` log only.
    """

    def __init__(
        self,
        *,
        log_level: int | None = _UNSET,
        started_log_level: int | None = _UNSET,
        finished_log_level: int | None = _UNSET,
    ):
        self.logger = get_logger(__name__, type(self))
        log_levels = {
            "log_level": log_level,
            "started_log_level": started_log_level,
            "finished_log_level": finished_log_level,
        }
        self.log_levels = {name: level for name, level in log_levels.items() if level is not _UNSET}
        _check_log_levels(self.log_levels)

    @property
    def actor_options(self):
        return {"log_level", "started_log_level", "finished_log_level"}

    def before_declare_actor(self, broker, actor):
        _check_log_levels(actor.options)

    def update_options_before_create_message(self, options, broker, actor_name):
        _check_log_levels(options)
        return options

    def _get_log_level(self, name: str, broker, message) -> int | None:
        # get_option reads None as "not set"
        for options in (message.options, broker.get_actor(message.actor_name).options, self.log_levels):
            for option in (name, "log_level"):
                if option in options:
                    return options[option]
        return logging.INFO

    def build_extra(self, message, max_input_size: int = 1000):
        return {
            **message.options.get("logging_metadata", {}),
            "message_id": message.message_id,
            "input": {"args": str(message.args)[:max_input_size], "kwargs": str(message.kwargs)[:max_input_size]},
        }

    def before_actor_execution(self, broker, message):
        log_level = self._get_log_level("started_log_level", broker, message)
        if log_level is not None and self.logger.isEnabledFor(log_level):
            self.logger.log(log_level, "Started Actor %s", message, extra=self.build_extra(message))

    def after_actor_execution(self, broker, message, *, runtime=0):
        log_level = self._get_log_level("finished_log_level", broker, message)
        if log_level is not None and self.logger.isEnabledFor(log_level):
            extra = self.build_extra(message)
            extra["runtime"] = runtime
            self.logger.log(log_level, "Finished Actor %s after %.02fms.", message, runtime, extra=extra)

    def before_process_message(self, broker, message):
        self.logger.debug(
            "Received message %s with id %r.", message, message.message_id, extra=self.build_extra(message)
        )

    def after_process_message(self, broker, message, *, result=None, exception=None):
        if exception is None:
            return
        self.logger.log(
            logging.ERROR if message.failed else logging.WARNING,
            "Failed to process message %s with unhandled %s",
            message,
            exception.__class__.__name__,
            exc_info=True,
            extra=self.build_extra(message, 5000),
        )

    def after_skip_message(self, broker, message):
        self.logger.warning("Message %s was skipped.", message, extra=self.build_extra(message))

    def after_message_canceled(self, broker, message):
        self.logger.warning("Message %s has been canceled", message, extra=self.build_extra(message))

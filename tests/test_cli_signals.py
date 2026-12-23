import signal
from subprocess import PIPE

import pytest

SLOW_IMPORT = """
import time

print("importing", flush=True)
time.sleep(30)
"""

SLOW_WORKER_BOOT = """
import time

import remoulade
from remoulade.brokers.stub import StubBroker


class SlowBoot(remoulade.Middleware):
    def before_worker_boot(self, broker, worker):
        print("booting", flush=True)
        time.sleep(1)

    def after_worker_shutdown(self, broker, worker):
        print("shut down", flush=True)


remoulade.set_broker(StubBroker(middleware=[SlowBoot()]))
"""


@pytest.mark.parametrize("signum", [signal.SIGINT, signal.SIGTERM, signal.SIGHUP])
def test_cli_exits_at_once_when_signaled_during_the_imports(start_cli, tmp_path, signum):
    # Given a module that is slow to import
    (tmp_path / "slow_import.py").write_text(SLOW_IMPORT)
    pid_file = tmp_path / "worker.pid"
    proc = start_cli("slow_import", extra_args=["--path", str(tmp_path), "--pid-file", str(pid_file)], stdout=PIPE)
    assert proc.stdout.readline() == b"importing\n"
    assert pid_file.exists()

    # When I signal the process during the import
    proc.send_signal(signum)

    # Then it should exit gracefully without waiting for the end of the import
    assert proc.wait(5) == 0

    # And the PID file should be removed
    assert not pid_file.exists()


def test_cli_shuts_down_gracefully_when_signaled_during_the_worker_boot(start_cli, tmp_path):
    # Given a worker that is slow to boot once its modules are imported
    (tmp_path / "slow_worker_boot.py").write_text(SLOW_WORKER_BOOT)
    proc = start_cli("slow_worker_boot", extra_args=["--path", str(tmp_path)], stdout=PIPE)
    assert proc.stdout.readline() == b"booting\n"

    # When I send a TERM signal to the process during the boot
    proc.terminate()

    # Then the worker should go through its graceful shutdown
    assert proc.wait(10) == 0
    assert proc.stdout.read() == b"shut down\n"

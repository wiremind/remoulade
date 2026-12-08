import subprocess
import sys

# Each script runs in a new interpreter, where None in sys.modules blocks "import limits".
BLOCK_LIMITS = "import sys\nsys.modules['limits'] = None\n"


def run_without_limits(script: str) -> subprocess.CompletedProcess:
    return subprocess.run(
        [sys.executable, "-c", BLOCK_LIMITS + script], capture_output=True, text=True, check=False, timeout=60
    )


def test_broker_works_without_limits():
    result = run_without_limits(
        "import remoulade\n"
        "from remoulade.brokers.stub import StubBroker\n"
        "from remoulade.errors import NoRateLimitBackend\n"
        "broker = StubBroker()\n"
        "remoulade.set_broker(broker)\n"
        "@remoulade.actor\n"
        "def do_work():\n"
        "    pass\n"
        "broker.declare_actor(do_work)\n"
        "do_work.send()\n"
        "try:\n"
        "    broker.get_rate_limit_enqueue_backend()\n"
        "except NoRateLimitBackend:\n"
        "    print('no rate-limit backend')\n"
    )
    assert result.returncode == 0, result.stderr
    assert "no rate-limit backend" in result.stdout


def test_rate_limits_import_fails_without_limits():
    result = run_without_limits("from remoulade.rate_limits import RateLimitEnqueue\n")
    assert result.returncode != 0
    assert "pip install remoulade[limits]" in result.stderr

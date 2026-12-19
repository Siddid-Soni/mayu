"""Tests for per-task environments (app.env)."""
import importlib
import os
import signal
import subprocess
import sys
import time
from pathlib import Path

import pytest

from mayu import App, Env, TaskFailed
from mayu.env import PROTOCOL_VERSION, EnvChild, parse_envs
from mayu.task import check_resources
from mayu.worker import WorkerRunner

TESTS_DIR = Path(__file__).resolve().parent
REPO_ROOT = TESTS_DIR.parent.parent
PY313 = REPO_ROOT / ".venv-313" / "bin" / "python"


def _reload_env_app(broker: str, queue: str, env_python: str | None = None):
    os.environ["MAYU_BROKER"] = broker
    os.environ["MAYU_DEFAULT_QUEUE"] = queue
    if env_python is not None:
        os.environ["MAYU_TEST_ENV_PYTHON"] = env_python
    else:
        os.environ.pop("MAYU_TEST_ENV_PYTHON", None)
    if str(TESTS_DIR) not in sys.path:
        sys.path.insert(0, str(TESTS_DIR))
    if "env_app" in sys.modules:
        return importlib.reload(sys.modules["env_app"])
    return importlib.import_module("env_app")


@pytest.fixture
def env_mod(app, queue):
    """Reloads tests/python/env_app.py bound to the current test's broker (memory:// or Redis) and queue."""
    prev = {k: os.environ.get(k) for k in ("MAYU_BROKER", "MAYU_DEFAULT_QUEUE", "MAYU_TEST_ENV_PYTHON")}
    try:
        yield _reload_env_app(app.broker_url, queue)
    finally:
        for k, v in prev.items():
            if v is None:
                os.environ.pop(k, None)
            else:
                os.environ[k] = v


# -- validation & CLI parsing ------------------------------------------------

def test_env_validation_and_registration():
    a = App("memory://val-env")
    e = a.env("legacy", python=sys.executable, app="pkg.mod:app", imports=["pkg.extra"])
    assert isinstance(e, Env)
    assert e.name == "legacy"
    assert e.app_path == "pkg.mod:app"
    assert e.imports == ("pkg.extra",)

    with pytest.raises(ValueError, match="already registered"):
        a.env("legacy", python=sys.executable)
    for bad in ("", "a b", "a=b", "a,b", "a:b"):
        with pytest.raises(ValueError):
            a.env(bad, python=sys.executable)
    with pytest.raises(TypeError):
        a.env(123, python=sys.executable)  # type: ignore[arg-type]
    with pytest.raises(ValueError):
        a.env("empty_py", python="  ")
    with pytest.raises(ValueError, match="package.module:app"):
        a.env("bad_app", python=sys.executable, app="no_colon")
    with pytest.raises(TypeError, match="sequence of module names"):
        a.env("bad_imp", python=sys.executable, imports="not_a_list")

    other = App("memory://other-env")
    other_env = other.env("legacy", python=sys.executable)
    with pytest.raises(ValueError, match="different App"):
        @a.task(env=other_env)
        def wrong():
            pass
    with pytest.raises(TypeError, match="must be an Env"):
        @a.task(env="legacy")  # type: ignore[arg-type]
        def wrong_type():
            pass


def test_env_resource_prefix_is_reserved():
    with pytest.raises(ValueError, match="reserved for environments"):
        check_resources("resources", {"env:legacy": 1.0})

    a = App("memory://res-env")
    with pytest.raises(ValueError, match="reserved for environments"):
        @a.task(resources={"env:foo": 1})
        def bad():
            pass

    with pytest.raises(ValueError, match="reserved for environments"):
        WorkerRunner(a, threads=1, resources={"env:foo": 1.0})


def test_parse_envs():
    assert parse_envs(None) is None
    assert parse_envs("") is None
    assert parse_envs("legacy=/opt/py313/bin/python") == {"legacy": "/opt/py313/bin/python"}
    assert parse_envs("legacy=/a,ml=/b") == {"legacy": "/a", "ml": "/b"}
    assert parse_envs(["legacy=/a", "ml=/b"]) == {"legacy": "/a", "ml": "/b"}
    with pytest.raises(ValueError, match="given twice"):
        parse_envs(["legacy=/a", "legacy=/b"])
    with pytest.raises(ValueError, match="bad --envs entry"):
        parse_envs("no_equals")
    with pytest.raises(ValueError, match="bad --envs entry"):
        parse_envs("a:b=/usr/bin/python")


def test_env_task_with_pool_fails_fast_at_startup(env_mod):
    a = App("memory://pool-env-fail")
    e = a.env("legacy", python=sys.executable)

    @a.pool("m")
    def build_m(ctx):
        return object()

    @a.task(env=e)
    def uses_both(m=a.use("m")):
        return m

    with pytest.raises(ValueError, match="pools in task environments are not supported yet"):
        WorkerRunner(a, threads=1, pools={"m": 1})


def test_unimportable_local_env_task_fails_fast():
    a = App("memory://local-env-fail")
    e = a.env("legacy", python=sys.executable)

    @a.task(env=e)
    def local_fn():
        return 1

    with pytest.raises(ValueError, match="cannot import task"):
        WorkerRunner(a, threads=1)


def test_unknown_env_override_fails_fast(env_mod):
    with pytest.raises(ValueError, match="does not define"):
        WorkerRunner(env_mod.app, threads=1, envs={"nope": sys.executable})


# -- core execution (runs under both MemoryBroker and Redis) -----------------

def test_env_task_runs_in_spawned_child_and_local_stays_in_process(env_mod):
    with env_mod.app.worker(threads=2, resources={"gpu": 1.0}) as w:
        local = env_mod.local_info.send().result(timeout=10)
        r1 = env_mod.env_info.send().result(timeout=10)
        r2 = env_mod.env_info.send().result(timeout=10)
        child_pid = w._env_children["legacy"].pid

    assert local["pid"] == os.getpid()
    assert r1["pid"] != os.getpid()
    assert r1["pid"] == r2["pid"] == child_pid
    assert w._env_children == {}


def test_stdout_writes_in_env_task_do_not_corrupt_protocol(env_mod):
    with env_mod.app.worker(threads=2, resources={"gpu": 1.0}):
        assert env_mod.noisy_add.send(19, 23).result(timeout=10) == 42
        assert env_mod.noisy_add.send(100, 23).result(timeout=10) == 123


def test_async_retry_error_and_links_in_env(env_mod, tmp_path):
    marker = str(tmp_path / "retry_marker")
    with env_mod.app.worker(threads=2, resources={"gpu": 1.0}):
        assert env_mod.async_mul.send(6, 7).result(timeout=10) == 42

        retried = env_mod.retry_once.send(marker).result(timeout=10)
        assert retried["runs"] == 2

        with pytest.raises(TaskFailed, match="boom from child"):
            env_mod.fail_value.send().result(timeout=10)

        h = env_mod.noisy_add.send(10, 11, link=env_mod.double_value)
        assert h.result(timeout=10) == 21


def test_child_crash_redelivers_without_burning_max_retries(env_mod, tmp_path):
    marker = str(tmp_path / "crash_once")
    with env_mod.app.worker(threads=2, resources={"gpu": 1.0}, max_deliveries=3) as w:
        first_pid = w._env_children["legacy"].pid
        out = env_mod.crash_once.send(marker).result(timeout=10)
        second_pid = w._env_children["legacy"].pid

    assert out["runs"] == 2
    assert out["pid"] == second_pid
    assert second_pid != first_pid


def test_deterministic_child_crash_becomes_poison_at_max_deliveries(env_mod, tmp_path):
    marker = tmp_path / "always_crash"
    with env_mod.app.worker(threads=2, resources={"gpu": 1.0}, max_deliveries=2):
        with pytest.raises(TaskFailed, match="poison message"):
            env_mod.always_crash.send(str(marker)).result(timeout=10)
    assert int(marker.read_text()) == 2


def test_hard_time_limit_kills_and_respawns_child_without_zombifying_slot(env_mod):
    with env_mod.app.worker(threads=1, resources={"gpu": 1.0}, max_zombie_threads=0) as w:
        first_pid = w._env_children["legacy"].pid
        with pytest.raises(TaskFailed, match="TimeLimitExceeded"):
            env_mod.hang_env.send(10.0).result(timeout=10)
        # Slot must NOT be zombified and worker must NOT request a restart despite max_zombie_threads=0.
        assert all(not s.zombie for s in w._slots)
        assert w.restart_reason is None
        # Next task respawns a fresh child and succeeds.
        after = env_mod.env_info.send().result(timeout=10)
        assert after["pid"] != first_pid
        assert after["pid"] != os.getpid()


def test_dispatcher_enforces_one_task_at_a_time_per_env(env_mod, tmp_path):
    log_path = tmp_path / "timing.log"
    with env_mod.app.worker(threads=3, resources={"gpu": 2.0}):
        h1 = env_mod.slow_gpu_env.send(str(log_path), "a", 0.25)
        h2 = env_mod.slow_gpu_env.send(str(log_path), "b", 0.25)
        hl = env_mod.fast_gpu_local.send("local")
        assert hl.result(timeout=10)["pid"] == os.getpid()
        assert h1.result(timeout=10) == "a"
        assert h2.result(timeout=10) == "b"

    intervals = []
    for line in log_path.read_text().strip().splitlines():
        _tag, start, end = line.split(":")
        intervals.append((float(start), float(end)))
    intervals.sort()
    assert len(intervals) == 2
    assert intervals[0][1] <= intervals[1][0] + 0.01, f"env tasks overlapped: {intervals}"


def test_protocol_version_mismatch_fails_cleanly(env_mod):
    child = EnvChild(
        "legacy",
        sys.executable,
        app_path="env_app:app",
        imports=(),
        extra_paths=(str(TESTS_DIR),),
        allow_pickle=False,
        broker_url=env_mod.app.broker_url,
        protocol_version=PROTOCOL_VERSION + 99,
    )
    with pytest.raises(RuntimeError, match="protocol version mismatch"):
        child.start()
    assert child.pid is None


def test_orphan_runner_exits_when_parent_is_killed(tmp_path):
    pid_file = tmp_path / "child.pid"
    launcher = tmp_path / "launcher.py"
    launcher.write_text(
        "import os, sys, time\n"
        f"sys.path.insert(0, {str(TESTS_DIR)!r})\n"
        "from mayu.env import EnvChild\n"
        f"c = EnvChild('legacy', sys.executable, app_path='env_app:app', imports=(), "
        f"extra_paths=({str(TESTS_DIR)!r},), "
        "allow_pickle=False, broker_url='memory://orphan')\n"
        "c.start()\n"
        f"open({str(pid_file)!r}, 'w').write(str(c.pid))\n"
        "time.sleep(60)\n"
    )
    parent = subprocess.Popen([sys.executable, str(launcher)])
    try:
        deadline = time.monotonic() + 10.0
        while not pid_file.exists() and time.monotonic() < deadline:
            time.sleep(0.05)
        assert pid_file.exists(), "launcher did not spawn child"
        child_pid = int(pid_file.read_text())
        os.kill(parent.pid, signal.SIGKILL)
        parent.wait(timeout=5)
        # watch_parent polls every 1s; child should exit promptly on its own.
        deadline = time.monotonic() + 5.0
        alive = True
        while time.monotonic() < deadline:
            try:
                os.kill(child_pid, 0)
            except ProcessLookupError:
                alive = False
                break
            time.sleep(0.1)
        assert not alive, f"orphan runner child {child_pid} stayed alive after parent SIGKILL"
    finally:
        if parent.poll() is None:
            parent.kill()
            parent.wait()


# -- cross-interpreter (3.14t parent <-> 3.13 child) and CLI --envs / MAYU_ENVS

@pytest.mark.skipif(not PY313.exists(), reason=".venv-313 not installed")
def test_cross_interpreter_314_to_313_and_envs_override(env_mod):
    with env_mod.app.worker(threads=2, resources={"gpu": 1.0}, envs={"legacy": str(PY313)}):
        local = env_mod.local_info.send().result(timeout=10)
        remote = env_mod.env_info.send().result(timeout=10)

    assert local["version"] == list(sys.version_info[:2])
    assert remote["version"] == [3, 13]
    assert remote["pid"] != local["pid"]


@pytest.mark.skipif(not PY313.exists(), reason=".venv-313 not installed")
def test_cli_envs_flag_and_mayu_envs_env_var(redis_url, queue, env_mod):
    base_env = {
        **os.environ,
        "MAYU_BROKER": redis_url,
        "MAYU_DEFAULT_QUEUE": queue,
        "PYTHONPATH": str(TESTS_DIR),
    }

    # 1. --envs CLI flag overrides interpreter to 3.13
    proc = subprocess.Popen(
        [
            sys.executable, "-m", "mayu", "worker", "env_app:app",
            "--mode", "thread", "--threads", "2", "--queues", queue,
            "--resources", "gpu=1", "--envs", f"legacy={PY313}",
        ],
        env=base_env,
    )
    try:
        out = env_mod.env_info.send().result(timeout=15)
        assert out["version"] == [3, 13]
    finally:
        proc.terminate()
        proc.wait(timeout=10)

    # 2. MAYU_ENVS env var overrides interpreter to 3.13
    proc2 = subprocess.Popen(
        [
            sys.executable, "-m", "mayu", "worker", "env_app:app",
            "--mode", "thread", "--threads", "2", "--queues", queue,
            "--resources", "gpu=1",
        ],
        env={**base_env, "MAYU_ENVS": f"legacy={PY313}"},
    )
    try:
        out2 = env_mod.env_info.send().result(timeout=15)
        assert out2["version"] == [3, 13]
    finally:
        proc2.terminate()
        proc2.wait(timeout=10)

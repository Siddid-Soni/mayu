"""Sample app for per-task environment tests (importable by both 3.14t and 3.13)."""
import asyncio
import os
import sys
import time
from pathlib import Path

from mayu import App, Retry

app = App(
    broker=os.environ.get("MAYU_BROKER", "memory://env-test"),
    result_ttl=60,
    default_queue=os.environ.get("MAYU_DEFAULT_QUEUE", "env-test"),
)

legacy = app.env("legacy", python=os.environ.get("MAYU_TEST_ENV_PYTHON") or sys.executable)


@app.task
def local_info():
    return {"pid": os.getpid(), "version": list(sys.version_info[:2]), "exe": sys.executable}


@app.task(env=legacy)
def env_info():
    return {"pid": os.getpid(), "version": list(sys.version_info[:2]), "exe": sys.executable}


@app.task(env=legacy)
def noisy_add(a, b):
    print("noisy stdout line from task", a, b, flush=True)
    os.write(1, b"raw fd 1 write from C-like extension\n")
    return a + b


@app.task(env=legacy)
async def async_mul(a, b):
    await asyncio.sleep(0.01)
    return a * b


@app.task(env=legacy, max_retries=2)
def retry_once(marker_path: str):
    p = Path(marker_path)
    n = int(p.read_text()) if p.exists() else 0
    p.write_text(str(n + 1))
    if n == 0:
        raise Retry(countdown=0.05)
    return {"runs": n + 1, "pid": os.getpid()}


@app.task(env=legacy, max_retries=0)
def fail_value():
    raise ValueError("boom from child")


@app.task(env=legacy)
def double_value(x):
    return x * 2


@app.task(env=legacy, max_retries=0)
def crash_once(marker_path: str):
    p = Path(marker_path)
    n = int(p.read_text()) if p.exists() else 0
    p.write_text(str(n + 1))
    if n == 0:
        os._exit(42)
    return {"runs": n + 1, "pid": os.getpid()}


@app.task(env=legacy, max_retries=5)
def always_crash(marker_path: str):
    p = Path(marker_path)
    n = int(p.read_text()) if p.exists() else 0
    p.write_text(str(n + 1))
    os._exit(99)


@app.task(env=legacy, hard_time_limit=0.35, max_retries=0)
def hang_env(seconds: float = 10.0):
    time.sleep(seconds)
    return "finished"


@app.task(env=legacy, resources={"gpu": 1.0})
def slow_gpu_env(log_path: str, tag: str, delay: float = 0.25):
    start = time.monotonic()
    time.sleep(delay)
    end = time.monotonic()
    with open(log_path, "a", encoding="utf-8") as f:
        f.write(f"{tag}:{start:.6f}:{end:.6f}\n")
    return tag


@app.task(resources={"gpu": 1.0})
def fast_gpu_local(tag: str):
    return {"tag": tag, "pid": os.getpid()}

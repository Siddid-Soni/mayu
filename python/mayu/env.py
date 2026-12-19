"""Per-task environments: run tasks in a separate Python interpreter spawned by the worker."""
import logging
import os
import re
import struct
import subprocess
import threading
from collections.abc import Sequence

import msgpack

log = logging.getLogger("mayu.env")

PROTOCOL_VERSION = 1
_HEADER = struct.Struct("!I")
_BAD_NAME = re.compile(r"[,=:\s]")
_STARTUP_TIMEOUT = 30.0
_SHUTDOWN_GRACE = 5.0


def check_env_name(name) -> str:
    """Env names are parsed from `--envs legacy=/path/to/python`, so they cannot hold `,`, `=`, `:` or whitespace."""
    if not isinstance(name, str):
        raise TypeError(f"env name must be a string, got {type(name).__name__}")
    if not name or _BAD_NAME.search(name):
        raise ValueError(f"bad env name {name!r}: use a non-empty name without ',', '=', ':' or whitespace")
    return name


def check_python_path(python) -> str:
    if isinstance(python, os.PathLike):
        python = os.fspath(python)
    if not isinstance(python, str) or not python.strip():
        raise ValueError(f"python must be a non-empty path to a Python interpreter, got {python!r}")
    return python


def parse_envs(value: str | Sequence[str] | None) -> dict[str, str] | None:
    """'legacy=/opt/py313/bin/python,ml=/opt/ml/bin/python' (or list of specs) -> {'legacy': ..., 'ml': ...}."""
    if value is None:
        return None
    specs = [value] if isinstance(value, str) else list(value)
    out: dict[str, str] = {}
    for spec in specs:
        if not spec or not spec.strip():
            continue
        for item in spec.split(","):
            name, sep, path = item.partition("=")
            name, path = name.strip(), path.strip()
            if not sep or not name or not path:
                raise ValueError(f"bad --envs entry {item.strip()!r}: use name=/path/to/python, "
                                 f"like legacy=/opt/venvs/py313/bin/python")
            try:
                check_env_name(name)
            except ValueError as e:
                raise ValueError(f"bad --envs entry {item.strip()!r}: {e}") from None
            if name in out:
                raise ValueError(f"bad --envs: {name!r} given twice")
            out[name] = path
    return out or None


class Env:
    """A task environment declared with app.env(...)."""

    def __init__(self, app, name: str, python: str, *, app_path: str | None = None,
                 imports: tuple[str, ...] = ()):
        self.app = app
        self.name = name
        self.python = python
        self.app_path = app_path
        self.imports = imports

    def __repr__(self) -> str:
        return f"<Env {self.name} python={self.python!r}>"


def _read_exact(stream, n: int) -> bytes | None:
    """Reads exactly n bytes. Returns None on clean EOF at byte 0; raises EOFError on a truncated frame."""
    buf = bytearray()
    while len(buf) < n:
        chunk = stream.read(n - len(buf))
        if not chunk:
            if not buf:
                return None
            raise EOFError(f"unexpected EOF after {len(buf)}/{n} bytes")
        buf.extend(chunk)
    return bytes(buf)


def write_frame(stream, obj: dict) -> None:
    payload = msgpack.packb(obj, use_bin_type=True)
    stream.write(_HEADER.pack(len(payload)) + payload)
    stream.flush()


def read_frame(stream) -> dict | None:
    head = _read_exact(stream, _HEADER.size)
    if head is None:
        return None
    (size,) = _HEADER.unpack(head)
    body = _read_exact(stream, size)
    if body is None:
        raise EOFError("unexpected EOF reading frame body")
    return msgpack.unpackb(body, raw=False)


class EnvChild:
    """One long-lived spawned `python -m mayu.runner` process for a single Env.

    Communicates over dedicated os.pipe() file descriptors passed via pass_fds, leaving
    stdin/stdout/stderr untouched so task prints and C extensions cannot corrupt the protocol."""

    def __init__(self, name: str, python: str, *, app_path: str | None, imports: tuple[str, ...],
                 extra_paths: tuple[str, ...], allow_pickle: bool, broker_url: str,
                 protocol_version: int = PROTOCOL_VERSION, startup_timeout: float = _STARTUP_TIMEOUT):
        self.name = name
        self.python = python
        self.app_path = app_path
        self.imports = imports
        self.extra_paths = extra_paths
        self.allow_pickle = allow_pickle
        self.broker_url = broker_url
        self.protocol_version = protocol_version
        self.startup_timeout = startup_timeout
        self._lock = threading.Lock()
        self._proc: subprocess.Popen | None = None
        self._r = None
        self._w = None
        self._closed = False
        self._busy = False
        self.spawns = 0

    @property
    def pid(self) -> int | None:
        with self._lock:
            return None if self._proc is None else self._proc.pid

    def start(self) -> None:
        with self._lock:
            if self._closed:
                raise RuntimeError(f"env {self.name!r} runner is closed")
            if self._proc is None or self._proc.poll() is not None:
                self._spawn_locked()

    def _spawn_locked(self) -> None:
        self._cleanup_locked(kill=True)
        p2c_r, p2c_w = os.pipe()
        c2p_r, c2p_w = os.pipe()
        child_env = dict(os.environ)
        # Do not leak a free-threaded parent's PYTHON_GIL=0 into a GIL-only child interpreter.
        child_env.pop("PYTHON_GIL", None)
        child_env["MAYU_PARENT_PID"] = str(os.getpid())
        child_env.setdefault("MAYU_BROKER", self.broker_url)
        argv = [self.python, "-m", "mayu.runner", "--read-fd", str(p2c_r), "--write-fd", str(c2p_w)]
        try:
            proc = subprocess.Popen(argv, env=child_env, pass_fds=(p2c_r, c2p_w))
        except OSError as e:
            for fd in (p2c_r, p2c_w, c2p_r, c2p_w):
                os.close(fd)
            raise RuntimeError(f"cannot start env {self.name!r} interpreter {self.python!r}: {e}") from e
        os.close(p2c_r)
        os.close(c2p_w)
        r = os.fdopen(c2p_r, "rb")
        w = os.fdopen(p2c_w, "wb")
        try:
            self._handshake(proc, r, w)
        except BaseException:
            self._terminate_proc(proc, r, w, kill=True)
            raise
        self._proc = proc
        self._r = r
        self._w = w
        self.spawns += 1
        log.info("env runner started", extra={"env": self.name, "pid": proc.pid, "python": self.python})

    def _handshake(self, proc: subprocess.Popen, r, w) -> None:
        hello = self._read_with_timeout(r, self.startup_timeout)
        if hello is None:
            code = proc.wait(timeout=1.0) if proc.poll() is None else proc.returncode
            raise RuntimeError(f"env {self.name!r} runner exited before handshake (exit code {code})")
        if hello.get("type") != "hello":
            raise RuntimeError(f"env {self.name!r} runner sent unexpected handshake {hello!r}")
        child_proto = hello.get("protocol")
        if child_proto != self.protocol_version:
            raise RuntimeError(f"env {self.name!r} protocol version mismatch: "
                               f"parent={self.protocol_version}, child={child_proto}")
        write_frame(w, {
            "type": "init",
            "protocol": self.protocol_version,
            "app": self.app_path,
            "imports": list(self.imports),
            "extra_paths": list(self.extra_paths),
            "allow_pickle": self.allow_pickle,
        })
        ready = self._read_with_timeout(r, self.startup_timeout)
        if ready is None:
            code = proc.wait(timeout=1.0) if proc.poll() is None else proc.returncode
            raise RuntimeError(f"env {self.name!r} runner exited during initialization (exit code {code})")
        if ready.get("type") == "init_error":
            raise RuntimeError(f"env {self.name!r} runner failed to load app: {ready.get('error')}")
        if ready.get("type") != "ready":
            raise RuntimeError(f"env {self.name!r} runner sent unexpected init reply {ready!r}")

    @staticmethod
    def _read_with_timeout(stream, timeout: float) -> dict | None:
        result: list = []
        error: list[BaseException] = []

        def reader() -> None:
            try:
                result.append(read_frame(stream))
            except BaseException as e:
                error.append(e)

        th = threading.Thread(target=reader, daemon=True)
        th.start()
        th.join(timeout)
        if th.is_alive():
            raise RuntimeError(f"timed out after {timeout:g}s waiting for env runner handshake")
        if error:
            raise error[0]
        return result[0]

    def run(self, task_id: str, task_name: str, content_type: str, payload: bytes, *,
            result_needed: bool) -> dict | None:
        """Dispatches one task to the child. Returns the response dict, or None if the child died/was killed."""
        with self._lock:
            if self._closed:
                return None
            if self._proc is None or self._proc.poll() is not None:
                self._spawn_locked()
            proc, r, w = self._proc, self._r, self._w
            self._busy = True
        try:
            write_frame(w, {
                "type": "run",
                "id": task_id,
                "task": task_name,
                "content_type": content_type,
                "payload": payload,
                "result_needed": result_needed,
            })
            reply = read_frame(r)
        except (EOFError, BrokenPipeError, OSError):
            reply = None
        finally:
            with self._lock:
                self._busy = False
                if reply is None:
                    if self._proc is proc:
                        self._cleanup_locked(kill=True)
                    else:
                        for s in (r, w):
                            try:
                                s.close()
                            except OSError:
                                pass
        return reply

    def kill(self) -> None:
        """Force-kills the running child (e.g. on hard time limit), unblocking any thread reading from it."""
        with self._lock:
            proc, r, w, busy = self._proc, self._r, self._w, self._busy
            self._proc = self._r = self._w = None
        if proc is not None:
            try:
                proc.kill()
            except OSError:
                pass
            try:
                proc.wait(timeout=5.0)
            except subprocess.TimeoutExpired:
                pass
        # If a slot thread is currently blocked in read_frame(r), killing proc closes the child's pipe end
        # so read_frame returns EOF cleanly and the slot's finally block closes r and w without racing.
        if not busy:
            for s in (w, r):
                if s is not None:
                    try:
                        s.close()
                    except OSError:
                        pass

    def close(self) -> None:
        """Gracefully shuts down the child process."""
        with self._lock:
            self._closed = True
            proc, r, w = self._proc, self._r, self._w
            self._proc = self._r = self._w = None
        if proc is None:
            return
        if w is not None:
            try:
                write_frame(w, {"type": "shutdown"})
            except OSError:
                pass
        self._terminate_proc(proc, r, w, kill=False)

    def _cleanup_locked(self, *, kill: bool) -> None:
        proc, r, w = self._proc, self._r, self._w
        self._proc = self._r = self._w = None
        if proc is not None:
            self._terminate_proc(proc, r, w, kill=kill)

    @staticmethod
    def _terminate_proc(proc: subprocess.Popen, r, w, *, kill: bool) -> None:
        for s in (w, r):
            if s is not None:
                try:
                    s.close()
                except OSError:
                    pass
        if proc.poll() is None:
            if kill:
                try:
                    proc.kill()
                except OSError:
                    pass
            else:
                try:
                    proc.wait(timeout=_SHUTDOWN_GRACE)
                except subprocess.TimeoutExpired:
                    try:
                        proc.terminate()
                        proc.wait(timeout=2.0)
                    except subprocess.TimeoutExpired:
                        proc.kill()
        try:
            proc.wait(timeout=5.0)
        except subprocess.TimeoutExpired:
            pass

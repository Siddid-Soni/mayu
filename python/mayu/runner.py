"""Child runner for app.env(...) tasks: python -m mayu.runner --read-fd N --write-fd M."""
import argparse
import asyncio
import importlib
import os
import sys
import traceback

from .cli import load_app
from .env import PROTOCOL_VERSION, read_frame, write_frame
from .exceptions import Retry
from .serializers import for_content_type
from .supervisor import watch_parent


class _BadLink(Exception):
    pass


def _follow_up(serializer, result, cb) -> list:
    try:
        task, queue = str(cb["task"]), str(cb["queue"])
        max_retries = int(cb["max_retries"])
        if not 0 <= max_retries <= 2**32 - 1:
            raise ValueError(f"link max_retries out of range: {max_retries}")
        args, kwargs = cb["args"], cb["kwargs"]
        args = [result, *args]
    except (KeyError, TypeError, ValueError, OverflowError) as e:
        raise _BadLink() from e
    payload = bytes(serializer.dumps([args, kwargs]))
    return [task, queue, payload, max_retries]


def _run_task(app, msg: dict, allow_pickle: bool,
              loop: asyncio.AbstractEventLoop | None) -> tuple[dict, asyncio.AbstractEventLoop | None]:
    task_name = msg["task"]
    task = app.registry.get(task_name)
    if task is None:
        return {"type": "error", "error": f"unknown task {task_name!r}", "traceback": ""}, loop
    if not task.implemented:
        return {
            "type": "error",
            "error": f"task {task_name!r} is declared but not implemented in this environment",
            "traceback": "",
        }, loop
    try:
        serializer = for_content_type(msg["content_type"], allow_pickle=allow_pickle)
        args, kwargs, *extra = serializer.loads(msg["payload"])
        links = extra[0].get("links", ()) if extra else ()
    except BaseException as e:
        return {"type": "error", "error": repr(e), "traceback": "".join(traceback.format_exception(e))}, loop

    try:
        if task.is_async:
            if loop is None:
                loop = asyncio.new_event_loop()
            result = loop.run_until_complete(task.fn(*args, **kwargs))
        else:
            result = task.fn(*args, **kwargs)
    except Retry as e:
        ms = None if e.countdown is None else max(0, int(e.countdown * 1000))
        return {
            "type": "retry",
            "countdown_ms": ms,
            "error": repr(e.exc) if e.exc is not None else "Retry requested",
        }, loop
    except BaseException as e:
        if task.retry_on and isinstance(e, task.retry_on):
            return {"type": "retry", "countdown_ms": None, "error": repr(e)}, loop
        return {"type": "error", "error": repr(e), "traceback": "".join(traceback.format_exception(e))}, loop

    try:
        data = bytes(serializer.dumps(result)) if msg.get("result_needed") else None
    except BaseException as e:
        return {"type": "error", "error": f"result not serializable: {e!r}",
                "traceback": traceback.format_exc()}, loop

    try:
        follow_ups = [_follow_up(serializer, result, cb) for cb in links]
    except _BadLink as e:
        return {"type": "error", "error": f"bad link callback: {e.__cause__!r}",
                "traceback": traceback.format_exc()}, loop
    except BaseException as e:
        return {"type": "error", "error": f"result not serializable: {e!r}",
                "traceback": traceback.format_exc()}, loop

    return {"type": "ok", "result": data, "follow_ups": follow_ups}, loop


def _serve(read_fd: int, write_fd: int, protocol_version: int = PROTOCOL_VERSION) -> int:
    # Exit if the supervising worker goes away so child envs never linger as orphans.
    watch_parent(lambda: os._exit(0))

    r = os.fdopen(read_fd, "rb")
    w = os.fdopen(write_fd, "wb")
    loop: asyncio.AbstractEventLoop | None = None
    try:
        write_frame(w, {"type": "hello", "protocol": protocol_version})
        init = read_frame(r)
        if init is None:
            return 0
        if init.get("type") != "init" or init.get("protocol") != protocol_version:
            return 2

        for p in init.get("extra_paths") or ():
            if p and p not in sys.path:
                sys.path.append(p)
        try:
            app_path = init.get("app")
            if not app_path:
                raise ValueError("no app import path provided to mayu.runner")
            app = load_app(app_path)
            for mod in init.get("imports") or ():
                importlib.import_module(mod)
        except BaseException as e:
            write_frame(w, {"type": "init_error", "error": f"{type(e).__name__}: {e}",
                            "traceback": traceback.format_exc()})
            return 1

        allow_pickle = bool(init.get("allow_pickle"))
        write_frame(w, {"type": "ready"})

        while True:
            msg = read_frame(r)
            if msg is None or msg.get("type") == "shutdown":
                return 0
            if msg.get("type") != "run":
                write_frame(w, {"type": "error", "error": f"unknown message type {msg.get('type')!r}",
                                "traceback": ""})
                continue
            reply, loop = _run_task(app, msg, allow_pickle, loop)
            write_frame(w, reply)
    except (EOFError, BrokenPipeError):
        return 0
    finally:
        if loop is not None:
            loop.close()
        for s in (w, r):
            try:
                s.close()
            except OSError:
                pass


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(prog="mayu.runner")
    parser.add_argument("--read-fd", type=int, required=True)
    parser.add_argument("--write-fd", type=int, required=True)
    args = parser.parse_args(argv)
    return _serve(args.read_fd, args.write_fd)


if __name__ == "__main__":
    sys.exit(main())

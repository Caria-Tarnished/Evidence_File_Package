from __future__ import annotations

import asyncio
import json
import subprocess
import threading
import uuid
from dataclasses import dataclass
from typing import Any


@dataclass(slots=True)
class JsonLineSubprocessResult:
    response: dict[str, Any]
    stderr_tail: list[str]


class JsonLineSubprocess:
    def __init__(
        self,
        *,
        cmd: list[str],
        cwd: str | None = None,
        env: dict[str, str] | None = None,
        stderr_tail_lines: int = 50,
        strict_request_id: bool = False,
    ) -> None:
        self._cmd = [str(x) for x in (cmd or []) if str(x).strip()]
        if not self._cmd:
            raise ValueError("cmd required")

        self._cwd = str(cwd) if cwd else None
        self._env = dict(env) if isinstance(env, dict) else None
        self._stderr_tail_lines = max(1, int(stderr_tail_lines))

        self._lock = asyncio.Lock()
        self._proc: asyncio.subprocess.Process | None = None
        self._popen: subprocess.Popen[bytes] | None = None
        self._stderr_lines: list[str] = []
        self._stderr_task: asyncio.Task[None] | None = None
        self._stderr_thread: threading.Thread | None = None
        self._stderr_lock = threading.Lock()
        self._strict_request_id = bool(strict_request_id)

    def returncode(self) -> int | None:
        proc = self._proc
        if proc is not None:
            return proc.returncode
        popen = self._popen
        if popen is not None:
            return popen.poll()
        return None

    def stderr_tail(self) -> list[str]:
        with self._stderr_lock:
            return list(self._stderr_lines)

    async def restart(self, *, timeout_s: float = 2.0) -> None:
        try:
            await self.stop(timeout_s=timeout_s)
        except asyncio.CancelledError:
            pass
        except Exception:
            pass
        await self.start()

    # 【核心：拉起操作系统级别的子进程】
    async def start(self) -> None:
        if self._proc is not None and self._proc.returncode is None:
            return
        if self._popen is not None and self._popen.poll() is None:
            return

        if self._proc is not None or self._popen is not None:
            try:
                await self.stop()
            except asyncio.CancelledError:
                pass
            except Exception:
                pass

        try:
            # 高保真/原生的异步进程拉起 (asyncio.create_subprocess_exec)
            # 它直接在当前的事件循环中孵化出一个操作系统进程 (例如跑的 C++ exe)，
            # 并且劫持了它的标准输入 (stdin) 和标准输出 (stdout) 变成两个可以被 await 的 Stream管道。
            self._proc = await asyncio.create_subprocess_exec(
                *self._cmd,
                stdin=asyncio.subprocess.PIPE,
                stdout=asyncio.subprocess.PIPE,
                stderr=asyncio.subprocess.PIPE,
                cwd=self._cwd,
                env=self._env,
            )
            with self._stderr_lock:
                self._stderr_lines = []
            # 同时派发一个小协程，去死循环读取 C++ 吐出来的那些报错/调试日志
            self._stderr_task = asyncio.create_task(self._read_stderr_loop())
            self._popen = None
            self._stderr_thread = None
        except NotImplementedError:
            # 兼容性降级 (Fallback)
            # 在某些 Windows 的 asyncio 默认循环 (ProactorEventLoop 等的限制版) 下不支持 async 子进程，
            # 此时降级使用标准库旧版本的 `subprocess.Popen`，
            # 然后使用多线程 (`threading.Thread`) 去死循环阻塞读取日志，来模拟异步。
            self._proc = None
            self._stderr_task = None
            self._popen = subprocess.Popen(
                self._cmd,
                stdin=subprocess.PIPE,
                stdout=subprocess.PIPE,
                stderr=subprocess.PIPE,
                cwd=self._cwd,
                env=self._env,
            )
            with self._stderr_lock:
                self._stderr_lines = []
            self._stderr_thread = threading.Thread(
                target=self._read_stderr_loop_sync,
                daemon=True,  # 守护线程：当主 Python 退出时，它会自动跟着销毁
            )
            self._stderr_thread.start()

    # 【守护协程：吃掉所有的子进程报错】
    # 这个函数跑在事件循环的后台，只要 C++ 进程向 stderr 写了一行报错日志，
    # StreamReader 就会解除阻塞。
    async def _read_stderr_loop(self) -> None:
        proc = self._proc
        if proc is None or proc.stderr is None:
            return

        while True:
            try:
                # 挂起等待 C++ 吐日志。如果 C++ 一直不报错，这个协程就永远乖乖睡在这里，0 消耗 CPU。
                line = await proc.stderr.readline()
            except Exception:
                return
            if not line:
                return
            txt = line.decode("utf-8", errors="replace").rstrip("\r\n")
            with self._stderr_lock:
                self._stderr_lines.append(txt)
                if len(self._stderr_lines) > self._stderr_tail_lines:
                    self._stderr_lines = self._stderr_lines[
                        -self._stderr_tail_lines:
                    ]

    def _read_stderr_loop_sync(self) -> None:
        proc = self._popen
        if proc is None or proc.stderr is None:
            return

        while True:
            try:
                line = proc.stderr.readline()
            except Exception:
                return
            if not line:
                return
            txt = line.decode("utf-8", errors="replace").rstrip("\r\n")
            with self._stderr_lock:
                self._stderr_lines.append(txt)
                if len(self._stderr_lines) > self._stderr_tail_lines:
                    self._stderr_lines = self._stderr_lines[
                        -self._stderr_tail_lines:
                    ]

    async def request(
        self,
        *,
        payload: dict[str, Any],
        timeout_s: float,
    ) -> JsonLineSubprocessResult:
        await self.start()

        req: dict[str, Any] = dict(payload or {})
        req.setdefault("protocol_version", 1)
        req_id = str(req.get("request_id") or "").strip()
        if not req_id:
            req_id = str(uuid.uuid4())
            req["request_id"] = req_id

        async with self._lock:
            proc = self._proc
            if proc is not None:
                if proc.stdin is None or proc.stdout is None:
                    raise RuntimeError("subprocess not started")
                if proc.returncode is not None:
                    raise RuntimeError(
                        f"subprocess exited: {proc.returncode}"
                    )

                # 将 Python 字典序列化成一行紧凑的 JSON。
                # 这种做法称为 JSON-Line (JSONL) 通信协议。它通过每行末尾的换行符 \n 作为分隔，
                # 让 C++ 知道“这一整句话我说完了”。
                line = json.dumps(
                    req,
                    ensure_ascii=False,
                    separators=(",", ":"),
                )
                # 把编码好的字节流塞入 C++ 的输入管道 (stdin)
                proc.stdin.write((line + "\n").encode("utf-8"))
                # drain() 会挂起当前协程，直到这些字节真的被操作系统底层缓冲区刷送给了 C++ 进程
                await proc.stdin.drain()

                try:
                    # 挂起当前协程，等待 C++ 从它的 stdout 吐出一行 JSON 给我们
                    # 为了防止 C++ 算得太久或者卡死了导致 Python 永远处于等待，加了带 timeout 的硬性超时机制
                    raw = await asyncio.wait_for(
                        proc.stdout.readline(),
                        timeout=timeout_s,
                    )
                except asyncio.TimeoutError as e:
                    tail = "\n".join(self.stderr_tail())
                    if tail:
                        raise TimeoutError(
                            f"subprocess timed out; stderr_tail=\n{tail}"
                        ) from e
                    raise TimeoutError("subprocess timed out") from e
                if not raw:
                    exit_code = proc.returncode
                    if exit_code is None:
                        try:
                            exit_code = await asyncio.wait_for(
                                proc.wait(), timeout=0.2
                            )
                        except Exception:
                            exit_code = None

                    tail = "\n".join(self.stderr_tail())
                    msg = "subprocess closed stdout"
                    if exit_code is not None:
                        msg = f"{msg}; exit_code={exit_code}"
                    if tail:
                        msg = f"{msg}; stderr_tail=\n{tail}"
                    raise RuntimeError(msg)
            else:
                popen = self._popen
                if (
                    popen is None
                    or popen.stdin is None
                    or popen.stdout is None
                ):
                    raise RuntimeError("subprocess not started")
                code = popen.poll()
                if code is not None:
                    raise RuntimeError(f"subprocess exited: {code}")

                # 这种情况下 (比如 Windows 上老版本 asyncio 的局限)，
                # `popen` 是 `subprocess.Popen` 同步对象，它的 `.write()` 和 `.readline()` 都是【会卡死整个 Python 的单进程 GIL】的阻塞调用！
                loop = asyncio.get_running_loop()
                line = json.dumps(
                    req,
                    ensure_ascii=False,
                    separators=(",", ":"),
                )

                # 把死等操作包进一个普通的无参函数中
                def _write() -> None:
                    assert popen.stdin is not None
                    popen.stdin.write((line + "\n").encode("utf-8"))
                    popen.stdin.flush()

                # 神来之笔：用 `run_in_executor` 把这个卡死的函数丢到一个后台的线程池 (Thread Pool) 里面去执行！
                # 这样主协程依然可以通过 await 优雅地交出控制权，保持系统非阻塞高并发！
                await loop.run_in_executor(None, _write)

                def _readline() -> bytes:
                    assert popen.stdout is not None
                    return popen.stdout.readline()

                try:
                    raw = await asyncio.wait_for(
                        loop.run_in_executor(None, _readline), # 同样，把卡死的 readline 甩到线程池里读取
                        timeout=timeout_s,
                    )
                except asyncio.TimeoutError as e:
                    tail = "\n".join(self.stderr_tail())
                    if tail:
                        raise TimeoutError(
                            f"subprocess timed out; stderr_tail=\n{tail}"
                        ) from e
                    raise TimeoutError("subprocess timed out") from e

                if not raw:
                    exit_code = popen.poll()
                    tail = "\n".join(self.stderr_tail())
                    msg = "subprocess closed stdout"
                    if exit_code is not None:
                        msg = f"{msg}; exit_code={exit_code}"
                    if tail:
                        msg = f"{msg}; stderr_tail=\n{tail}"
                    raise RuntimeError(msg)

            txt = raw.decode("utf-8", errors="replace").strip()
            try:
                msg = json.loads(txt)
            except Exception as e:
                raise RuntimeError(f"invalid json response: {txt}") from e

            if not isinstance(msg, dict):
                raise RuntimeError("invalid response type")

            if self._strict_request_id:
                resp_id = str(msg.get("request_id") or "").strip()
                if not resp_id:
                    raise RuntimeError("response missing request_id")
                if resp_id != req_id:
                    raise RuntimeError(
                        "response request_id mismatch: "
                        f"expected={req_id} got={resp_id}"
                    )

            return JsonLineSubprocessResult(
                response=msg,
                stderr_tail=self.stderr_tail(),
            )

    async def stop(self, *, timeout_s: float = 2.0) -> None:
        proc = self._proc
        popen = self._popen
        if proc is None and popen is None:
            return

        if proc is not None:
            if proc.returncode is None:
                proc.terminate()
                try:
                    await asyncio.wait_for(proc.wait(), timeout=timeout_s)
                except asyncio.TimeoutError:
                    proc.kill()
                    try:
                        await asyncio.wait_for(proc.wait(), timeout=timeout_s)
                    except Exception:
                        pass
                except Exception:
                    pass

        t = self._stderr_task
        if t is not None:
            t.cancel()
            try:
                await t
            except asyncio.CancelledError:
                pass
            except Exception:
                pass

        if popen is not None:
            code = popen.poll()
            if code is None:
                try:
                    popen.terminate()
                except Exception:
                    pass

                loop = asyncio.get_running_loop()
                try:
                    await asyncio.wait_for(
                        loop.run_in_executor(None, popen.wait),
                        timeout=timeout_s,
                    )
                except asyncio.TimeoutError:
                    try:
                        popen.kill()
                    except Exception:
                        pass
                    try:
                        await asyncio.wait_for(
                            loop.run_in_executor(None, popen.wait),
                            timeout=timeout_s,
                        )
                    except Exception:
                        pass
                except Exception:
                    pass

        self._proc = None
        self._stderr_task = None
        self._popen = None
        self._stderr_thread = None

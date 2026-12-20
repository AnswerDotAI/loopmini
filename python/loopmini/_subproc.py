"A nonblocking process spawn feeding asyncio's standard subprocess transport."
import threading
from asyncio import base_subprocess, CancelledError, shield, wait

__all__ = ["SubprocessTransport", "spawn"]

def _discard(proc):
    with proc: proc.kill()

async def spawn(loop, popen):
    "Start Popen in the executor and reap the child if cancelled before handoff."
    pending = loop.run_in_executor(None, popen)
    cancelled = None
    # A direct await would cancel the future, losing the handle to a child still being spawned.
    while not pending.done():
        try: await wait([pending])
        except (CancelledError, KeyboardInterrupt) as e: cancelled = e
    if cancelled is None: return pending.result()
    if pending.exception() is None: await shield(loop.run_in_executor(None, _discard, pending.result()))
    raise cancelled

class SubprocessTransport(base_subprocess.BaseSubprocessTransport):
    def __init__(self, loop, protocol, args, shell, stdin, stdout, stderr, bufsize, proc, waiter=None, extra=None, **kwargs):
        self._prepared_proc = proc
        super().__init__(loop, protocol, args, shell, stdin, stdout, stderr, bufsize, waiter, extra, **kwargs)
        threading.Thread(target=self._reap, daemon=True).start()

    def _start(self, **kwargs):
        self._proc = self._prepared_proc
        del self._prepared_proc

    def _reap(self):
        returncode = self._proc.wait()
        try: self._loop.call_soon_threadsafe(self._process_exited, returncode)
        except RuntimeError: pass

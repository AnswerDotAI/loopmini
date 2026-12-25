"A nonblocking process spawn feeding asyncio's standard subprocess transport."
import subprocess, threading
from asyncio import base_subprocess, CancelledError, shield, wait

__all__ = ["SubprocessTransport", "spawn"]

def _discard(proc):
    with proc: proc.kill()

async def spawn(loop, args, opts):
    "Start Popen in the executor and reap the child if cancelled before handoff."
    pending = loop.run_in_executor(None, lambda: subprocess.Popen(args, **opts))
    cancelled = None
    # A direct await would cancel the future, losing the handle to a child still being spawned.
    while not pending.done():
        try: await wait([pending])
        except (CancelledError, KeyboardInterrupt) as e: cancelled = e
    if cancelled is None: return pending.result()
    if pending.exception() is None: await shield(loop.run_in_executor(None, _discard, pending.result()))
    raise cancelled

class SubprocessTransport(base_subprocess.BaseSubprocessTransport):
    def _start(self, proc, **kwargs):
        self._proc = proc
        threading.Thread(target=self._reap, daemon=True).start()

    def _reap(self):
        returncode = self._proc.wait()
        try: self._loop.call_soon_threadsafe(self._process_exited, returncode)
        except RuntimeError: pass

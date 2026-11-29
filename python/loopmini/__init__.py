"""Drop-in `asyncio.BaseEventLoop` backed by a Rust level-triggered reactor (`polling` over kqueue/epoll).

Pass `new_event_loop` as `loop_factory` to `asyncio.run()` or `asyncio.Runner()`.

```python
import asyncio

async def main():
    await asyncio.sleep(0.1)
    return await asyncio.to_thread(lambda: 42)

asyncio.run(main(), loop_factory=new_event_loop)
```
"""
# - title: API reference

from ._core import __version__
from ._loop import new_event_loop

__all__ = ["__version__", "new_event_loop", "Loop"]


"""## Embedding with a shared Rust reactor

When embedding Python inside a Rust host, pass a `_core.Reactor` instance into `new_event_loop(reactor=...)` or `Loop(reactor=...)` so Rust tasks and Python `asyncio` share the same reactor and thread-safe wakeup path.
"""

from ._loop import Loop

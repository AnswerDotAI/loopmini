---
title: API Reference
description: Rust-backed asyncio event loop factory and Loop class
module: loopmini
---

`loopmini` provides a drop-in `asyncio.BaseEventLoop` backed by a Rust level-triggered reactor (`polling` over kqueue/epoll). Pass `new_event_loop` as `loop_factory` to `asyncio.run()`.

```python
import asyncio

async def main():
    await asyncio.sleep(0.1)
    return await asyncio.to_thread(lambda: 42)

asyncio.run(main(), loop_factory=new_event_loop)
```

{{< doc new_event_loop >}}

## Embedding with a shared Rust reactor

When embedding Python inside a Rust host, pass a `_core.Reactor` instance into `new_event_loop(reactor=...)` or `Loop(reactor=...)` so Rust tasks and Python `asyncio` share the same reactor and thread-safe wakeup path.

{{< doc Loop >}}

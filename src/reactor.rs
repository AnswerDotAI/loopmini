//! PyO3-free reactor core: ready queue, timer map, fd interest map, and poll phases, generic over the handle type so Rust and Python drivers share it.
use polling::{Event, Events, Poller};
use std::collections::{BTreeMap, HashMap, VecDeque};
use std::ops::ControlFlow;
use std::os::fd::BorrowedFd;
use std::sync::Mutex;
use std::time::{Duration, Instant};
use std::{io, mem};

/// The handles waiting to read and to write one fd.
type Sides<H> = [Option<H>; 2];
const READ: usize = 0;
const WRITE: usize = 1;

fn interest<H>(fd: usize, sides: &Sides<H>) -> Event { Event::new(fd, sides[READ].is_some(), sides[WRITE].is_some()) }

fn borrowed(fd: usize) -> BorrowedFd<'static> { unsafe { BorrowedFd::borrow_raw(fd as i32) } }

struct Inner<H> {
    ready: VecDeque<H>,
    timers: BTreeMap<(u64, u64), H>, // keyed on (deadline µs, submission seq): first entry is next due
    fds: HashMap<usize, Sides<H>>, seq: u64, stop: bool,
}

pub struct Reactor<H> { inner: Mutex<Inner<H>>, tsq: Mutex<VecDeque<H>>, poller: Poller, start: Instant }

impl<H: Clone> Reactor<H> {
    pub fn new() -> io::Result<Self> {
        Ok(Self { inner: Mutex::new(Inner { ready: VecDeque::new(), timers: BTreeMap::new(), fds: HashMap::new(), seq: 0, stop: false }),
            tsq: Mutex::new(VecDeque::new()), poller: Poller::new()?, start: Instant::now() })
    }

    fn now_us(&self) -> u64 { self.start.elapsed().as_micros() as u64 }

    pub fn time(&self) -> f64 { self.start.elapsed().as_secs_f64() }

    pub fn schedule(&self, h: H) { self.inner.lock().unwrap().ready.push_back(h) }

    /// Safe from any thread: queues the handle and wakes a blocked `poll`.
    pub fn schedule_ts(&self, h: H) -> io::Result<()> { self.tsq.lock().unwrap().push_back(h); self.poller.notify() }

    /// `when` is in seconds on this reactor's `time()` clock. Returns the timer's key, which `cancel_timer` accepts until the timer fires.
    pub fn schedule_at(&self, when: f64, h: H) -> (u64, u64) {
        let mut inner = self.inner.lock().unwrap();
        inner.seq += 1;
        let key = ((when.max(0.) * 1e6) as u64, inner.seq);
        inner.timers.insert(key, h);
        key
    }

    /// Drop a scheduled timer. False when it already fired (or was already removed):
    /// the promoted handle then carries its own cancelled flag, which dispatch skips.
    pub fn cancel_timer(&self, key: (u64, u64)) -> bool { self.inner.lock().unwrap().timers.remove(&key).is_some() }

    pub fn timer_count(&self) -> usize { self.inner.lock().unwrap().timers.len() }

    /// Replace the handle on one side of `fd`, then tell the poller what the fd now waits for. Returns whether there was a handle.
    fn set_side(&self, fd: usize, side: usize, h: Option<H>) -> io::Result<bool> {
        let fds = &mut self.inner.lock().unwrap().fds;
        let known = fds.contains_key(&fd);
        let sides = fds.entry(fd).or_default();
        let had = mem::replace(&mut sides[side], h).is_some();
        let ev = interest(fd, sides);
        if !ev.readable && !ev.writable {
            fds.remove(&fd);
            if known { let _ = self.poller.delete(borrowed(fd)); }
        } else if known { self.poller.modify(borrowed(fd), ev)? }
        else { unsafe { self.poller.add(fd as i32, ev)? } }
        Ok(had)
    }

    pub fn add_reader(&self, fd: usize, h: H) -> io::Result<()> { self.set_side(fd, READ, Some(h)).map(drop) }
    pub fn add_writer(&self, fd: usize, h: H) -> io::Result<()> { self.set_side(fd, WRITE, Some(h)).map(drop) }
    pub fn remove_reader(&self, fd: usize) -> io::Result<bool> { self.set_side(fd, READ, None) }
    pub fn remove_writer(&self, fd: usize) -> io::Result<bool> { self.set_side(fd, WRITE, None) }

    pub fn stop(&self) -> io::Result<()> { self.inner.lock().unwrap().stop = true; self.poller.notify() }

    pub fn close(&self) {
        let mut inner = self.inner.lock().unwrap();
        for (fd, _) in inner.fds.drain() { let _ = self.poller.delete(borrowed(fd)); }
        inner.ready.clear();
        inner.timers.clear();
        self.tsq.lock().unwrap().clear();
    }

    /// One turn's first phase: consume a pending stop, promote due timers, and say how long the driver may block in `poll`.
    pub fn next_timeout(&self) -> ControlFlow<(), Option<Duration>> {
        let mut inner = self.inner.lock().unwrap();
        if mem::take(&mut inner.stop) { return ControlFlow::Break(()); }
        let Inner { ready, timers, .. } = &mut *inner;
        let now = self.now_us();
        while let Some(timer) = timers.first_entry().filter(|timer| timer.key().0 <= now) { ready.push_back(timer.remove()) }
        // Clamped like CPython's MAXIMUM_SELECT_TIMEOUT: a sleep(inf) timer saturates
        // to u64::MAX, and a pure-Rust consumer blocking in `poll` would hand that
        // timespec to kqueue, which rejects it with EINVAL
        const MAX_POLL_US: u64 = 86_400_000_000;
        ControlFlow::Continue(if !ready.is_empty() { Some(Duration::ZERO) }
        else { timers.keys().next().map(|(when, _)| Duration::from_micros((when - now).saturating_add(1).min(MAX_POLL_US))) })
    }

    /// Blocking wait; holds no locks, so drivers may run it with the GIL released.
    pub fn poll(&self, timeout: Option<Duration>) -> io::Result<Events> {
        let mut events = Events::new();
        self.poller.wait(&mut events, timeout)?;
        Ok(events)
    }

    /// Queue handles for fired fd events (re-arming the oneshot sources) and any cross-thread handles, each of which woke `poll`.
    pub fn process(&self, events: &Events) {
        let mut inner = self.inner.lock().unwrap();
        let Inner { ready, fds, .. } = &mut *inner;
        for ev in events.iter() {
            if let Some(sides) = fds.get(&ev.key) {
                if ev.readable { ready.extend(sides[READ].clone()) }
                if ev.writable { ready.extend(sides[WRITE].clone()) }
                let _ = self.poller.modify(borrowed(ev.key), interest(ev.key, sides));
            }
        }
        ready.append(&mut self.tsq.lock().unwrap());
    }

    /// How many handles this turn should run. Handles scheduled while they run wait for the next turn.
    pub fn ready_count(&self) -> usize { self.inner.lock().unwrap().ready.len() }

    pub fn pop_ready(&self) -> Option<H> { self.inner.lock().unwrap().ready.pop_front() }

    /// Put back a popped handle that never ran.
    pub fn requeue_front(&self, h: H) { self.inner.lock().unwrap().ready.push_front(h) }
}

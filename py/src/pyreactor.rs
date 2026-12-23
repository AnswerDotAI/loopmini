//! The Python-facing reactor: scheduling and readiness methods plus the canonical dispatch loop. The dispatch loop carries the injected-exception requeue rule, which must exist exactly once.
use loopmini::reactor::Reactor as ReactorCore;
use polling::Events;
use pyo3::intern;
use pyo3::prelude::*;
use std::ops::ControlFlow;

#[pyclass(name = "Reactor")]
pub struct PyReactor { core: ReactorCore<Py<PyAny>> }

#[pymethods]
impl PyReactor {
    #[new]
    fn new() -> PyResult<Self> { Ok(Self { core: ReactorCore::new()? }) }

    fn time(&self) -> f64 { self.core.time() }
    fn schedule(&self, h: Py<PyAny>) { self.core.schedule(h) }
    fn schedule_ts(&self, h: Py<PyAny>) -> PyResult<()> { Ok(self.core.schedule_ts(h)?) }
    fn schedule_at(&self, when: f64, h: Py<PyAny>) -> (u64, u64) { self.core.schedule_at(when, h) }
    fn cancel_timer(&self, key: (u64, u64)) -> bool { self.core.cancel_timer(key) }
    fn timer_count(&self) -> usize { self.core.timer_count() }
    fn add_reader(&self, fd: usize, h: Py<PyAny>) -> PyResult<()> { Ok(self.core.add_reader(fd, h)?) }
    fn add_writer(&self, fd: usize, h: Py<PyAny>) -> PyResult<()> { Ok(self.core.add_writer(fd, h)?) }
    fn remove_reader(&self, fd: usize) -> PyResult<bool> { Ok(self.core.remove_reader(fd)?) }
    fn remove_writer(&self, fd: usize) -> PyResult<bool> { Ok(self.core.remove_writer(fd)?) }
    fn stop(&self) -> PyResult<()> { Ok(self.core.stop()?) }
    fn close(&self) { self.core.close() }

    fn run(&self, py: Python) -> PyResult<()> {
        loop {
            py.check_signals()?;
            let ControlFlow::Continue(timeout) = self.core.next_timeout() else { return Ok(()) };
            let events = match py.detach(|| self.core.poll(timeout)) {
                Ok(ev) => ev, Err(e) if e.kind() == std::io::ErrorKind::Interrupted => Events::new(), Err(e) => return Err(e.into())
            };
            self.core.process(&events);
            for _ in 0..self.core.ready_count() {
                let Some(h) = self.core.pop_ready() else { break };
                // An injected async exception (e.g. KeyboardInterrupt) can surface at either Python call. Only a handle whose `_run` began may be dropped: losing a task wakeup orphans the task.
                let cancelled = h.bind(py).getattr(intern!(py, "_cancelled")).and_then(|v| v.extract::<bool>());
                let (e, began) = match cancelled {
                    Ok(true) => continue,
                    Err(e) => (e, false),
                    Ok(false) => match h.bind(py).call_method0(intern!(py, "_run")) {
                        Ok(_) => continue,
                        // A single-frame traceback means the exception surfaced at `_run`'s entry. A deeper one means the callback began (CPython semantics).
                        Err(e) => { let began = e.traceback(py).is_some_and(|tb| tb.getattr("tb_next").is_ok_and(|n| !n.is_none())); (e, began) }
                    },
                };
                if !began { self.core.requeue_front(h) }
                return Err(e);
            }
        }
    }
}

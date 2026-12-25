use std::ops::ControlFlow;
use std::sync::Arc;
use std::thread;
use std::time::Duration;

use loopmini::reactor::Reactor;

#[test]
fn cross_thread_schedule_wakes_poll() {
    let reactor = Arc::new(Reactor::new().unwrap());
    reactor.schedule_at(f64::INFINITY, "inf");
    assert_eq!(reactor.next_timeout(), ControlFlow::Continue(Some(Duration::from_secs(86_400))));
    let sender = reactor.clone();
    let thread = thread::spawn(move || {
        thread::sleep(Duration::from_millis(10));
        sender.schedule_ts("ready").unwrap();
    });
    let events = reactor.poll(None).unwrap();
    reactor.process(&events);
    thread.join().unwrap();
    assert_eq!((reactor.ready_count(), reactor.pop_ready()), (1, Some("ready")));
}

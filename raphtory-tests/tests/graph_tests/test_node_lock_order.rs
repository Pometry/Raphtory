use raphtory::{
    db::api::view::{
        internal::{FilterOps, FilterState},
        Filter,
    },
    prelude::*,
};
use std::{
    sync::{
        atomic::{AtomicBool, AtomicU64, Ordering},
        mpsc, Arc,
    },
    thread,
    time::Duration,
};
use storage::Args;

const OLD: u64 = 8;
const WRITERS: u64 = 4;
const NEW: u64 = 1_000_000;

#[test]
fn neighbour_walk_from_a_new_segment_does_not_deadlock_with_add_edge() {
    let g = Graph::new_with_config(Args::default().with_max_node_page_len(4)).unwrap();
    for i in 0..OLD {
        g.add_node(0, i, NO_PROPS, None, None).unwrap();
    }
    let view = g.filter(NodeFilter.degree().ge(1u64)).unwrap();
    assert_eq!(view.filter_state(), FilterState::Nodes);

    let stop = Arc::new(AtomicBool::new(false));
    let added: Arc<Vec<AtomicU64>> = Arc::new((0..WRITERS).map(|_| AtomicU64::new(0)).collect());
    let (done, finished) = mpsc::channel();
    let mut spawned = vec![];
    for w in 0..WRITERS {
        let (g, stop, added, done) = (g.clone(), stop.clone(), added.clone(), done.clone());
        let handle = thread::spawn(move || {
            let mut k = 1;
            while !stop.load(Ordering::Relaxed) {
                let new = NEW * (w + 1) + k;
                g.add_edge(k as i64, (k * 7) % OLD, new, NO_PROPS, None)
                    .unwrap();
                added[w as usize].store(k, Ordering::Relaxed);
                k += 1;
            }
            done.send(()).unwrap();
        });
        spawned.push(handle);
    }
    for r in 0..WRITERS {
        let (view, stop, added, done) = (view.clone(), stop.clone(), added.clone(), done.clone());
        let handle = thread::spawn(move || {
            while !stop.load(Ordering::Relaxed) {
                let k = added[r as usize].load(Ordering::Relaxed);
                if let Some(node) = view.node(NEW * (r + 1) + k) {
                    node.degree();
                }
            }
            done.send(()).unwrap();
        });
        spawned.push(handle);
    }

    thread::sleep(Duration::from_secs(3));
    stop.store(true, Ordering::Relaxed);
    for _ in &spawned {
        finished
            .recv_timeout(Duration::from_secs(10))
            .expect("a reader or writer is stuck");
    }
    for handle in spawned {
        handle.join().unwrap();
    }
}

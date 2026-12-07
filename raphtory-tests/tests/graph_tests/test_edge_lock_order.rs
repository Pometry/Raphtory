use raphtory::{
    db::{
        api::view::{
            internal::{FilterOps, FilterState},
            Filter,
        },
        graph::views::filter::model::{node_filter::NodeFilter, PropertyExprFactory},
    },
    prelude::*,
};
use std::{
    sync::{
        atomic::{AtomicBool, Ordering},
        mpsc, Arc,
    },
    thread,
    time::Duration,
};
use storage::Args;

const NODES: u64 = 64;

#[test]
fn filtered_neighbour_walk_does_not_deadlock_with_add_edge() {
    let g = Graph::new_with_config(
        Args::default()
            .with_max_node_page_len(4)
            .with_max_edge_page_len(8),
    )
    .unwrap();
    for i in 0..NODES {
        g.add_node(0, i, NO_PROPS, None, None)
            .unwrap()
            .add_metadata([("m", 1u64)])
            .unwrap();
        for hop in [1, 7] {
            g.add_edge(0, i, (i + hop) % NODES, NO_PROPS, None).unwrap();
        }
    }
    let view = g
        .filter(NodeFilter.metadata("m").eq(1u64))
        .unwrap()
        .window(1, i64::MAX);
    assert_eq!(view.filter_state(), FilterState::Both);

    let stop = Arc::new(AtomicBool::new(false));
    let (done, finished) = mpsc::channel();
    let mut spawned = vec![];
    for w in 0..4u64 {
        let (g, stop, done) = (g.clone(), stop.clone(), done.clone());
        let handle = thread::spawn(move || {
            let mut t = 1;
            while !stop.load(Ordering::Relaxed) {
                let i = (t * 13 + w) % NODES;
                g.add_edge(t as i64, i, (i + 1) % NODES, NO_PROPS, None)
                    .unwrap();
                t += 1;
            }
            done.send(()).unwrap();
        });
        spawned.push(handle);
    }
    for r in 0..4u64 {
        let (view, stop, done) = (view.clone(), stop.clone(), done.clone());
        let handle = thread::spawn(move || {
            let mut k = r;
            while !stop.load(Ordering::Relaxed) {
                if let Some(node) = view.node(k % NODES) {
                    node.degree();
                }
                k += 1;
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

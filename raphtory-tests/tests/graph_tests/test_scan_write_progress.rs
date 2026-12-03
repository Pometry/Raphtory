use raphtory::prelude::*;
use std::{
    sync::{
        atomic::{AtomicBool, Ordering},
        mpsc, Arc,
    },
    thread,
    time::Duration,
};
use storage::Args;

const NODES: u64 = 10_000;

#[test]
fn writes_finish_while_scans_overlap() {
    let g = Graph::new_with_config(Args::default().with_max_node_page_len(256)).unwrap();
    for i in 0..NODES {
        g.add_edge(0, i, (i + 1) % NODES, NO_PROPS, None).unwrap();
    }

    let stop = Arc::new(AtomicBool::new(false));
    let scans: Vec<_> = (0..4)
        .map(|_| {
            let (g, stop) = (g.clone(), stop.clone());
            thread::spawn(move || {
                while !stop.load(Ordering::Relaxed) {
                    g.nodes().iter().map(|node| node.degree()).sum::<usize>();
                }
            })
        })
        .collect();
    thread::sleep(Duration::from_millis(100));

    let (done, finished) = mpsc::channel();
    let writer = g.clone();
    thread::spawn(move || {
        for t in 1..=100u64 {
            writer
                .add_edge(t as i64, t * 7 % NODES, t * 13 % NODES, NO_PROPS, None)
                .unwrap();
        }
        done.send(()).unwrap();
    });
    let result = finished.recv_timeout(Duration::from_secs(10));
    stop.store(true, Ordering::Relaxed);
    for scan in scans {
        scan.join().unwrap();
    }
    result.expect("writes did not finish while scans ran");
}

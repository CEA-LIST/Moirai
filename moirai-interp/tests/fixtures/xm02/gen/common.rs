// XM.02 golden driver, the part every model shares. Copied by `regen.sh` into
// the crate `arachne generate` (Arachne f3f94bb) writes for one metamodel, as
// `examples/xm02/common.rs` beside the model's file (`examples/xm02/main.rs`),
// and built against Moirai v0.8.2, the tag the generator pins; never built in
// this workspace.
//
// Two replicas `a` and `b` (`twins_log`), one scenario at a time: `a`/`b`
// send, `to_a`/`to_b` deliver everything the other sent since, in send order.
// After the scenario both are synced and must serve the same ReadAsEcore bytes;
// replica a's bytes are the golden.

use moirai_crdt::utils::membership::twins_log;
use moirai_protocol::broadcast::message::EventMessage;
use moirai_protocol::broadcast::tcsb::Tcsb;
use moirai_protocol::crdt::query::Read;
use moirai_protocol::replica::{IsReplica, Replica};

type Rep = Replica<Log, Tcsb<Op>>;

pub struct Play {
    reps: [Rep; 2],
    pending: [Vec<EventMessage<Op>>; 2],
}

impl Play {
    fn new() -> Self {
        let (a, b) = twins_log::<Log>();
        Play { reps: [a, b], pending: [Vec::new(), Vec::new()] }
    }
    fn send(&mut self, seat: usize, op: Op) {
        let msg = self.reps[seat]
            .send(op.clone())
            .unwrap_or_else(|why| panic!("replica {seat} refused {op:?}: {why:?}"));
        self.pending[seat].push(msg);
    }
    pub fn a(&mut self, op: Op) {
        self.send(0, op)
    }
    pub fn b(&mut self, op: Op) {
        self.send(1, op)
    }
    fn deliver(&mut self, to: usize) {
        for msg in std::mem::take(&mut self.pending[1 - to]) {
            self.reps[to].receive(msg);
        }
    }
    pub fn to_a(&mut self) {
        self.deliver(0)
    }
    pub fn to_b(&mut self) {
        self.deliver(1)
    }
    /// The plain read of replica `seat` (the scenarios find reference ends in it).
    pub fn value(&self, seat: usize) -> Value {
        self.reps[seat].query(&Read::<Value>::new())
    }
    fn xmi(&self, seat: usize) -> Vec<u8> {
        self.reps[seat].query(&ReadAsEcore::new())
    }
}

fn main() {
    let out = std::path::PathBuf::from(std::env::args().nth(1).expect("the output directory"));
    std::fs::create_dir_all(&out).expect("the output directory");
    for (name, scenario) in SCENARIOS {
        let mut play = Play::new();
        scenario(&mut play);
        play.to_b();
        play.to_a();
        let (a, b) = (play.xmi(0), play.xmi(1));
        assert_eq!(
            String::from_utf8_lossy(&a),
            String::from_utf8_lossy(&b),
            "{name}: the two generated replicas serve different XMI"
        );
        std::fs::write(out.join(format!("{name}.xmi")), &a).expect("the golden");
        println!("{name}: {} bytes", a.len());
    }
}

//! NW.31p oracle: a recording transport for moirai-netstack-node, shared by
//! the frame differential and the refusal cases.
#![allow(dead_code)]

use std::cell::RefCell;
use std::rc::Rc;

/// Frames a node sent, as (`*` for a broadcast or the peer, the frame's JSON).
pub type Out = Rc<RefCell<Vec<(String, String)>>>;

/// Records every frame and receives none: the test hands frames over itself.
pub struct RecNet {
    pub me: String,
    pub out: Out,
}

impl moirai_netstack_transport::transport::CrdtTransport for RecNet {
    fn local_id(&self) -> &String {
        &self.me
    }
    fn send(
        &mut self,
        peer: &String,
        msg: moirai_netstack::TransportMessage,
    ) -> moirai_netstack_transport::transport::TransportResult<()> {
        let text = serde_json::to_string(&msg).expect("a frame serializes");
        self.out.borrow_mut().push((peer.clone(), text));
        Ok(())
    }
    fn broadcast(
        &mut self,
        msg: moirai_netstack::TransportMessage,
    ) -> moirai_netstack_transport::transport::TransportResult<()> {
        let text = serde_json::to_string(&msg).expect("a frame serializes");
        self.out.borrow_mut().push(("*".to_string(), text));
        Ok(())
    }
    fn try_recv(
        &mut self,
    ) -> moirai_netstack_transport::transport::TransportResult<
        Option<(String, moirai_netstack::TransportMessage)>,
    > {
        Ok(None)
    }
    fn peers(&self) -> Vec<moirai_netstack_transport::transport::PeerInfo> {
        Vec::new()
    }
    fn is_connected(&self, _: &String) -> bool {
        true
    }
    fn pause_peer(
        &mut self,
        _: &String,
    ) -> moirai_netstack_transport::transport::TransportResult<()> {
        Ok(())
    }
    fn resume_peer(
        &mut self,
        _: &String,
    ) -> moirai_netstack_transport::transport::TransportResult<()> {
        Ok(())
    }
    fn pause_all(&mut self) -> moirai_netstack_transport::transport::TransportResult<()> {
        Ok(())
    }
    fn resume_all(&mut self) -> moirai_netstack_transport::transport::TransportResult<()> {
        Ok(())
    }
    fn buffered_count(&self, _: &String) -> usize {
        0
    }
    fn accept_connections(
        &mut self,
    ) -> moirai_netstack_transport::transport::TransportResult<Vec<String>> {
        Ok(Vec::new())
    }
}

use super::{
    omega_commit::OmegaCommit,
    oracle::{IsOracle, Omega},
};
use crate::{
    clock::causal_frontier::CausalFrontier, commitment::commit_log::CommitmentLog,
    replica::ReplicaId, state::log::IsLog,
};

pub trait UseOmega {
    fn set_leader(&mut self, leader: ReplicaId);

    fn committed_frontier(&self) -> Option<&CausalFrontier>;
}

impl<L> UseOmega for CommitmentLog<L, OmegaCommit<Omega>>
where
    L: IsLog,
{
    fn set_leader(&mut self, leader: ReplicaId) {
        let protocol = self.protocol_mut();
        let id = protocol
            .get_members()
            .iter()
            .find_map(|(id, name)| (*name == leader).then_some(*id))
            .expect("Oracle leader must be a configured member");
        protocol.get_mut_oracle().set_leader(id);
    }

    fn committed_frontier(&self) -> Option<&CausalFrontier> {
        CommitmentLog::committed_frontier(self)
    }
}

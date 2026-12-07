//! A node replicating an add-wins set of strings, started from the environment
//! by `moirai_netstack_start::run` (see the README's network stack section).

fn main() {
    if moirai_netstack_start::run(moirai_netstack_crdt::awset::factory(), ()).is_err() {
        std::process::exit(1);
    }
}

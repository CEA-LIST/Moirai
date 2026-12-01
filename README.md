# Moirai

<div align="center">

[![GitHub stars](https://img.shields.io/github/stars/CEA-LIST/Moirai?style=social)](https://github.com/CEA-LIST/Moirai/stargazers)
[![License](https://img.shields.io/badge/license-Apache%202.0-blue.svg)](LICENSE)
[![Rust Version](https://img.shields.io/badge/rust-1.70%2B-orange.svg)](https://www.rust-lang.org)
[![Build Status](https://img.shields.io/github/actions/workflow/status/CEA-LIST/Moirai/rust.yml?branch=master)](https://github.com/CEA-LIST/Moirai/actions)

**A Rust Implementation of the Pure Operation-Based CRDT Framework, made for Building Collaborative Applications**

</div>

---

<div align="center">
  <h2>⚠️ Work in Progress — In Development ⚠️</h2>
</div>

**This project is under active development.** The API and features are subject to change as we refine the framework.

## Overview

**Moirai** is a Rust-based implementation of the pure operation-based Conflict-free Replicated Data Types (CRDT) framework introduced by Baquero, Almeida, and Shoker (see [their paper](https://arxiv.org/abs/1710.04469)). Moirai provides a collection of ready-to-use and composable CRDT implementations. You can leverage it to create new CRDTs with custom conflict-resolution policies. Rust's extensive compilation target support makes Moirai an ideal choice for building collaborative applications.

Moirai serves as a research platform for developing novel CRDTs tailored for collaborative Model-Based Systems Engineering (MBSE) and for advancing algorithms to enhance the scalability of the Pure Op framework. It features CRDT composition for building complex replicated data types, a set of flexible data structures for storing CRDT states, a fuzzer tool for verification and performance testing, and exclusive CRDT implementations including a Pure Op-based Nested Multigraph.

## Project Organization

```sh
.
├── moirai-crdt/ # A collection of CRDT implementations built with Moirai.
├── moirai-fuzz/ # A fuzzer tool to verify the correctness and performance of implementations.
├── moirai-macros/ # Rust macros for specific CRDTs.
└── moirai-protocol/ # Implementation of the Pure Op framework's replication protocol.
```

## Network stack

The `moirai-netstack*` crates are one network library for replicated logs. Nodes built on Moirai's CRDT types run on it, through one replica trait (`ReplicaPort`) and one wire format (wire v1); any replica that implements `ReplicaPort` can run on it the same way. Governance and other application concerns stay outside the library: an application plugs them in through extensions on the node and through its own HTTP routes.

- `moirai-netstack` is the core. It holds the `ReplicaPort`, `ReplicaFactory` and `Extension` traits, the `Opaque` and `Progress` types, `LogId`, `LogPayload`, `TransportMessage` and the wire v1 encoding and decoding. It depends on no Moirai crate; its dependencies are serde, serde_json, flate2, base64 and stacker. Frame decoding accepts nesting up to 1024 levels deep and runs on a stack that `stacker` grows for it, so `stacker` is a native build dependency (it builds a small C shim) and a build of any consuming workspace needs a C compiler.
- `moirai-netstack-transport` provides the `CrdtTransport` trait and its implementations: direct TCP, a relay client, a composite that routes each peer to the provider that can reach it, and Zenoh behind the `zenoh` feature (on by default; `--no-default-features` builds a TCP-only library). It depends on `moirai-netstack`, and on the vendored Zenoh when the feature is on. A workspace that depends on it must repeat one patch line in its own `Cargo.toml` and copy `vendor/zenoh-1.10.1` beside it:

  ```toml
  [patch.crates-io]
  zenoh = { path = "vendor/zenoh-1.10.1" }
  ```

  `moirai_netstack_transport::zenoh_patch::check()` returns an error naming this line when the build links stock Zenoh instead.

  Every put a Zenoh transport makes carries a tag attachment: a nonce drawn when the transport opens and a sequence number that rises put after put, the same on each copy of a put a dialled node's two sessions make. A receiver hands on the first copy of a sender's tag and drops the rest while the tag is among the last 65,536 it remembers, and hands on every untagged frame, so a node from before the change still reaches it. The frame payload is the unchanged wire v1 JSON.
- `moirai-netstack-node` provides `Node<F, T>`, generic over a `ReplicaFactory` and a `CrdtTransport`. A node hosts logs by id, filters frames for logs it does not host, applies operations and batches under the etag rule, catches a log up by delta, transfers state when the replica offers it, and refuses a returning member. When it answers a `SyncRequest` for a log with history it sends the batch first and then asks back the sender once per unchanged lead, for the events the sender's frontier names and this node has not delivered; a log with no history leaves catching up to state transfer and gets no ask-back. It depends on `moirai-netstack` and `moirai-netstack-transport` (without default features; its own `zenoh` feature turns Zenoh on).
- `moirai-netstack-http` provides the generic HTTP routes over a `Node`, served with tiny_http, and a `Routes` trait through which an application adds its own routes. It depends on `moirai-netstack`, `moirai-netstack-node` and `moirai-netstack-transport`.
- `moirai-netstack-start` is the launcher: `run(factory, routes)` starts one node from the environment. It reads `REPLICA_ID`, `LISTEN_PORT`, `HTTP_PORT`, `HTTP_BIND_ADDR`, `LOG_ID`, `PORTS_FILE`, `PEERS_FILE` (or `PEERS`) and the transport's own variables; binds the HTTP listener before the ports are reported, writes the ports beside `PORTS_FILE` and renames them onto it, waits for the peers file once every report is out, and under Zenoh keeps the port the kernel chose for `LISTEN_PORT=0` for the node's whole life, not only until the peers are read. It depends on `moirai-netstack`, `moirai-netstack-node`, `moirai-netstack-transport` and `moirai-netstack-http`.
- `moirai-netstack-router` is the in-tree Zenoh router as a library and a binary. A peer-mode node is told only the router; the router gossips one hop, so the peers link to each other directly and keep exchanging after it stops. It binds `LISTEN_PORT` (port 0 reports the port the kernel chose in `PORTS_FILE`), turns multicast scouting off explicitly, and with `ROUTER_REGIONS` opens one Zenoh subregion per name plus a catch-all. It depends on Zenoh alone, on the transport's pin and features, so it runs one Zenoh build with the nodes; it sits beside them as the rendezvous they dial. Client-mode nodes through the router are not covered by this crate's tests.
- `moirai-netstack-crdt` (in `adapters/crdt`) implements `ReplicaPort` over Moirai's own replica and CRDT types. It depends on `moirai-netstack`, `moirai-protocol` and `moirai-crdt`, and offers ready factories such as `awset::factory()`. Its tests also use the node, the transport and the testkit.
- `moirai-netstack-testkit` provides a toy grow-only-set replica with no Moirai, and the two contract suites every adapter runs: `contract` at the port level and `contract_node` at the node level. It depends on `moirai-netstack`, `moirai-netstack-node` and `moirai-netstack-transport`.

Any Moirai log. A Moirai log type built with its crate's `serde` feature becomes a node with no network code of its own: the generic `moirai_netstack_crdt::factory::<Log, Value>()` wraps it, and `moirai_netstack_start::run` launches that factory. A late joiner catches up by state transfer: a donor sends a snapshot of its log and causal bookkeeping, and the joiner, which must have no history of its own, adopts it under its own id, appended to the donor's member table so every index in the log stays valid; delta catch-up then serves senders it already knows. Nodes can be paused and resumed over HTTP (`POST /api/pause/{peer}`, `POST /api/pause-all`, `POST /api/resume/{peer}`, `POST /api/resume-all`).

How they stack. Each line points down to a crate that the one above it depends on. The node is generic over the replica factory, so no adapter appears under it: the application chooses the adapter and hands its factory to the node.

```text
                        application
          (adds its own routes and extensions)
                |                                  |
                v                                  v
       moirai-netstack-start          +----------------------+----------------------+
       (the launcher)                 | moirai-netstack-crdt | moirai-netstack-     |
      |        |        |             |  (Moirai replicas)   |  testkit (toy)       |
      |        |        |             +----------------------+----------------------+
      v        v        v                       |       |                |
   moirai-  moirai-  moirai-                    v       v                |
   netstack netstack netstack             moirai-crdt  moirai-protocol   |
    -http    -node  -transport                                           |
      |        |        |                                                |
      +--------+--------+------------------------------------------------+
                                    v
   ==============================================================================
   moirai-netstack  (core: ReplicaPort, ReplicaFactory, Extension, wire v1)

   +-------------------------+
   | moirai-netstack-router  | . . . . . . . . . . . . . . . . . . nodes dial it at run time
   | (Zenoh only, no moirai  | . . . . . . . . . . . . . . . . . . through Zenoh
   |  crate)                 |
   +-------------------------+
```

Arrows and lines read as "depends on". The launcher sits on `http`, `node` and `transport`; `http` sits on `node`, and `node` on `transport`. The router's dotted line is not a dependency: it is a run-time link, the transport dialling the router when a node is told only the router. The testkit also depends on the node and the transport, and the crdt adapter uses them in its tests; those lines are left out to keep the drawing readable.

Optional features. Two launcher features are off by default, and an application turns them on in its own manifest (for example `moirai-netstack-start = { ..., features = ["bootnode", "dashboard"] }`); `BOOTNODE_URL` or `DASHBOARD_URL` set when its feature is not built in stops the node at start with an error naming the feature, never silently; the features' other variables are read only when the feature is built in.

- `bootnode` (moirai-netstack-start's, which turns on moirai-netstack-transport's own `bootnode` feature, also off by default): peer discovery through a `moirai-bootnode` directory, on the TCP transport only (`MOIRAI_TRANSPORT=tcp`; Zenoh finds its peers without one and refuses `BOOTNODE_URL`). `BOOTNODE_URL` is the bootnode's base URL and turns discovery on. `SESSION_ID` names the session to register in (default `default`). `ADVERTISE_ADDR` is the `host:port` other replicas dial to reach this one (default `$HOSTNAME:$LISTEN_PORT`, or `127.0.0.1:$LISTEN_PORT` without `HOSTNAME`). `RECONCILE_SECS` is the gap between re-registrations, each of which returns the current roster (default 5).
- `dashboard` (moirai-netstack-start's): with `DASHBOARD_URL` set, the node posts its counters (among them `delivered_ops` and `peer_count`, the same `GET /api/metrics` answers), its peers and, on a slower clock, its rendered state to `<DASHBOARD_URL>/api/ingest`. `DASHBOARD_INTERVAL_MS` (default 1000) and `DASHBOARD_STATE_INTERVAL_MS` (default 5000) set the two clocks. The node only dials out; a dashboard that is down costs dropped reports, never a blocked node.

Joining through a bootnode. A node started with `BOOTNODE_URL` and no `PEERS` knows no member of its session at start, so it refuses writes to its default log, with an error naming the join, until one of three things happens: its first three rosters from the bootnode name no other peer (it is the first node and starts the session alone), it adopts a peer's state by state transfer, or a peer answers its delta request. Once one of its first three rosters names another peer, starting alone is closed to it: it waits for that peer. A node that must accept writes offline from the start is given its peers with `PEERS` instead.

Binaries:

- `moirai-bootnode`: the session directory for the `bootnode` feature. It hands out peer addresses and never sees an operation. `POST /session/{sid}/register`, `GET /session/{sid}/peers`, `POST /session/{sid}/leave`, `GET /health`; `BOOTNODE_PORT` (default 7000), `BOOTNODE_TTL_SECS` (default 30) and `RELAY_ADDR` (a relay address handed on in every roster).
- `moirai-dashboard`: a live view of a session for the `dashboard` feature: `cargo run -p moirai-dashboard -- --port 8090` (or `DASHBOARD_PORT`), then `DASHBOARD_URL=http://<host>:8090` on the nodes. It serves a self-contained page (`GET /`, nothing loaded from the network), `GET /api/snapshot`, a server-sent event stream (`GET /api/stream`), `POST /api/ingest` and `GET /api/health`, and shows each replica's peers, delivered operations, state digest, staleness and divergence. It never dials a replica. Both binaries bind every interface (`0.0.0.0`).

Two nodes on one machine. The example `awset_node` of `moirai-netstack-crdt` is a whole application: an add-wins set of strings launched by `run`. The script below starts two such nodes on the TCP transport, each told the other with `PEERS` and both sharing one `LOG_ID` (32 hexadecimal characters), adds `apple` on the first node and waits until the second serves it. The nodes keep running in the background; stop them with `kill %1 %2` from the same shell.

```sh
cargo build -p moirai-netstack-crdt --example awset_node
node=${CARGO_TARGET_DIR:-target}/debug/examples/awset_node
log=0123456789abcdef0123456789abcdef
MOIRAI_TRANSPORT=tcp REPLICA_ID=a LISTEN_PORT=9001 HTTP_PORT=8001 LOG_ID=$log PEERS=b:127.0.0.1:9002 $node &
MOIRAI_TRANSPORT=tcp REPLICA_ID=b LISTEN_PORT=9002 HTTP_PORT=8002 LOG_ID=$log PEERS=a:127.0.0.1:9001 $node &
until curl -sf http://127.0.0.1:8001/api/state && curl -sf http://127.0.0.1:8002/api/state; do sleep 0.2; done
curl -s -X POST -H 'Content-Type: application/json' -d '{"Add":"apple"}' http://127.0.0.1:8001/api/op
until curl -s http://127.0.0.1:8002/api/state | grep -q apple; do sleep 0.2; done
curl -s http://127.0.0.1:8002/api/state
```

Running the tests, one crate at a time:

- `cargo test -p moirai-netstack`
- `cargo test -p moirai-netstack-transport` (the Zenoh tests need the default feature; `cargo test -p moirai-netstack-transport --no-default-features` runs the TCP-only tests)
- `cargo test -p moirai-netstack-node`
- `cargo test -p moirai-netstack-http`
- `cargo test -p moirai-netstack-start`
- `cargo test -p moirai-netstack-router`
- `cargo test -p moirai-netstack-crdt`
- `cargo test -p moirai-netstack-testkit`

## Publications

Moirai has been used in the following research:

- **[Automatic Generation of Local-First, Collaborative Modeling Languages](https://dl.acm.org/doi/10.1145/3822455.3830305).**
  Léo Olivier, Benoit Combemale, Marcos Didonet Del Fabro, Sébastien Gérard.
  _ACM/IEEE 29th International Conference on Model Driven Engineering Languages and Systems (MODELS)_, 2026.
- **[Hybrid Collaborative Modeling: Problem Analysis, Requirements, and Architectural Principles](https://www.jot.fm/contents/issue_2026_03/a27.html).**
  Léo Olivier, Marcos Didonet Del Fabro, Sébastien Gérard.
  _22nd European Conference on Modelling Foundations and Applications (ECMFA)_, 2026.
  DOI: 10.5381/jot.2026.25.3.a27.
- **[The Cost of Purity: Scalability Challenges in the Pure Operation-based CRDT Framework](https://cea.hal.science/view/index/docid/5739385).**
  Léo Olivier, Jim Bauwens, Marcos Didonet Del Fabro, Sébastien Gérard.
  _21st International Conference on Software Technologies (ICSOFT)_, 2026.
- **[A Local-First Collaborative Modeling Approach with Replicated Data Types](https://cea.hal.science/cea-05322894).**
  Léo Olivier, Kirollos Morcos, Marcos Didonet Del Fabro, Sébastien Gérard.
  _COPAMO 2025_, co-located with _MODELS 2025_, Grand Rapids, United States, 2025.

## License

This project is licensed under the Apache License 2.0. See the [LICENSE](LICENSE) file for details.

---

## Acknowledgments

Developed at [CEA LIST](https://list.cea.fr/en/), the French Alternative Energies and Atomic Energy Commission.

**Authors:**

- Léo Olivier ([@leo-olivier](https://github.com/leo-olivier))
- Kirollos Morcos ([@KirollosMorcos](https://github.com/KirollosMorcos))
- Hiba Ajabri
- van-Cam Pham

---

<div align="center">
  <blockquote cite="https://www.huxley.net/bnw/four.html">
    <p style="font-style:italic">Equal laws the Moirai make, <br /> Kings' and peasants' threads they take, <br /> And one weapon cuts them all.</p>
  </blockquote>
  <p>— Marquis de Racan</p>
</div>

<div align="center">

**[⬆ Back to Top](#moirai)**

Made with ❤️ by the CEA LIST team

</div>

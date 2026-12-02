# Moirai

## Overview

**Moirai** is a Rust-based implementation of the pure operation-based Conflict-free Replicated Data Types (CRDT) framework proposed by Baquero, Almeida, and Shoker (see [their paper](https://arxiv.org/abs/1710.04469)). Moirai provides a collection of ready-to-use CRDT implementations while remaining open to extension. You can leverage it to create new CRDTs with custom conflict-resolution policies. Rust's extensive compilation target support, including WebAssembly, makes Moirai an ideal choice for building collaborative web applications.

Moirai serves as a research platform for developing novel CRDTs tailored for Collaborative Model-Based Systems Engineering (MBSE) and for advancing techniques to enhance the scalability of the Pure Op framework. It features CRDT nesting and composition for building complex replicated data types, an extended query interface, a fuzzer tool for verification and performance testing, and exclusive CRDT implementations including a Pure Op-based Nested Multigraph.

## Project Organization

```sh
.
├── moirai-crdt/ # A collection of CRDT implementations built with Moirai.
├── moirai-fuzz/ # A fuzzer tool to verify the correctness and performance of implementations.
├── moirai-macros/ # Rust macros for specific CRDTs.
└── moirai-protocol/ # Implementation of the Pure Op framework's replication protocol.
```

## Network stack (moirai-netstack)

The `moirai-netstack*` crates are one network library for replicated logs. Nodes generated on Moirai's CRDT types and the interpreter both run on it, through one replica trait (`ReplicaPort`) and one wire format (wire v1). Governance and other application concerns stay outside the library: an application plugs them in through extensions on the node and through its own HTTP routes.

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
- `moirai-netstack-start` is the launcher: `run(factory, routes)` starts one node from the environment as 601c887's `model_node` does. It reads `REPLICA_ID`, `LISTEN_PORT`, `HTTP_PORT`, `HTTP_BIND_ADDR`, `LOG_ID`, `PORTS_FILE`, `PEERS_FILE` (or `PEERS`) and the transport's own variables; binds the HTTP listener before the ports are reported, writes the ports beside `PORTS_FILE` and renames them onto it, waits for the peers file once every report is out, and under Zenoh keeps the port the kernel chose for `LISTEN_PORT=0` for the node's whole life, not only until the peers are read (NW.30). It depends on `moirai-netstack`, `moirai-netstack-node`, `moirai-netstack-transport` and `moirai-netstack-http`.
- `moirai-netstack-router` is the in-tree Zenoh router as a library and a binary. A peer-mode node is told only the router; the router gossips one hop, so the peers link to each other directly and keep exchanging after it stops. It binds `LISTEN_PORT` (port 0 reports the port the kernel chose in `PORTS_FILE`), turns multicast scouting off explicitly, and with `ROUTER_REGIONS` opens one Zenoh subregion per name plus a catch-all. It depends on Zenoh alone, on the transport's pin and features, so it runs one Zenoh build with the nodes; it sits beside them as the rendezvous they dial. Client-mode nodes through the router are not covered by this crate's tests.
- `moirai-netstack-crdt` (in `adapters/crdt`) implements `ReplicaPort` over Moirai's own replica and CRDT types. It depends on `moirai-netstack`, `moirai-protocol` and `moirai-crdt`, and offers ready factories such as `awset::factory()`. Its tests also use the node, the transport and the testkit.
- `moirai-netstack-interp` (in `adapters/interp`) implements `ReplicaPort` over moirai-interp's `ModelLog`: `factory()` opens empty logs, as model_node hosts one before its `Install` arrives, and `installed(install)` opens logs with that table in force. Its bodies are moirai-network's messages, so a node over it sends the frames model_node's node sends, state transfer included (NW.31p). It depends on `moirai-netstack`, `moirai-protocol`, `moirai-interp` and `moirai-state-json`, the crate of the `QueryableLog` trait that `moirai-network` re-exports.
- `moirai-netstack-testkit` provides a toy grow-only-set replica with no Moirai, and the two contract suites every adapter runs: `contract` at the port level and `contract_node` at the node level. It depends on `moirai-netstack`, `moirai-netstack-node` and `moirai-netstack-transport`.

The generated path. A crate generated by Arachne 693dcb2 (NW.31ka, serde on the generated logs) from a metamodel (`arachne generate <model> -p <name> --moirai-path <moirai>`, built with its `serde` feature and its default features off) becomes a node with no network code of its own: its log and state types go to the generic `moirai_netstack_crdt::factory::<Log, Value>()`, and `moirai_netstack_start::run` launches that factory. The NW.31j demo runs three such nodes in Zenoh peer mode, told only the router, and pauses and resumes them over HTTP (`POST /api/pause/{peer}`, `POST /api/pause-all`, `POST /api/resume/{peer}`, `POST /api/resume-all`). A late joiner catches up by state transfer: a donor sends a snapshot of its log and causal bookkeeping, and the joiner, which must have no history of its own, adopts it under its own id, appended to the donor's member table so every index in the log stays valid; delta catch-up then serves senders it already knows. This is run end to end with `awset` nodes; the generated-node late join is not yet run.

How they stack. Each line points down to a crate that the one above it depends on. The node is generic over the replica factory, so no adapter appears under it: the application chooses the adapter and hands its factory to the node.

```text
                        application
          (adds its own routes and extensions)
                |                                  |
                v                                  v
       moirai-netstack-start          +----------------------+----------------------+---------------------+
       (the launcher)                 | moirai-netstack-crdt | moirai-netstack-     | interpreter adapter |
      |        |        |             |  (Moirai replicas)   |  testkit (toy)       |  (planned)          |
      |        |        |             +----------------------+----------------------+---------------------+
      v        v        v                       |       |                |                      |
   moirai-  moirai-  moirai-                    v       v                |                      |
   netstack netstack netstack             moirai-crdt  moirai-protocol   |                      |
    -http    -node  -transport                                           |                      |
      |        |        |                                                |                      |
      +--------+--------+------------------------------------------------+----------------------+
                                    v
   ===========================================================================================
   moirai-netstack  (core: ReplicaPort, ReplicaFactory, Extension, wire v1)

   +-------------------------+
   | moirai-netstack-router  | . . . . . . . . . . . . . . . . . . nodes dial it at run time
   | (Zenoh only, no moirai  | . . . . . . . . . . . . . . . . . . through Zenoh
   |  crate)                 |
   +-------------------------+
```

Arrows and lines read as "depends on". The launcher sits on `http`, `node` and `transport`; `http` sits on `node`, and `node` on `transport`. The router's dotted line is not a dependency: it is a run-time link, the transport dialling the router when a node is told only the router. The testkit also depends on the node and the transport, and the crdt adapter uses them in its tests; those lines are left out to keep the drawing readable.

Running the tests, one crate at a time:

- `cargo test -p moirai-netstack`
- `cargo test -p moirai-netstack-transport` (the Zenoh tests need the default feature; `cargo test -p moirai-netstack-transport --no-default-features` runs the TCP-only tests)
- `cargo test -p moirai-netstack-node`
- `cargo test -p moirai-netstack-http`
- `cargo test -p moirai-netstack-start`
- `cargo test -p moirai-netstack-router`
- `cargo test -p moirai-netstack-crdt`
- `cargo test -p moirai-netstack-testkit`


## The node's HTTP API: where it listens and whom it answers

Every route, request and response is described in [`docs/api/replica-openapi.yaml`](docs/api/replica-openapi.yaml) (OpenAPI 3.0; view it in https://editor.swagger.io or with `npx @redocly/cli preview-docs docs/api/replica-openapi.yaml`).

`model_node` (`moirai-interp/examples/model_node.rs`) serves its HTTP API on `HTTP_PORT`. Two variables bound who can reach it and what a browser page may do with it:

- `HTTP_BIND_ADDR`: the IP address the HTTP listener binds, for example `127.0.0.1` to answer this machine only. Unset or empty, it is `0.0.0.0`, every interface, which a container needs for its published port. An address that does not parse stops the node with an error naming the variable; it never falls back to another address. The replication listener (`LISTEN_PORT`) is not affected.
- `HTTP_ALLOWED_ORIGINS`: the browser origins the API answers, separated by commas. An entry is an exact origin (`https://app.example.test:8443`) or `scheme://host:*`, which admits that scheme and host with any port (`http://127.0.0.1:*`). Unset or empty, the list is the two browser editors' dev servers: `http://localhost:5173`, `http://localhost:5174`, `http://127.0.0.1:5173` and `http://127.0.0.1:5174`. A configured list replaces this default. The docker stack passes the host's variable to each replica (`docker/compose/replica.yml`).

The policy, applied before any request reaches the node:

- A request whose `Origin` is not on the list is refused with 403 unless it only reads, and no answer to it carries an `Access-Control-*` header, so a page on that origin can neither write nor read what the node answers.
- A `POST` whose body is not declared `Content-Type: application/json`, or that carries a body and declares no type, is refused with 415, whatever its origin. A bodyless `POST` with no type (`curl -X POST .../api/pause-all`) is accepted.
- An allowed origin is answered with `Access-Control-Allow-Origin` set to that origin, never `*`.

Trust assumption: a request with no `Origin` header comes from a local process (curl, a Node client, a test harness) and is served as one, reads and writes alike. The API authenticates no one: whoever can open a TCP connection to the port and sends no `Origin` acts as the node. With the default bind that includes every host that can reach the port, which is what `HTTP_BIND_ADDR` is for.

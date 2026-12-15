# Moirai fuzzer: seeded distributed-system simulator

This crate generates seeded, stochastic executions of a replication protocol.

> Note: It is a property-testing/simulation driver, not a coverage-guided byte-input or general-purpose network fuzzer. Its main oracle checks agreement on a user-supplied query after final convergence.

## Algorithm

Initialize `n` replicas (indexed from 0 to `n`) and a seeded random-number generator. All replicas begin online. Unless a reachability matrix is supplied, the network is fully connected. Repeat until `u` updates have been issued:

1. Select one replica `r` uniformly at random. Advance only `r`'s online/offline state: an online replica disconnects with probability `p_disconnect`, and an offline replica reconnects with probability `p_reconnect`.
2. If `r` is online, perform one complete anti-entropy pull from each eligible online peer, in ascending replica-index order. Each returned batch of missed event messages is received synchronously, including empty batches.
3. If an Ω commitment oracle is used, an offline `r` chooses itself as leader; an online `r` chooses the lowest-index reachable online replica, including itself.
4. Generate an enabled command using the data type's generator, then `send` and deliver it locally to `r`.
5. If `r` is online, the new message is received by eligible online peers in ascending replica-index order.

Optionally, perform a final merge in which every replica pulls pending events from every other replica, regardless of online status or configured reachability. Then, evaluate the same query at each replica. A user-supplied comparison function checks whether results agree.

### Execution-model limitations

- Generators are expected to produce enabled commands. Deliberately invalid commands and rejections are not part of the workload.
- There is no coverage feedback or systematic schedule exploration. A passing set of seeds is not a proof of correctness.
- There is no explicit packet duplication, corruption, random message reordering, or configurable message-delay queue. Churn and the communication mask create "causal lag", but online communication itself is immediate and ordered.
- A selected online replica pulls from all eligible peers before each command. This catch-up policy and fixed peer order favor particular causal histories; they are not an unbiased enumeration of possible concurrent executions.
- Churn probabilities are conditional on selection of that replica, not on global simulation steps or elapsed time. Unselected replicas retain their online/offline state. No physical network or client think time is simulated.
- Final merge overrides churn and the communication mask. Successful convergence therefore demonstrates reconciliation in quiescient periods.

## Metrics

### Time

The fuzzer measures the following time metrics:

- **Response Time (RT):** The time spent in `send()`, `receive()`, and `receive_batch()`. This includes preparing an update and verifying it is valid (which can require a query against the state). A received update may not be delivered in that call, or may trigger the delivery of many updates.
- **Effect Time (ET):** The time spent in `effect()` for each delivered update.
- **Query Time (QT):** The time spent evaluating the configured query.

Times use `Duration` internally and integer nanoseconds in JSON (`*_ns`). The terminal selects a readable unit independently.

### Space

- **Log Size (LS):** Inclusive allocation footprint in bytes of the root log and each observed nested log. Samples are taken after selected `effect()` calls and their following `stabilize()` calls. Commitment logs show the child log and the bytes the commitment wrapper adds beyond it.
- **Replica Size (RS):** Size in bytes of the replica ID, log, and TCSB. The observation variables are excluded.

### Other

- **Stability Progress (SP):** Keep track of a replica's stability progresses (how many stabilizations during the execution, how frequently they occur).
- **Commitment Progress (CP):** Keep track of a replica's commitment progresses (how many commitments during the execution, how frequently they occur). Only when a commitment oracle is used.

## Derived Metrics

- Inter-Replica Concurrency Ratio (ICR)
- Average concurrency per update over the whole execution
- Average number of events between stability progress points (per replica, including the initial frontier)
- Stability progress count (per replica)
- Average effect time (per replica and across all replicas)
- P99 effect time (per replica)
- Total time spent in effect() (per replica, with exhaustive sampling)
- Effect time throughput is the number of delivered events divided by their total `effect()` time in seconds. It is reported per replica with exhaustive effect sampling and a positive total duration.
- Average response time (per replica and across all replicas)
- P99 response time (per replica)
- Total time spent in send(), receive(), and receive_batch() (per replica, with exhaustive sampling)
- Average response time per delivered event is the total duration of `send`, `receive`, and `receive_batch` divided by the number of events actually delivered by the replica. Response throughput is the reciprocal in delivered events per second of measured response time. Every timed call contributes its full duration, including empty batches. A call that delivers several events contributes one duration and all of its deliveries. Both metrics use exhaustive response sampling.
- Average query time (per replica)
- P99 query time (per replica)
- Replica-size snapshot timeline per communication call
- Inclusive log-size snapshot timelines per effect counter, with stability progress marked
- Final log size (per replica), with tree structure of the nested logs.
- Sampled peak replica size, including the final snapshot
- Sampled peak root-log size, including the final snapshot and retaining the corresponding nested footprint tree

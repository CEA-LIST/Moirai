# Wire v1 fixtures

`frames.jsonl`, `refused.jsonl` and `deflated_log.json` were captured from the network crate wire v1 was first written for: in-process nodes over its recording transport (`EWFlagSetLog<String>`, replicas alice to gina) wrote, for each frame, `serde_json::to_string` of its `TransportMessage`, the text `write_frame` puts on the wire. Hello, Ack, Goodbye and Chunk were built as the transports build them. The same capture checked that the original crate decodes every line on its transports' path and re-encodes it to the same bytes, and that it refuses every line of `refused.jsonl`.

`unknown.jsonl` is written by hand: frames of a type wire v1 does not name, which the original crate refused and wire v1 passes through whole.

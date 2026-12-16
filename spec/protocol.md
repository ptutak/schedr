# protocol

## messages

- `protocol/messages/size` [built] (D58): `[grpc] max_message_size` (64 MiB; 4 MiB to 1 GiB) limits worker messages; the master announces it in `Registered`.
- `protocol/messages/oversized-result` [built] (D61): DAG loading refuses task output limits that can't fit a message; an oversized result fails unretried as `output_too_large` before journalling.
- `protocol/messages/parse-upload` [built] (D62): `UploadParseResult` streams a header and one message per file, a file too large uploaded as `ParseResultTooLarge`.
- `protocol/messages/invalid-dag-id` [built] (D558): A worker's trigger message whose DAG ID isn't valid is handled as one naming an unknown DAG: an event is acknowledged and not stored, the trigger goes on.

## connection

- `protocol/connection/heartbeat-ack` [built] (D258): The master answers each `Heartbeat` with `HeartbeatAck` as it arrives, not behind its lock, never while paused nor on a replaced stream.
- `protocol/connection/sequences` [built] (D460): Every message on a stream is numbered and names the latest of the other side's; an assignment a worker's message names as handled without a `Started` is taken back at once (`assignment_expired`, no retry); no start deadline.
- `protocol/connection/numbered-connections` [built] (D525): `Register` carries which connection of its process it is; within an incarnation a higher number replaces the old stream, a lower or equal one is refused; order: lease epoch, incarnation, connection, sequence.

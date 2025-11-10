# Matrix Chat Application

A Matrix chat application in Rust with gRPC.

## Prerequisites

- Rust 1.82+ (tested on)
- protobuf compiler: `brew install protobuf` (macOS) or `sudo apt install protobuf-compiler` (Linux)

## Build

```bash
cargo build --release
```

## Run

**Server:**
```bash
cargo run --bin matrix-server
```

**Client:**
```bash
cargo run --bin matrix-client -- http://127.0.0.1:50051 <name> <topic>
```

## Commands

**Server** (press `i` to enter command mode):
- `/list [topic]` - Show clients
- `/global <msg>` - Broadcast to all
- `/topic <topic> <msg>` - Send to topic
- `/private <id> <msg>` - Private message
- `/quit` - Exit

**Client** (press `i` to type):
- `<message>` - Send to topic
- `/reply <msg>` - Reply to Morpheus
- `/quit` - Exit

## Testing

```bash
cargo test --workspace
```

## Logs

- Server: `matrix-server.log`
- Client: `matrix-client.log`


## Demo

![demo](./demo.gif)
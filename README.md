# Distributed Key-Value Store

https://youtu.be/6Y5WjU_lnSg?si=1ZUGGatSU2MkLShk

A scalable, fault-tolerant distributed key-value storage system built in Java. Developed as part of COMP4901A (Distributed Systems) at HKUST, taught by visiting professor Arno Jacobsen (University of Toronto).

**Team:** David Zheglov, Fardeen Ashraf, Chi Him Zheng

> **Note:** This repository is a clean recreation of the original private course repositories (4 separate milestone repos under the `ds-uot` GitHub organization). The original repos cannot be shared publicly due to course policy. The commit history here faithfully preserves the progression of work with original author attribution in each commit message (e.g., `[Milestone 2] ... [by Fardeen Ashraf]`).

---

## Project Overview

The system evolved across 4 milestones from a single-server key-value store into a fully distributed, replicated, and fault-tolerant system with consistent hashing, virtual nodes, and pub/sub notifications.

### Milestone 1 — Single-Server KV Store
- Client-server architecture with TCP socket communication
- KVClient CLI with `connect`, `put`, `get`, `disconnect`, `logLevel`, `help` commands
- Persistent storage using SQLite
- In-memory caching with LRU, FIFO, and LFU eviction strategies
- Custom message serialization protocol
- SQL injection protection via parameterized queries

### Milestone 2 — Distributed Storage with Consistent Hashing
- External Configuration Service (ECS) to manage the cluster
- Consistent hashing using MD5 for key distribution across servers
- Dynamic node addition and removal with automatic data rebalancing
- Server-to-server data transfer protocol
- Write-lock mechanism during data migration
- Client-side metadata caching with automatic redirection (`SERVER_NOT_RESPONSIBLE` handling)

### Milestone 3 — Replication and Fault Tolerance
- Coordinator-replica architecture (each key replicated to 2 successor nodes)
- Automatic replica registration and connection management via metadata
- Eventual consistency model with on-demand UPDATE pulls from coordinators
- Unified port protocol using `REGISTER <identity>` handshake to differentiate connection types (client, transfer, replica)
- Failure detection via runtime hooks with automatic cluster reconfiguration
- ZooKeeper integration groundwork (ephemeral nodes for server registration)

### Milestone 4 — Subscriptions, Virtual Nodes, and ZooKeeper
- Pub/sub notifications: clients can `subscribe`/`unsubscribe` to key updates
- Server-to-server gossip protocol for broadcasting key-value update notifications
- Virtual nodes for load balancing (each physical server can own multiple hash ranges)
- Full Apache ZooKeeper integration for failure detection (ephemeral nodes, tombstone mechanism for distinguishing graceful shutdown from crashes)

---

## How to Run (Milestone 4 — Final Version)

### Prerequisites
- Java 8+ (JDK)
- Apache Ant
- Apache ZooKeeper (optional, for failure detection features)

### Build

```bash
# Clone the repository
git clone <repo-url>
cd distributed-kv-store

# Build all JARs (client, server, ECS)
ant build-jar
```

This produces three JAR files:
- `m3-client.jar` — KVClient
- `m3-server.jar` — KVServer
- `m3-ecs.jar` — ECS (External Configuration Service)

### Running on a Single Machine

**Step 1: Start the ECS**

```bash
java -jar m3-ecs.jar -p <ecs_port>
```

Example:
```bash
java -jar m3-ecs.jar -p 40000
```

**Step 2: Start KVServer(s)**

Each server needs a port, cache size, cache strategy, ECS address, and optionally the number of virtual nodes:

```bash
java -jar m3-server.jar -p <port> -c <cache_size> -s <strategy> -b <ecs_host>:<ecs_port> [-v <vnodes>]
```

Example — start 3 servers on localhost:
```bash
java -jar m3-server.jar -p 50000 -c 10 -s FIFO -b 127.0.0.1:40000 -v 2
java -jar m3-server.jar -p 50001 -c 10 -s LRU -b 127.0.0.1:40000 -v 2
java -jar m3-server.jar -p 50002 -c 10 -s LFU -b 127.0.0.1:40000 -v 2
```

**Step 3: Start a KVClient**

```bash
java -jar m3-client.jar
```

Then in the client CLI:
```
connect 127.0.0.1 50000
put mykey myvalue
get mykey
subscribe mykey
disconnect
quit
```

### Testing on Multiple Machines (Same Network)

**Step 1:** Start the ECS on one machine:
```bash
java -jar m3-ecs.jar -p 40000
```

**Step 2:** On each machine that will run a server, start a KVServer pointing to the ECS machine's IP:
```bash
java -jar m3-server.jar -p 50000 -c 10 -s FIFO -b <ecs_machine_ip>:40000 -v 2
```

**Step 3:** From any machine on the network, start a client and connect to any server:
```bash
java -jar m3-client.jar
> connect <server_machine_ip> 50000
> put hello world
> get hello
```

The client automatically handles redirection if a key belongs to a different server.

### Running Tests

```bash
ant test
```

### Client Commands Reference

| Command | Description |
|---------|-------------|
| `connect <host> <port>` | Connect to a KVServer |
| `disconnect` | Disconnect from current server |
| `put <key> <value>` | Store a key-value pair |
| `put <key> null` | Delete a key-value pair |
| `get <key>` | Retrieve value for a key |
| `subscribe <key>` | Subscribe to updates for a key |
| `unsubscribe <key>` | Unsubscribe from key updates |
| `keyrange` | Get the current key range metadata (write) |
| `keyrange_read` | Get the current key range metadata (read) |
| `logLevel <level>` | Set log level |
| `help` | Show available commands |
| `quit` | Exit the client |

---

## Architecture

```
┌─────────┐     ┌─────────┐     ┌─────────┐
│ KVClient│     │ KVClient│     │ KVClient│
└────┬────┘     └────┬────┘     └────┬────┘
     │               │               │
     └───────┬───────┴───────┬───────┘
             │               │
        ┌────▼────┐     ┌────▼────┐     ┌──────────┐
        │KVServer │◄───►│KVServer │◄───►│ KVServer │
        │ (coord) │     │(replica)│     │ (replica)│
        └────┬────┘     └────┬────┘     └────┬─────┘
             │               │               │
             └───────┬───────┴───────┬───────┘
                     │               │
                ┌────▼────┐    ┌─────▼─────┐
                │   ECS   │    │ ZooKeeper │
                └─────────┘    └───────────┘
```

---

## Technologies
- **Java 8** — Core language
- **SQLite** — Persistent storage per server node
- **Apache Ant** — Build system
- **Apache ZooKeeper** — Distributed coordination and failure detection
- **Log4j** — Logging
- **JUnit** — Testing
- **MD5 Consistent Hashing** — Key distribution

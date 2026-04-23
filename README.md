# RAFTSketch Cluster

Distributed real-time drawing board backed by a mini-RAFT cluster.

## What This Project Includes

- Frontend canvas app served on port 8080
- Gateway service (WebSocket + leader-aware routing) on port 3000
- Three RAFT replica nodes on ports 4001, 4002, 4003
- Docker Compose orchestration for full local setup

## Architecture

- Browser clients connect to gateway over WebSocket
- Gateway forwards strokes to current RAFT leader
- Leader replicates stroke log entries to followers
- Entries commit on majority acknowledgment
- Gateway buffers incoming strokes during failover and flushes after leader recovery

## Prerequisites

- Docker installed
- Docker Compose plugin installed

Check versions:

```bash
docker --version
docker compose version
```

## Run The Project

From the project root:

```bash
docker compose up --build
```

Open the app:

- http://localhost:8080

## Useful Endpoints

- Gateway health: http://localhost:3000/health
- Replica status:
  - http://localhost:4001/status
  - http://localhost:4002/status
  - http://localhost:4003/status

## Quick Demo Flow

1. Start the stack with Docker Compose.
2. Open two browser tabs at http://localhost:8080.
3. Draw in one tab and confirm real-time sync in the other.
4. Identify leader via replica /status endpoints.
5. Stop the leader container and verify a new leader is elected.
6. Continue drawing and confirm the app remains usable.
7. Start the stopped replica and verify it rejoins.

## Stop And Clean Up

Stop containers:

```bash
docker compose down
```

Stop and remove containers, networks, and images created for this compose file:

```bash
docker compose down --rmi local
```

## Notes

- Replica services are configured with health checks on /status.
- Replica services use nodemon for development reload behavior.
- Gateway polls replica status and updates leader routing automatically.

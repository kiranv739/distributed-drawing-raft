# Distributed Real-Time Drawing Board with Mini-RAFT

## Week 1 Output

### 1) System Architecture Diagram (ASCII)

```
                         +-------------------+
                         |  Browser Clients  |
                         |   Tab A / Tab B   |
                         +---------+---------+
                                   |
                               WebSocket
                                   |
                          +--------v--------+
                          |     Gateway     |
                          | Express + ws    |
                          | Leader Routing  |
                          +----+-------+----+
                               |       |
                          HTTP /stroke |
                               |       |
           ---------------------------------------------------
           |                     raft-network                |
           ---------------------------------------------------
             |                     |                     |
       +-----v------+        +-----v------+        +-----v------+
       |  replica1  |<------>|  replica2  |<------>|  replica3  |
       | Mini-RAFT  |  RPC   | Mini-RAFT  |  RPC   | Mini-RAFT  |
       | :4001      |        | :4002      |        | :4003      |
       +------------+        +------------+        +------------+

RPC endpoints between replicas:
- /request-vote
- /append-entries
- /heartbeat
- /sync-log
```

### 2) RAFT State Machine Transition Table

| From State | Trigger | To State | Action |
|---|---|---|---|
| follower | election timeout (500-800ms) | candidate | increment term, self-vote, request votes |
| follower | heartbeat/appendEntries with term >= currentTerm | follower | accept leader, reset timer |
| follower | request-vote with higher term | follower | update term, may grant vote |
| candidate | receives majority votes | leader | start heartbeat interval (150ms) |
| candidate | receives heartbeat/appendEntries term >= currentTerm | follower | step down, reset timer |
| candidate | split vote/no majority | follower | reset random timeout, retry election loop |
| leader | sees higher term in any RPC response/request | follower | step down, clear heartbeat timer |
| leader | local stroke received | leader | append log, replicate, commit on majority |

### 3) API Spec Table

| Endpoint | Method | Request Body | Response Body | Who calls it |
|---|---|---|---|---|
| /request-vote | POST | { term, candidateId, lastLogIndex, lastLogTerm } | { term, voteGranted } | candidate replica -> peer replicas |
| /append-entries | POST | { term, leaderId, prevLogIndex, prevLogTerm, entries, leaderCommit } | { success, term, logLength? } | leader replica -> followers |
| /heartbeat | POST | { term, leaderId } | { success, term } | leader replica -> followers |
| /sync-log | POST | mode A: { fromIndex } mode B: { term, leaderId, fromIndex, entries, leaderCommit } | mode A: { entries, term, logLength } mode B: { success, term, appended, logLength } | leader/follower catch-up |
| /stroke | POST | { stroke: { x0, y0, x1, y1, color, width, ... } } | { success, stroke } or { success: false, leaderId } | gateway -> current leader |
| /status | GET | none | { nodeId, state, currentTerm, commitIndex, logLength, leaderId } | gateway polling + operator checks |

### 4) Failure Scenarios (at least 6)

1. Leader crashes mid-replication before majority acknowledgement.
2. Two candidates tie in the same term (split vote).
3. Follower restarts with stale/incomplete log and fails prevLog consistency check.
4. Gateway sends to old leader after failover and receives redirect or timeout.
5. A previously partitioned old leader rejoins with stale term.
6. One replica goes down while two remain healthy (quorum still available).
7. Rapid successive failovers while clients keep drawing.
8. Replica hot-reloads via nodemon while cluster continues serving strokes.

### 5) Docker Compose Draft

Draft was created first as a 5-service topology and then finalized with:
- shared raft-network bridge
- replica bind mounts for nodemon reload
- replica restart: on-failure
- healthchecks on each replica /status endpoint
- gateway wired to all replica URLs via REPLICA_URLS

Reference: docker-compose.yml in project root.

## Week 2 Output

Implemented components:
- replica index.js with full mini-RAFT:
  - leader election, split vote retry, stale term rejection
  - heartbeats every 150ms
  - append entries consistency checks
  - log replication and majority commit
  - catch-up sync via /sync-log
  - full timestamped observability logs
- gateway index.js:
  - WebSocket server for clients
  - leader discovery via /status polling
  - leader-aware stroke forwarding with retry
  - failover-safe in-memory stroke buffering queue
  - in-order queue flush after new leader election
- frontend index.html:
  - full-page canvas with white drawing board
  - color picker + brush slider
  - connection status indicator
  - websocket reconnect loop every 2s
  - local draw + remote render
- Docker and package files for gateway/replicas/frontend

## Week 3 Output

### Graceful Reload (nodemon + bind mount)
- Each replica service mounts local folder to /app.
- Compose command runs nodemon index.js.
- File edit under replica1/ triggers hot reload without full stack restart.

### Stroke Buffering During Failover
- Gateway queues every incoming stroke in memory.
- On /stroke failure, queue remains intact.
- Gateway starts 200ms leader recovery polling.
- Once leader discovered, queue flushes in original order.

### Healthchecks + Restart Policy
- All replicas configured with:
  - restart: on-failure
  - healthcheck via curl -f http://localhost:PORT/status

### Demo Test Checklist (Execution Checklist)

1. Start all containers with docker compose up --build.
2. Open two tabs at http://localhost:8080.
3. Draw in tab A and verify tab B receives strokes.
4. Query replica statuses and identify leader from state field.
5. Stop leader container and observe election logs.
6. Continue drawing during failover and verify no WebSocket disconnect.
7. Restart stopped replica and verify rejoin + sync-log activity.
8. Edit replica1/index.js and observe nodemon reload.
9. Keep drawing while reload happens.
10. Restart replicas one by one and confirm continuity.
11. Trigger rapid failovers and verify order-consistent drawing.
12. Recover all services and verify stable leader re-election.

## Submission C Demo Script (8-10 minutes)

1. Run docker compose up --build and narrate service startup.
2. Open two browser tabs on the drawing board.
3. Draw in tab 1 and show real-time stroke replication in tab 2.
4. Show current leader using /status on ports 4001/4002/4003.
5. Run docker stop replicaX where X is current leader.
6. Show logs proving new election and new leader in under 1 second.
7. Draw again while old leader is down; show no client disconnect.
8. Run docker start replicaX.
9. Show /sync-log related lines proving catch-up behavior.
10. Modify a replica file and show nodemon auto-reload.
11. Continue drawing during reload to demonstrate liveness.
12. Stop two replicas rapidly, explain no-quorum phase, then bring them back and show recovery.

## Notes on Non-Functional Requirements

- Consistency: Gateway serializes stroke forwarding from queue and replicas commit only on majority.
- Availability: With 2/3 replicas alive, majority exists and cluster keeps accepting strokes.
- Scalability: Majority is computed dynamically from peers.length + 1 in replica code.
- Observability: All key transitions and replication actions are timestamped in logs.

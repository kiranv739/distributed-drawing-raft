const axios = require("axios");
const express = require("express");

const app = express();
app.use(express.json({ limit: "1mb" }));

const nodeId = process.env.REPLICA_ID || "replica";
const port = Number(process.env.PORT || 4001);
const peers = (process.env.PEERS || "")
    .split(",")
    .map((peer) => peer.trim())
    .filter(Boolean)
    .filter((peer) => !peer.endsWith(`:${port}`));

const HEARTBEAT_INTERVAL_MS = 150;
const ELECTION_TIMEOUT_MIN_MS = 500;
const ELECTION_TIMEOUT_MAX_MS = 800;

let state = "follower";
let currentTerm = 0;
let votedFor = null;
let logEntries = [];
let commitIndex = -1;
let leaderId = null;

let electionTimer = null;
let heartbeatTimer = null;
let electionInProgress = false;

function logEvent(message) {
    console.log(`[${new Date().toISOString()}] [${nodeId}] ${message}`);
}

function clusterSize() {
    return peers.length + 1;
}

function majorityThreshold() {
    return Math.floor(clusterSize() / 2) + 1;
}

function randomElectionTimeoutMs() {
    const span = ELECTION_TIMEOUT_MAX_MS - ELECTION_TIMEOUT_MIN_MS + 1;
    return ELECTION_TIMEOUT_MIN_MS + Math.floor(Math.random() * span);
}

function clearElectionTimer() {
    if (electionTimer) {
        clearTimeout(electionTimer);
        electionTimer = null;
    }
}

function clearHeartbeatTimer() {
    if (heartbeatTimer) {
        clearInterval(heartbeatTimer);
        heartbeatTimer = null;
    }
}

function transitionToState(nextState, reason) {
    if (state !== nextState) {
        logEvent(`state transition ${state} -> ${nextState}${reason ? ` (${reason})` : ""}`);
        state = nextState;
    }

    if (state !== "leader") {
        clearHeartbeatTimer();
    }

    if (state === "leader") {
        clearElectionTimer();
    }
}

function getLastLogMeta() {
    const lastEntry = logEntries[logEntries.length - 1];
    return {
        lastLogIndex: lastEntry ? lastEntry.index : -1,
        lastLogTerm: lastEntry ? lastEntry.term : 0
    };
}

function observeHigherTerm(term, source) {
    if (typeof term !== "number" || term <= currentTerm) {
        return false;
    }

    currentTerm = term;
    votedFor = null;
    leaderId = null;
    transitionToState("follower", `higher term seen from ${source}`);
    resetElectionTimer();
    return true;
}

function resetElectionTimer() {
    clearElectionTimer();

    if (state === "leader") {
        return;
    }

    const timeoutMs = randomElectionTimeoutMs();
    electionTimer = setTimeout(() => {
        startElection("election timeout").catch((error) => {
            logEvent(`Election timer error: ${error.message}`);
        });
    }, timeoutMs);
}

function commitThrough(index) {
    const boundedTarget = Math.min(index, logEntries.length - 1);
    if (boundedTarget <= commitIndex) {
        return;
    }

    for (let i = commitIndex + 1; i <= boundedTarget; i += 1) {
        logEvent(`committed entry ${i}`);
    }

    commitIndex = boundedTarget;
}

function appendEntries(entries) {
    if (!Array.isArray(entries) || entries.length === 0) {
        return { success: true };
    }

    let firstUnmatched = 0;

    while (firstUnmatched < entries.length) {
        const incoming = entries[firstUnmatched];

        if (incoming.index < logEntries.length) {
            if (logEntries[incoming.index].term !== incoming.term) {
                logEntries = logEntries.slice(0, incoming.index);
                break;
            }
        } else if (incoming.index > logEntries.length) {
            return { success: false, reason: "gap" };
        } else {
            break;
        }

        firstUnmatched += 1;
    }

    for (let i = firstUnmatched; i < entries.length; i += 1) {
        const incoming = entries[i];
        const normalized = {
            index: logEntries.length,
            term: incoming.term,
            stroke: incoming.stroke
        };
        logEntries.push(normalized);
        logEvent(`appended entry ${normalized.index} (term ${normalized.term})`);
    }

    return { success: true };
}

async function postToPeer(peerUrl, path, payload, timeoutMs = 350) {
    try {
        const response = await axios.post(`${peerUrl}${path}`, payload, {
            timeout: timeoutMs
        });
        return response.data;
    } catch (error) {
        return null;
    }
}

async function broadcastHeartbeat() {
    if (state !== "leader") {
        return;
    }

    const termAtSend = currentTerm;

    await Promise.allSettled(
        peers.map(async (peerUrl) => {
            const data = await postToPeer(
                peerUrl,
                "/heartbeat",
                {
                    term: termAtSend,
                    leaderId: nodeId
                },
                250
            );

            if (data && typeof data.term === "number" && data.term > currentTerm) {
                observeHigherTerm(data.term, `heartbeat response from ${peerUrl}`);
            }
        })
    );
}

async function sendCommitIndexToFollowers() {
    if (state !== "leader") {
        return;
    }

    const prevLogIndex = logEntries.length - 1;
    const prevLogTerm = prevLogIndex >= 0 ? logEntries[prevLogIndex].term : 0;

    await Promise.allSettled(
        peers.map(async (peerUrl) => {
            const data = await postToPeer(
                peerUrl,
                "/append-entries",
                {
                    term: currentTerm,
                    leaderId: nodeId,
                    prevLogIndex,
                    prevLogTerm,
                    entries: [],
                    leaderCommit: commitIndex
                },
                300
            );

            if (data && typeof data.term === "number" && data.term > currentTerm) {
                observeHigherTerm(data.term, `commit propagation response from ${peerUrl}`);
            }
        })
    );
}

async function syncFollower(peerUrl, fromIndex) {
    if (state !== "leader") {
        return false;
    }

    const safeFromIndex = Math.max(0, Math.min(fromIndex, logEntries.length));
    const entriesToSend = logEntries.slice(safeFromIndex);

    logEvent(`syncing log from index ${safeFromIndex}, sending ${entriesToSend.length} entries`);

    const data = await postToPeer(
        peerUrl,
        "/sync-log",
        {
            term: currentTerm,
            leaderId: nodeId,
            fromIndex: safeFromIndex,
            entries: entriesToSend,
            leaderCommit: commitIndex
        },
        700
    );

    if (data && typeof data.term === "number" && data.term > currentTerm) {
        observeHigherTerm(data.term, `sync-log response from ${peerUrl}`);
        return false;
    }

    return Boolean(data && data.success !== false);
}

async function replicateEntryToPeer(peerUrl, entry) {
    for (let attempt = 0; attempt < 2; attempt += 1) {
        if (state !== "leader") {
            return false;
        }

        const prevLogIndex = entry.index - 1;
        const prevLogTerm = prevLogIndex >= 0 ? logEntries[prevLogIndex].term : 0;

        const data = await postToPeer(
            peerUrl,
            "/append-entries",
            {
                term: currentTerm,
                leaderId: nodeId,
                prevLogIndex,
                prevLogTerm,
                entries: [entry],
                leaderCommit: commitIndex
            },
            700
        );

        if (!data) {
            return false;
        }

        if (typeof data.term === "number" && data.term > currentTerm) {
            observeHigherTerm(data.term, `append-entries response from ${peerUrl}`);
            return false;
        }

        if (data.success) {
            return true;
        }

        if (attempt === 0 && typeof data.logLength === "number") {
            await syncFollower(peerUrl, data.logLength);
            continue;
        }

        return false;
    }

    return false;
}

async function startElection(trigger) {
    if (electionInProgress || state === "leader") {
        return;
    }

    electionInProgress = true;

    try {
        transitionToState("candidate", trigger);

        currentTerm += 1;
        const electionTerm = currentTerm;
        votedFor = nodeId;
        leaderId = null;

        resetElectionTimer();

        logEvent(`starting election for term ${electionTerm}`);

        let votes = 1;
        const { lastLogIndex, lastLogTerm } = getLastLogMeta();

        await Promise.allSettled(
            peers.map(async (peerUrl) => {
                const data = await postToPeer(
                    peerUrl,
                    "/request-vote",
                    {
                        term: electionTerm,
                        candidateId: nodeId,
                        lastLogIndex,
                        lastLogTerm
                    },
                    350
                );

                if (!data) {
                    return;
                }

                if (typeof data.term === "number" && data.term > currentTerm) {
                    observeHigherTerm(data.term, `vote response from ${peerUrl}`);
                    return;
                }

                if (state !== "candidate" || currentTerm !== electionTerm) {
                    return;
                }

                if (data.voteGranted) {
                    votes += 1;
                    logEvent(`vote received from ${peerUrl} in term ${electionTerm} (${votes}/${clusterSize()})`);
                }
            })
        );

        if (state !== "candidate" || currentTerm !== electionTerm) {
            return;
        }

        if (votes >= majorityThreshold()) {
            becomeLeader();
            return;
        }

        logEvent(`election result term ${electionTerm}: split vote (${votes}/${clusterSize()})`);
        transitionToState("follower", "split vote");
        votedFor = null;
        resetElectionTimer();
    } finally {
        electionInProgress = false;
    }
}

function becomeLeader() {
    if (state !== "candidate") {
        return;
    }

    transitionToState("leader", "won majority");
    leaderId = nodeId;
    logEvent(`became LEADER for term ${currentTerm}`);

    clearHeartbeatTimer();
    heartbeatTimer = setInterval(() => {
        broadcastHeartbeat().catch((error) => {
            logEvent(`heartbeat broadcast error: ${error.message}`);
        });
    }, HEARTBEAT_INTERVAL_MS);

    broadcastHeartbeat().catch((error) => {
        logEvent(`initial heartbeat error: ${error.message}`);
    });
}

app.post("/request-vote", (req, res) => {
    try {
        const {
            term,
            candidateId,
            lastLogIndex = -1,
            lastLogTerm = 0
        } = req.body || {};

        if (typeof term !== "number" || !candidateId) {
            return res.status(400).json({
                term: currentTerm,
                voteGranted: false
            });
        }

        if (term < currentTerm) {
            return res.json({
                term: currentTerm,
                voteGranted: false
            });
        }

        if (term > currentTerm) {
            currentTerm = term;
            votedFor = null;
            leaderId = null;
            transitionToState("follower", "higher term in vote request");
        }

        const { lastLogIndex: localLastIndex, lastLogTerm: localLastTerm } = getLastLogMeta();

        const candidateUpToDate =
            lastLogTerm > localLastTerm ||
            (lastLogTerm === localLastTerm && lastLogIndex >= localLastIndex);

        const canVote = votedFor === null || votedFor === candidateId;

        if (canVote && candidateUpToDate) {
            votedFor = candidateId;
            resetElectionTimer();
            logEvent(`voted for ${candidateId} in term ${term}`);
            return res.json({
                term: currentTerm,
                voteGranted: true
            });
        }

        return res.json({
            term: currentTerm,
            voteGranted: false
        });
    } catch (error) {
        logEvent(`request-vote handler error: ${error.message}`);
        return res.status(500).json({ term: currentTerm, voteGranted: false });
    }
});

app.post("/append-entries", (req, res) => {
    try {
        const {
            term,
            leaderId: incomingLeaderId,
            prevLogIndex = -1,
            prevLogTerm = 0,
            entries = [],
            leaderCommit = -1
        } = req.body || {};

        if (typeof term !== "number") {
            return res.status(400).json({ success: false, term: currentTerm });
        }

        if (term < currentTerm) {
            return res.json({ success: false, term: currentTerm });
        }

        if (term > currentTerm) {
            currentTerm = term;
            votedFor = null;
            leaderId = null;
            transitionToState("follower", "higher term in append-entries");
        }

        if (state !== "follower") {
            transitionToState("follower", "append-entries accepted");
        }

        leaderId = incomingLeaderId || leaderId;
        resetElectionTimer();

        if (prevLogIndex >= 0) {
            if (prevLogIndex >= logEntries.length) {
                return res.json({
                    success: false,
                    term: currentTerm,
                    logLength: logEntries.length
                });
            }

            if (logEntries[prevLogIndex].term !== prevLogTerm) {
                return res.json({
                    success: false,
                    term: currentTerm,
                    logLength: logEntries.length
                });
            }
        }

        const appendResult = appendEntries(entries);
        if (!appendResult.success) {
            return res.json({
                success: false,
                term: currentTerm,
                logLength: logEntries.length
            });
        }

        if (typeof leaderCommit === "number" && leaderCommit > commitIndex) {
            commitThrough(leaderCommit);
        }

        return res.json({ success: true, term: currentTerm });
    } catch (error) {
        logEvent(`append-entries handler error: ${error.message}`);
        return res.status(500).json({ success: false, term: currentTerm });
    }
});

app.post("/heartbeat", (req, res) => {
    try {
        const { term, leaderId: incomingLeaderId } = req.body || {};

        if (typeof term !== "number") {
            return res.status(400).json({ success: false, term: currentTerm });
        }

        if (term < currentTerm) {
            return res.json({ success: false, term: currentTerm });
        }

        if (term > currentTerm) {
            currentTerm = term;
            votedFor = null;
            leaderId = null;
            transitionToState("follower", "higher term in heartbeat");
        }

        if (state !== "follower") {
            transitionToState("follower", "heartbeat accepted");
        }

        leaderId = incomingLeaderId || leaderId;
        resetElectionTimer();
        logEvent(`received heartbeat from ${leaderId}, term ${term}`);

        return res.json({ success: true, term: currentTerm });
    } catch (error) {
        logEvent(`heartbeat handler error: ${error.message}`);
        return res.status(500).json({ success: false, term: currentTerm });
    }
});

app.post("/sync-log", (req, res) => {
    try {
        const {
            fromIndex = 0,
            entries,
            term,
            leaderId: incomingLeaderId,
            leaderCommit = -1
        } = req.body || {};

        if (typeof term === "number") {
            if (term < currentTerm) {
                return res.json({ success: false, term: currentTerm });
            }

            if (term > currentTerm) {
                currentTerm = term;
                votedFor = null;
                leaderId = null;
                transitionToState("follower", "higher term in sync-log");
            }

            if (state !== "follower") {
                transitionToState("follower", "sync-log accepted");
            }

            leaderId = incomingLeaderId || leaderId;
            resetElectionTimer();
        }

        const safeFromIndex = Math.max(0, Number(fromIndex) || 0);

        if (Array.isArray(entries)) {
            let appended = 0;

            for (const incoming of entries) {
                if (!incoming || typeof incoming.term !== "number") {
                    continue;
                }

                const incomingIndex = Number.isInteger(incoming.index)
                    ? incoming.index
                    : logEntries.length;

                if (incomingIndex < logEntries.length) {
                    if (logEntries[incomingIndex].term !== incoming.term) {
                        logEntries = logEntries.slice(0, incomingIndex);
                    } else {
                        continue;
                    }
                }

                const normalized = {
                    index: logEntries.length,
                    term: incoming.term,
                    stroke: incoming.stroke
                };

                logEntries.push(normalized);
                appended += 1;
                logEvent(`appended entry ${normalized.index} (term ${normalized.term})`);
            }

            if (typeof leaderCommit === "number" && leaderCommit > commitIndex) {
                commitThrough(leaderCommit);
            }

            logEvent(`syncing log from index ${safeFromIndex}, sending ${appended} entries`);

            return res.json({
                success: true,
                term: currentTerm,
                appended,
                logLength: logEntries.length
            });
        }

        const entriesToSend = logEntries.slice(safeFromIndex);
        logEvent(`syncing log from index ${safeFromIndex}, sending ${entriesToSend.length} entries`);

        return res.json({
            success: true,
            term: currentTerm,
            entries: entriesToSend,
            logLength: logEntries.length
        });
    } catch (error) {
        logEvent(`sync-log handler error: ${error.message}`);
        return res.status(500).json({ success: false, term: currentTerm });
    }
});

app.post("/stroke", async (req, res) => {
    try {
        const { stroke } = req.body || {};

        if (state !== "leader") {
            return res.json({ success: false, leaderId });
        }

        if (!stroke || typeof stroke !== "object") {
            return res.status(400).json({ success: false, leaderId, error: "invalid_stroke" });
        }

        const entry = {
            index: logEntries.length,
            term: currentTerm,
            stroke
        };

        logEntries.push(entry);
        logEvent(`appended entry ${entry.index} (term ${entry.term})`);

        let acknowledgements = 1;

        const replicationResults = await Promise.allSettled(
            peers.map((peerUrl) => replicateEntryToPeer(peerUrl, entry))
        );

        for (const result of replicationResults) {
            if (result.status === "fulfilled" && result.value) {
                acknowledgements += 1;
            }
        }

        if (state !== "leader") {
            return res.json({ success: false, leaderId });
        }

        if (acknowledgements >= majorityThreshold()) {
            commitThrough(entry.index);
            await sendCommitIndexToFollowers();
            return res.json({ success: true, stroke });
        }

        return res.status(503).json({ success: false, leaderId, reason: "no_quorum" });
    } catch (error) {
        logEvent(`stroke handler error: ${error.message}`);
        return res.status(500).json({ success: false, leaderId, error: "internal_error" });
    }
});

app.get("/status", (_req, res) => {
    res.json({
        nodeId,
        state,
        currentTerm,
        commitIndex,
        logLength: logEntries.length,
        leaderId
    });
});

process.on("unhandledRejection", (error) => {
    logEvent(`Unhandled rejection: ${error && error.message ? error.message : String(error)}`);
});

process.on("uncaughtException", (error) => {
    logEvent(`Uncaught exception: ${error && error.message ? error.message : String(error)}`);
});

app.listen(port, () => {
    logEvent(`Replica listening on port ${port}; peers=${JSON.stringify(peers)}`);
    resetElectionTimer();
});

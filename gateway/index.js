const axios = require("axios");
const express = require("express");
const http = require("http");
const { WebSocketServer, WebSocket } = require("ws");

const app = express();
app.use(express.json({ limit: "1mb" }));

const port = 3000;
const replicaUrls = (process.env.REPLICA_URLS || "")
    .split(",")
    .map((url) => url.trim())
    .filter(Boolean);

const wsClients = new Set();
const statusByUrl = new Map();
const nodeIdToUrl = new Map();
const strokeQueue = [];

let currentLeader = null;
let queueProcessorRunning = false;
let failoverPollTimer = null;

function logEvent(message) {
    console.log(`[${new Date().toISOString()}] [gateway] ${message}`);
}

function resolveLeaderUrl(leaderId) {
    if (!leaderId) {
        return null;
    }
    return nodeIdToUrl.get(leaderId) || null;
}

async function getReplicaStatus(url, timeoutMs = 350) {
    try {
        const response = await axios.get(`${url}/status`, { timeout: timeoutMs });
        return response.data;
    } catch (error) {
        return null;
    }
}

async function pollReplicaStatuses(timeoutMs = 350) {
    const statusList = await Promise.all(
        replicaUrls.map(async (url) => {
            const status = await getReplicaStatus(url, timeoutMs);
            return { url, status };
        })
    );

    let discoveredLeader = null;
    for (const item of statusList) {
        if (!item.status) {
            continue;
        }

        statusByUrl.set(item.url, item.status);
        if (item.status.nodeId) {
            nodeIdToUrl.set(item.status.nodeId, item.url);
        }

        if (item.status.state === "leader") {
            discoveredLeader = item.url;
        }
    }

    if (discoveredLeader && currentLeader !== discoveredLeader) {
        currentLeader = discoveredLeader;
        logEvent(`Leader discovered: ${currentLeader}`);
    }

    return discoveredLeader;
}

function startFailoverPolling() {
    if (failoverPollTimer) {
        return;
    }

    failoverPollTimer = setInterval(() => {
        pollReplicaStatuses(250)
            .then((leader) => {
                if (leader) {
                    logEvent(`Failover recovered. New leader: ${leader}`);
                    clearInterval(failoverPollTimer);
                    failoverPollTimer = null;
                    processStrokeQueue().catch((error) => {
                        logEvent(`Queue processing failed after recovery: ${error.message}`);
                    });
                }
            })
            .catch((error) => {
                logEvent(`Failover poll error: ${error.message}`);
            });
    }, 200);
}

async function ensureLeader() {
    if (currentLeader) {
        return true;
    }

    const leader = await pollReplicaStatuses(250);
    if (leader) {
        currentLeader = leader;
        return true;
    }

    startFailoverPolling();
    return false;
}

function broadcastStroke(stroke) {
    const payload = JSON.stringify({ type: "stroke", stroke });

    for (const client of wsClients) {
        if (client.readyState === WebSocket.OPEN) {
            try {
                client.send(payload);
            } catch (error) {
                logEvent(`Failed to send stroke to a client: ${error.message}`);
            }
        }
    }
}

async function forwardStrokeOnce(leaderUrl, stroke) {
    try {
        const response = await axios.post(
            `${leaderUrl}/stroke`,
            { stroke },
            { timeout: 900 }
        );

        const data = response.data || {};

        if (data.success) {
            return { success: true, stroke: data.stroke || stroke };
        }

        if (data.leaderId) {
            const redirectedUrl = resolveLeaderUrl(data.leaderId);
            if (redirectedUrl) {
                currentLeader = redirectedUrl;
            }
        }

        return { success: false };
    } catch (error) {
        return { success: false };
    }
}

async function forwardStrokeWithRetry(stroke) {
    const tried = new Set();

    for (let attempt = 0; attempt < 2; attempt += 1) {
        if (!currentLeader) {
            return { success: false };
        }

        const target = currentLeader;
        if (tried.has(target)) {
            return { success: false };
        }
        tried.add(target);

        const result = await forwardStrokeOnce(target, stroke);
        if (result.success) {
            return result;
        }

        if (!currentLeader || currentLeader === target) {
            return { success: false };
        }
    }

    return { success: false };
}

async function processStrokeQueue() {
    if (queueProcessorRunning) {
        return;
    }

    queueProcessorRunning = true;

    try {
        while (strokeQueue.length > 0) {
            const leaderReady = await ensureLeader();
            if (!leaderReady) {
                break;
            }

            const stroke = strokeQueue[0];
            const result = await forwardStrokeWithRetry(stroke);

            if (result.success) {
                strokeQueue.shift();
                broadcastStroke(result.stroke);
            } else {
                currentLeader = null;
                startFailoverPolling();
                break;
            }
        }
    } finally {
        queueProcessorRunning = false;

        if (strokeQueue.length > 0 && currentLeader) {
            setImmediate(() => {
                processStrokeQueue().catch((error) => {
                    logEvent(`Queue processing re-run failed: ${error.message}`);
                });
            });
        }
    }
}

function queueStroke(stroke) {
    strokeQueue.push(stroke);
    processStrokeQueue().catch((error) => {
        logEvent(`Queue processing failed: ${error.message}`);
    });
}

const server = http.createServer(app);
const wsServer = new WebSocketServer({ server });

wsServer.on("connection", (socket) => {
    wsClients.add(socket);
    logEvent(`Client connected. Total: ${wsClients.size}`);

    socket.on("message", (raw) => {
        try {
            const payload = JSON.parse(raw.toString());
            if (payload.type === "stroke" && payload.stroke) {
                queueStroke(payload.stroke);
            }
        } catch (error) {
            logEvent(`Invalid WS payload ignored: ${error.message}`);
        }
    });

    socket.on("close", () => {
        wsClients.delete(socket);
        logEvent(`Client disconnected. Total: ${wsClients.size}`);
    });

    socket.on("error", (error) => {
        wsClients.delete(socket);
        logEvent(`WebSocket error: ${error.message}`);
    });
});

app.get("/health", (_req, res) => {
    res.json({
        service: "gateway",
        replicas: replicaUrls.length,
        currentLeader,
        bufferedStrokes: strokeQueue.length,
        clients: wsClients.size
    });
});

setInterval(() => {
    pollReplicaStatuses(350).catch((error) => {
        logEvent(`Status polling error: ${error.message}`);
    });
}, 500);

pollReplicaStatuses(350).catch((error) => {
    logEvent(`Initial status polling error: ${error.message}`);
});

process.on("unhandledRejection", (error) => {
    logEvent(`Unhandled rejection: ${error && error.message ? error.message : String(error)}`);
});

process.on("uncaughtException", (error) => {
    logEvent(`Uncaught exception: ${error && error.message ? error.message : String(error)}`);
});

server.listen(port, () => {
    logEvent(`Gateway listening on port ${port}`);
});

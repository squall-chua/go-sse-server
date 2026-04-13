# PLAN: Scalable SSE Server (Go + Redis Pub/Sub)

> **Project Type:** BACKEND
> **Architecture:** Option B — In-Process Hub + Redis Pub/Sub (Multi-Node)
> **Language:** Go 1.22+
> **Status:** 🟡 PLANNING — Rev 2 (feedback incorporated)

---

## What Changed in Rev 2

| Feedback | Decision |
|----------|----------|
| Events from backend only | Publish API on a **separate internal port** (`:8081`), not exposed in production. Plus pre-shared API key middleware. |
| Client identity via auth | **JWT authentication** on `GET /events`. `sub` claim → `clientID`, `groups` claim → group membership. No UUID generation. |
| Auto-rebalance cluster | **Redis-coordinated drain + SSE reconnect directive**. Nodes heartbeat their load to Redis; overloaded nodes signal clients to reconnect elsewhere. |

---

## Overview

Build a production-grade **Server-Sent Events (SSE)** server in Go that supports three targeting modes:

| Mode | Description |
|------|-------------|
| **Broadcast** | Deliver event to ALL connected clients |
| **Group** | Deliver event to a named subset of clients (e.g. `room:analytics`) |
| **Direct** | Deliver event to a single authenticated client by identity |

### Port Architecture (Security Model)

```
Internet / Load Balancer
        │
        ▼  :8080 (public)
  GET /events           ← SSE stream (JWT required)
  GET /healthz          ← Health check (public)

Internal network only
        │
        ▼  :8081 (internal / never exposed)
  POST /publish/broadcast
  POST /publish/group/{name}
  POST /publish/client/{id}
  GET  /metrics         ← Prometheus metrics
```

> 🔴 **The publish API is NEVER exposed to the internet.** Internal services call it directly or via a private network.

### Multi-Node Architecture with Rebalance

```
Internet / LB (least-connections)
     │
     ├──────────┬──────────┐
     ▼          ▼          ▼
  SSE Node A  SSE Node B  SSE Node C   ← public :8080
     │          │          │
     └──────────┴──────────┘
                │
          Redis Pub/Sub     ← cross-node event delivery
                │
          Redis HSET        ← node load heartbeats (for rebalancer)

  Internal Services
     │
     ├──────────┬──────────┐
     ▼          ▼          ▼
  Node A      Node B      Node C       ← internal :8081 (publish API)
```

---

## Success Criteria

- [ ] `GET /events` requires a valid JWT; `sub` claim becomes `clientID`, `groups` claim sets group membership
- [ ] Publish API only reachable on internal port `:8081`; protected by pre-shared API key middleware
- [ ] `POST /publish/broadcast` delivers to every connected client across all nodes
- [ ] `POST /publish/group/{name}` delivers to all clients in the named group
- [ ] `POST /publish/client/{id}` delivers to the specific authenticated client by `sub`
- [ ] When a node crashes, other nodes continue serving uninterrupted
- [ ] Nodes heartbeat their connection count to Redis every 10s
- [ ] When a node exceeds the rebalance threshold, it sends `event: reconnect` to a percentage of its clients
- [ ] On graceful shutdown (`SIGTERM`), node drains all clients with `event: reconnect` before exiting
- [ ] The `Broadcaster` interface is decoupled from Redis (memory stub for tests)
- [ ] All three targeting modes verified across two nodes in Docker Compose

---

## Tech Stack

| Concern | Choice | Rationale |
|---------|--------|-----------|
| **Language** | Go 1.22+ | Native goroutines, http.Flusher, excellent SSE stdlib |
| **HTTP Router** | `chi` v5 | Lightweight, middleware-friendly, no bloat |
| **Redis Client** | `go-redis/v9` | Context-aware, Pub/Sub + Hash/HSET support |
| **JWT** | `golang-jwt/jwt/v5` | Standard, actively maintained |
| **Config** | `kelseyhightower/envconfig` | Zero-boilerplate env binding |
| **Logging** | `log/slog` (stdlib) | Structured, no dependency |
| **Testing** | `testing` + `testify` | Table-driven, assert helpers |
| **Containerization** | Docker + Compose | Redis + 2 SSE nodes for dev/test |
| **Metrics** | Prometheus exposition format (manual) | No heavy dependency; `expvar` or manual gauge |

---

## File Structure

```
go-sse-server/
├── cmd/
│   └── server/
│       └── main.go                  # Entry point: wiring, dual-port server, shutdown
├── internal/
│   ├── auth/
│   │   ├── jwt.go                   # JWT parsing & claim extraction
│   │   └── jwt_test.go
│   ├── broker/
│   │   ├── broker.go                # Broadcaster interface + types
│   │   ├── memory.go                # In-memory broker (test stub)
│   │   └── redis.go                 # Redis Pub/Sub broker
│   ├── hub/
│   │   ├── hub.go                   # Hub: registry, fan-out, rebalance signal
│   │   ├── client.go                # Client struct: identity, groups, channels
│   │   └── hub_test.go
│   ├── rebalancer/
│   │   ├── rebalancer.go            # Load heartbeat + drain coordinator
│   │   └── rebalancer_test.go
│   ├── handler/
│   │   ├── sse.go                   # GET /events (public port)
│   │   ├── publish.go               # POST /publish/* (internal port)
│   │   └── health.go                # GET /healthz, GET /metrics
│   ├── middleware/
│   │   ├── jwt.go                   # JWT auth middleware (public router)
│   │   └── apikey.go                # Pre-shared API key middleware (internal router)
│   └── config/
│       └── config.go                # All env vars with defaults
├── docker-compose.yml               # Redis + 2 SSE nodes + nginx LB
├── Dockerfile                       # Multi-stage Go build
├── go.mod
├── go.sum
└── README.md
```

---

## Architecture Deep-Dive

### 1. JWT Authentication Flow

```
Client                      SSE Node
  │                            │
  │  GET /events               │
  │  Authorization: Bearer <JWT>
  │ ─────────────────────────► │
  │                            │  1. Validate signature (HMAC-SHA256 or RS256)
  │                            │  2. Check expiry
  │                            │  3. Extract sub  → clientID
  │                            │  4. Extract groups → []string
  │                            │  5. Register in Hub
  │  event: connected          │
  │  data: {"clientId":"alice"}│
  │ ◄───────────────────────── │
```

**JWT Claims used:**

```go
type SSEClaims struct {
    jwt.RegisteredClaims              // sub = clientID
    Groups []string `json:"groups"`   // group membership
}
```

The application server (upstream service) is responsible for issuing these JWTs. The SSE server only validates and extracts — it never issues tokens.

---

### 2. Publish API (Internal Only)

```
Internal Service
       │
       │  POST :8081/publish/broadcast
       │  X-API-Key: <shared-secret>
       │  {"event":"price_update","data":"{...}"}
       │ ──────────────────────────────────────►
                                               SSE Node
                                                  │
                                                  │  broker.Publish()
                                                  │ ──────────────────►
                                                                      Redis
                                                                        │
                                               (all nodes receive)      │
                                               ◄───────────────────────
```

**Security:** The internal port (`:8081`) is never mapped in production Kubernetes/Docker — only accessible within the pod network or private VPC.

---

### 3. Auto-Rebalance Mechanism

The rebalancer solves two problems: **cluster imbalance** (after scale-out) and **graceful drain** (before scale-in / node restart).

#### 3a. Load Heartbeat (every 10s)

Each node writes its connection count to Redis:

```
HSET sse:nodes {nodeID} {connectionCount}
EXPIRE sse:nodes 30s       ← TTL-based dead node cleanup
```

#### 3b. Imbalance Detection

Any node can act as coordinator. After each heartbeat, the node reads all peers:

```
HGETALL sse:nodes → {nodeA: 500, nodeB: 500, nodeC: 50}
```

**Rebalance trigger condition:**
```
max_connections > avg_connections * REBALANCE_THRESHOLD   (default: 1.5)
```

If the **current node** is overloaded, it initiates a drain of `DRAIN_PERCENT` (default: 20%) of its clients.

#### 3c. Client Drain (Reconnect Directive)

The overloaded node sends a special SSE event to a random 20% of its connected clients:

```
event: reconnect
data: {"after": 5000}     ← milliseconds to wait before reconnecting

id: ...
```

The client (browser `EventSource` or custom listener) receives this, waits the jitter duration, then reconnects. The load balancer routes them to a less-loaded node.

#### 3d. Graceful Shutdown Drain

On `SIGTERM`, the node:
1. De-registers from `sse:nodes` (Redis `HDEL`)
2. Sends `event: reconnect\ndata: {"after": 1000}` to **all** connected clients
3. Waits `DRAIN_WAIT` (default: 5s) for clients to disconnect
4. Calls `http.Server.Shutdown()` to drain remaining HTTP connections
5. Closes broker and exits

```
SIGTERM
  │
  ▼
rebalancer.DrainAll()     → send reconnect event to all clients
  │  (wait DRAIN_WAIT)
  ▼
httpServer.Shutdown(ctx)
  │
  ▼
broker.Close()
```

---

### 4. Broadcaster Interface

```go
// internal/broker/broker.go

type TargetMode int

const (
    Broadcast TargetMode = iota
    Group
    Direct
)

type Target struct {
    Mode     TargetMode
    GroupID  string   // Group mode
    ClientID string   // Direct mode
}

type Message struct {
    Target Target
    Event  string
    Data   string
}

type Broadcaster interface {
    Publish(ctx context.Context, msg Message) error
    Subscribe(ctx context.Context) (<-chan Message, error)
    Close() error
}
```

### 5. Redis Channel Convention

| Target Mode | Redis Channel |
|---|---|
| Broadcast | `sse:broadcast` |
| Group `foo` | `sse:group:foo` |
| Direct `alice` | `sse:client:alice` |
| Node heartbeats | `sse:nodes` (Redis Hash, not Pub/Sub) |

---

## Task Breakdown

### Phase 0: Scaffold & Foundation

#### Task 0.1 — Go Module Init
- **Agent:** `backend-specialist` · **Skill:** `bash-linux`
- **Priority:** P0 · **Dependencies:** none
- **INPUT:** Empty repo
- **OUTPUT:** `go.mod` (`github.com/squallchua/go-sse-server`), all deps installed
- **VERIFY:** `go mod tidy` exits 0; `go build ./...` succeeds

```bash
go mod init github.com/squallchua/go-sse-server
go get github.com/go-chi/chi/v5
go get github.com/redis/go-redis/v9
go get github.com/golang-jwt/jwt/v5
go get github.com/kelseyhightower/envconfig
go get github.com/stretchr/testify
```

#### Task 0.2 — Docker Compose (Dev Environment)
- **Agent:** `devops-engineer`
- **Priority:** P0 · **Dependencies:** none (parallel with 0.1)
- **INPUT:** none
- **OUTPUT:**
  - `docker-compose.yml`: Redis 7, 2 SSE node instances, nginx with least-conn LB
  - `Dockerfile`: multi-stage Go build, non-root user
- **VERIFY:** `docker compose up -d`; `docker compose ps` all healthy; nginx routes to both nodes

---

### Phase 1: Core Domain

#### Task 1.1 — Config
- **Agent:** `backend-specialist`
- **Priority:** P1 · **Dependencies:** 0.1
- **INPUT:** env vars
- **OUTPUT:** `internal/config/config.go`

| Variable | Default | Description |
|----------|---------|-------------|
| `PUBLIC_ADDR` | `:8080` | Public SSE + health port |
| `INTERNAL_ADDR` | `:8081` | Publish API + metrics port |
| `REDIS_URL` | `redis://localhost:6379` | Redis URL |
| `JWT_SECRET` | — | HMAC-SHA256 signing key (required) |
| `INTERNAL_API_KEY` | — | Pre-shared key for publish API (required) |
| `CLIENT_BUFFER_SIZE` | `256` | Per-client channel buffer |
| `SHUTDOWN_TIMEOUT` | `30s` | Hard shutdown deadline |
| `DRAIN_WAIT` | `5s` | Wait time after sending reconnect before shutdown |
| `REBALANCE_THRESHOLD` | `1.5` | Trigger rebalance when max > avg × threshold |
| `DRAIN_PERCENT` | `0.20` | Fraction of clients to drain per rebalance cycle |
| `HEARTBEAT_INTERVAL` | `10s` | How often node publishes load to Redis |
| `NODE_ID` | hostname | Unique node identifier |

- **VERIFY:** Unit test: defaults applied; required vars error on missing

#### Task 1.2 — JWT Auth
- **Agent:** `backend-specialist`
- **Priority:** P1 · **Dependencies:** 1.1
- **INPUT:** `golang-jwt/jwt/v5`, config `JWT_SECRET`
- **OUTPUT:** `internal/auth/jwt.go`
  - `ParseClaims(tokenString, secret) (*SSEClaims, error)`
  - `SSEClaims` struct: `RegisteredClaims` + `Groups []string`
- **VERIFY:** Unit tests: valid token → claims extracted; expired token → error; tampered token → error

#### Task 1.3 — Broadcaster Interface + Memory Broker
- **Agent:** `backend-specialist`
- **Priority:** P1 · **Dependencies:** 1.1
- **INPUT:** Architecture spec above
- **OUTPUT:**
  - `internal/broker/broker.go` — interface, types
  - `internal/broker/memory.go` — `MemoryBroker` (goroutine-safe, channel-based)
- **VERIFY:** Unit test: publish → subscriber receives within 100ms; multiple subscribers all receive

#### Task 1.4 — Redis Broker
- **Agent:** `backend-specialist`
- **Priority:** P1 · **Dependencies:** 1.3
- **INPUT:** `go-redis/v9`, channel convention
- **OUTPUT:** `internal/broker/redis.go` — `RedisBroker`
  - Publish: marshal → `PUBLISH sse:{mode}:{id}`
  - Subscribe: `PSUBSCRIBE sse:*`, unmarshal, forward to channel
- **VERIFY:** Integration test (`-tags integration`): round-trip for all 3 target modes

#### Task 1.5 — Client
- **Agent:** `backend-specialist`
- **Priority:** P1 · **Dependencies:** 1.3
- **INPUT:** Architecture spec
- **OUTPUT:** `internal/hub/client.go`
  - `Client` struct: `ID string`, `Groups []string`, `send chan []byte`, `done chan struct{}`
  - `NewClient(id string, groups []string, bufSize int) *Client`
  - `Write(payload []byte) bool` — non-blocking; false = dropped (log + metric)
  - `Close()`
- **VERIFY:** Unit tests: `Close()` closes done; `Write()` returns false on full buffer

#### Task 1.6 — Hub
- **Agent:** `backend-specialist`
- **Priority:** P1 · **Dependencies:** 1.5
- **INPUT:** `Client`, `Broadcaster`
- **OUTPUT:** `internal/hub/hub.go`
  - `Hub`: `clients sync.Map`, `groups sync.Map`, broker
  - `Register(c *Client)`, `Unregister(c *Client)`
  - `Run(ctx context.Context)` — broker subscription loop + dispatch
  - `dispatch(msg Message)` — fan-out by mode
  - `ConnectionCount() int` — for rebalancer
  - `DrainClients(percent float64, afterMs int)` — send reconnect event to N% of clients
  - `DrainAll(afterMs int)` — send reconnect event to all clients (shutdown)
- **VERIFY:** `hub_test.go` table-driven:
  1. Broadcast → all 3 clients receive
  2. Group → only 2/3 in group receive
  3. Direct → only 1 specific client receives
  4. DrainClients(0.5, 1000) → reconnect event sent to 50% (±1)

#### Task 1.7 — Rebalancer
- **Agent:** `backend-specialist`
- **Priority:** P1 · **Dependencies:** 1.6
- **INPUT:** Redis client, Hub, Config
- **OUTPUT:** `internal/rebalancer/rebalancer.go`
  - `Rebalancer.Start(ctx)` — ticker loop every `HEARTBEAT_INTERVAL`
    1. `HSET sse:nodes {nodeID} {count}` + refresh TTL
    2. `HGETALL sse:nodes` → compute avg/max
    3. If current node is max AND max > avg × threshold → `hub.DrainClients(DRAIN_PERCENT, jitter)`
  - `Rebalancer.DrainAll()` — called on `SIGTERM`: `HDEL sse:nodes {nodeID}`, then `hub.DrainAll(1000)`
- **VERIFY:** Unit test with mock hub + memory Redis: heartbeat writes count; drain triggered when threshold exceeded

---

### Phase 2: HTTP Layer

#### Task 2.1 — JWT Middleware
- **Agent:** `backend-specialist`
- **Priority:** P2 · **Dependencies:** 1.2
- **INPUT:** `auth.ParseClaims`, chi context
- **OUTPUT:** `internal/middleware/jwt.go`
  - Extracts `Authorization: Bearer <token>` header
  - Parses claims, stores in `context.Context`
  - Returns `401` on missing/invalid token
- **VERIFY:** Unit test: missing header → 401; valid token → claims in context; expired → 401

#### Task 2.2 — API Key Middleware
- **Agent:** `backend-specialist`
- **Priority:** P2 · **Dependencies:** 1.1
- **INPUT:** Config `INTERNAL_API_KEY`
- **OUTPUT:** `internal/middleware/apikey.go`
  - Checks `X-API-Key` header against config value (constant-time comparison)
  - Returns `401` on mismatch
- **VERIFY:** Unit test: wrong key → 401; correct key → passes through

#### Task 2.3 — SSE Handler (`GET /events`)
- **Agent:** `backend-specialist`
- **Priority:** P2 · **Dependencies:** 1.6, 2.1
- **INPUT:** Hub, JWT middleware (claims already in context)
- **OUTPUT:** `internal/handler/sse.go`
  - Extracts `clientID` from JWT `sub` claim (via context)
  - Extracts `groups` from JWT `groups` claim
  - Registers `Client` in Hub
  - Sets SSE headers (`Content-Type: text/event-stream`, `Cache-Control: no-cache`, `X-Accel-Buffering: no`)
  - Sends `event: connected\ndata: {"clientId":"alice"}\n\n`
  - Loop: read `client.send` → write SSE frame → flush
  - Defers `hub.Unregister()`
- **VERIFY:** `curl -N -H "Authorization: Bearer <token>" localhost:8080/events` → receives connected event; disconnect unregisters

#### Task 2.4 — Publish Handler (`POST /publish/*`)
- **Agent:** `backend-specialist`
- **Priority:** P2 · **Dependencies:** 1.6, 2.2
- **INPUT:** Broker, API key middleware, request body
- **OUTPUT:** `internal/handler/publish.go`
  - `POST /publish/broadcast`
  - `POST /publish/group/{name}`
  - `POST /publish/client/{id}`
  - Request body: `{"event":"price_update","data":"{...}"}`
  - Returns `202 Accepted` / `400` / `500`
- **VERIFY:** Unit test `httptest`: missing API key → 401; correct key + valid body → 202; broker called with correct Target

#### Task 2.5 — Health + Metrics Handler
- **Agent:** `backend-specialist`
- **Priority:** P2 · **Dependencies:** 1.6
- **INPUT:** Hub
- **OUTPUT:** `internal/handler/health.go`
  - `GET /healthz` → `200 OK` with `{"status":"ok","connections":<N>}`
  - `GET /metrics` → Prometheus text format: `sse_connections_total`, `sse_messages_published_total`
- **VERIFY:** `curl localhost:8080/healthz` → JSON with connection count

#### Task 2.6 — Dual-Port Router + Main Wiring
- **Agent:** `backend-specialist`
- **Priority:** P2 · **Dependencies:** All Phase 2 tasks
- **INPUT:** Chi routers, handlers, config
- **OUTPUT:** `cmd/server/main.go`
  - **Public router** (`:8080`): `GET /events` (JWT middleware), `GET /healthz`
  - **Internal router** (`:8081`): `POST /publish/*` (API key middleware), `GET /metrics`
  - Two `http.Server` instances started in goroutines
  - `SIGINT`/`SIGTERM` → `rebalancer.DrainAll()` → shutdown both servers → close broker
- **VERIFY:** `go build ./cmd/server` succeeds; `go vet ./...` clean; both ports respond correctly

---

### Phase 3: Testing & Documentation

#### Task 3.1 — Full Unit Test Suite
- **Agent:** `test-engineer` · **Skill:** `testing-patterns`
- **Priority:** P3 · **Dependencies:** Phase 1 + 2
- **OUTPUT:** Test coverage ≥ 80% on `hub`, `auth`, `handler`, `rebalancer` packages
- **VERIFY:** `go test ./...` → all pass

#### Task 3.2 — Integration Tests (Redis)
- **Agent:** `test-engineer`
- **Priority:** P3 · **Dependencies:** 1.4
- **OUTPUT:** `internal/broker/redis_test.go` (`-tags integration`)
- **VERIFY:** `REDIS_URL=redis://localhost:6379 go test -tags integration ./internal/broker/...`

#### Task 3.3 — README
- **Agent:** `documentation-writer`
- **Priority:** P3 · **Dependencies:** Everything above
- **OUTPUT:** `README.md` covering:
  - Updated architecture diagram (dual-port, rebalancer)
  - Quick-start (`docker compose up`)
  - JWT issuance guide (what claims are required)
  - Publish API reference (internal port, API key header)
  - JS `EventSource` example with reconnect event handler
  - Environment variables table
  - Horizontal scaling + rebalance tuning guide
- **VERIFY:** All examples are copy-pasteable; renders correctly on GitHub

---

## Dependency Graph

```
0.1 ──► 1.1 ──► 1.2 ──► 2.1 ──► 2.3 ──► 2.6
         │
         ├──► 1.3 ──► 1.4 ──► (3.2 integration)
         │       │
         │      1.5 ──► 1.6 ──► 1.7 ──► 2.6
         │                │
         │               2.3 ──► 2.6
         │               2.4 ──► 2.6
         │               2.5 ──► 2.6
         │
         └──► 2.2 ──► 2.4 ──► 2.6

0.2 ──────────────────────────────────────────► 2.6 (Docker)
```

**Parallel-safe:** `0.1` ‖ `0.2` · `1.3` ‖ `1.2` · `3.1` ‖ `3.2` ‖ `3.3`

---

## Risk Register

| Risk | Impact | Mitigation |
|------|--------|------------|
| JWT secret rotation | High | Support key rotation via `JWT_SECRET_SECONDARY`; overlap period |
| Redis unavailable | High | Memory broker fallback (single-node dev mode); `/healthz` degrades gracefully |
| Rebalancer storm (all nodes drain simultaneously) | High | Only the **max-loaded node** drains; jitter on reconnect `after` ms |
| Client chan full (slow consumer) | Medium | Non-blocking `Write()`; drop + slog warn + metric |
| SSE proxy buffering | Medium | `X-Accel-Buffering: no` + nginx config in README |
| Group fanout on large groups | Medium | Future: worker pool for group dispatch (designed as interface, easy to swap) |
| Internal API key leaked | Medium | Rotate via env var; kubernetes Secret; never log the key |

---

## Phase X: Verification Checklist

- [ ] `go build ./...` — zero errors
- [ ] `go vet ./...` — zero warnings
- [ ] `go test ./...` — all unit tests pass, coverage ≥ 80%
- [ ] `go test -tags integration ./...` — Redis integration tests pass
- [ ] `golangci-lint run` — no critical issues
- [ ] Missing JWT → `GET /events` returns `401`
- [ ] Valid JWT → SSE stream opens, `clientID` equals JWT `sub`
- [ ] Missing API key → `POST /publish/broadcast` returns `401`
- [ ] Broadcast verified across 2 Docker nodes (cross-node via Redis)
- [ ] Group targeting verified (client in group receives; non-member does not)
- [ ] Direct targeting verified
- [ ] Rebalance: force one node to 2× connections; confirm `event: reconnect` sent
- [ ] Graceful drain: `SIGTERM` → all clients receive `event: reconnect` before server exits
- [ ] `README.md` complete, examples copy-pasteable

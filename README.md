# Scalable SSE Server (Go + Redis Pub/Sub)

A production-grade Server-Sent Events (SSE) server built in Go. It supports cross-node message broadcasting, group targeting, and direct client delivery using Redis Pub/Sub.

## Features

- **Scalable**: Horizontally scalable using Redis Pub/Sub to sync events across multiple nodes.
- **Auto-Rebalancing**: Intelligent cluster rebalancing that drains overloaded nodes.
- **Secure**: Public SSE endpoint requires JWT authentication; internal publish API is separate and protected by API keys.
- **Targeting modes**:
  - **Broadcast**: Send to all connected clients.
  - **Group**: Send to a specific subset of clients (e.g., specific rooms/topics).
  - **Direct**: Send to a single client by their unique identity.

## Architecture

```text
Internet / Load Balancer
        │
        ▼  :8080 (public)
  GET /events           ← SSE stream (JWT required)
  GET /healthz          ← Health check

Internal network only
        │
        ▼  :8081 (internal)
  POST /publish/broadcast
  POST /publish/group/{name}
  POST /publish/client/{id}
```

## Quick Start

1. Start the cluster:

   ```bash
   docker compose up -d
   ```

2. Generate a JWT for testing. The `sub` claim is the client ID, and the `groups` array defines group membership.

3. Connect to the SSE stream:

   ```bash
   curl -N -H "Authorization: Bearer <YOUR_JWT>" http://localhost:8000/events
   ```

4. Publish an event (internally):

## 🚀 Client Example

A modern HTML/JavaScript client example is provided in `client/index.html`. It features:
- Real-time message feed.
- Automatic JSON payload parsing.
- Connection status tracking.
- Standard `Authorization: Bearer <JWT>` header support (via Fetch API).

To use it, simply open the file in your browser and provide a valid JWT token generated for your node.

5. Publish an event (internally):

```bash
curl -X POST -H "X-API-Key: internal-api-key-secret" \
    -d '{"event":"msg","data":"hello world"}' \
    http://localhost:8081/publish/broadcast
```

## 🏃 Running Locally

## Command-Line Flags

| Flag | Default | Description |
| :--- | :--- | :--- |
| `-public-addr` | `:8080` | Public service address |
| `-internal-addr` | `:8081` | Internal publish/metrics address |
| `-redis-url` | `redis://localhost:6379` | Redis connection URL |
| `-jwt-secret` | required | Secret for JWT validation |
| `-internal-api-key` | required | API Key for internal endpoints |
| `-rebalance-threshold` | `1.5` | Threshold for cluster rebalancing |
| `-node-id` | `hostname-id` | Unique node ID (auto-generated if empty) |

## License

MIT

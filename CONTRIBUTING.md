# Contributing

Thank you for your interest in contributing to `high-throughput-event-streamer`.

## Local Development Setup

### Prerequisites

- [Docker Desktop](https://www.docker.com/products/docker-desktop/) ≥ 4.x
- Node.js ≥ 20 (`nvm use 20`)
- npm ≥ 10

### 1. Start Infrastructure

Spin up Redis locally using Docker Compose:

```bash
docker compose up redis -d
```

### 2. Install Dependencies

```bash
npm install
```

### 3. Run the Ingestion API

```bash
npm run dev
```

The API starts on `http://localhost:3000`.

### 4. Run the Background Worker

In a separate terminal:

```bash
MOCK_DB=true npm run worker
```

The worker will block-read from Redis Streams and persist batches of events.

### 5. Send a Test Batch

```bash
curl -s -X POST http://localhost:3000/ingest \
  -H "Content-Type: application/json" \
  -d '{
    "events": [
      { "type": "page_view", "source": "web", "data": { "url": "/home" } },
      { "type": "click", "source": "web", "data": { "element": "btn-cta" } }
    ]
  }' | jq
```

### 6. Check Health

```bash
curl http://localhost:3000/health | jq
```

### 7. Full Stack with Docker Compose

```bash
docker compose up --build
```

This starts Redis, the API server, and two worker replicas.

---

## Testing

Type-checking:

```bash
npm run typecheck
```

Linting:

```bash
npm run lint
```

Manual load test using `autocannon` (install separately):

```bash
npx autocannon -c 50 -d 10 -m POST \
  -H "Content-Type: application/json" \
  -b '{"events":[{"type":"test","source":"bench","data":{}}]}' \
  http://localhost:3000/ingest
```

---

## PR Conventions

- **Branch naming**: `feat/<description>`, `fix/<description>`, `chore/<description>`
- **Commit style**: Conventional Commits — `feat: add X`, `fix: correct Y`, `docs: update Z`
- **Scope**: Keep PRs focused — one feature or fix per PR
- **Tests**: For new features, include at minimum a manual test command in the PR description
- **Environment variables**: Document any new env vars in `README.md` under the Configuration table

## Code Style

- TypeScript strict mode (`"strict": true`) is enforced
- No `any` types without a comment explaining why
- Prefer `async/await` over raw Promise chains
- Keep `src/streamer.ts` as a pure Redis abstraction (no business logic)
- Keep `src/worker.ts` as the batch processor — do not add HTTP concerns there

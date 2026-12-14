# AGENTS.md

## Working Contract
- Bias toward finishing authorized end-to-end work without pausing for confirmation on routine, reversible engineering choices.
- All local commands (Docker Compose, Postgres, Redis, Kafka, unit/integration tests, k6 load tests, linters) use disposable local fixtures with no production access. Run them, fix failures, and re-run affected checks without asking for approval at each step.
- Pause and ask ONLY if an external API key is missing, a destructive action outside the repo is required, or a spec conflict materially changes architecture.

## Engineering Standards
- TypeScript: strict mode enabled, zero `any`, Zod validation on all external inputs, structured JSON logging (pino), clean separation of transport/service/repository layers.
- Python: FastAPI + Pydantic v2 + strict type hints, async where I/O-bound, deterministic random seeds for ML/evals.
- No fake mocks in production paths: every core flow must run against real containerized infrastructure (`docker compose up`). Only external paid LLM APIs may have a toggleable mock/replay provider (`MOCK_LLM=true`) so local tests and k6 load tests run deterministically without burning API credits.
- Never fabricate benchmarks, latency numbers, or test results. Report only numbers produced by commands you actually executed, and include the exact command used.

## Context Pointers
- Read `DESIGN.md` when making service-boundary, queue, or schema decisions.
- Update `README.md` and `DESIGN.md` only after the relevant feature is verified by tests.

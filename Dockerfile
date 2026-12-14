FROM node:24-bookworm-slim AS base
WORKDIR /app
ENV NEXT_TELEMETRY_DISABLED=1 TURBO_TELEMETRY_DISABLED=1 CHECKPOINT_DISABLE=1
RUN apt-get update && apt-get install -y --no-install-recommends openssl ca-certificates && rm -rf /var/lib/apt/lists/*
FROM base AS build
COPY package*.json turbo.json ./
COPY apps/api/package.json apps/api/
COPY apps/web/package.json apps/web/
COPY apps/worker/package.json apps/worker/
COPY apps/api/prisma apps/api/prisma
RUN npm ci --no-audit --no-fund && npm run generate -w @flow/api
COPY apps/api apps/api
COPY apps/web apps/web
COPY apps/worker apps/worker
ARG NEXT_PUBLIC_API_URL=http://127.0.0.1:8090
ENV NEXT_PUBLIC_API_URL=$NEXT_PUBLIC_API_URL
RUN npm run typecheck && npm run lint && npm test && npm run build
FROM build AS pruned
RUN npm prune --omit=dev --no-audit --no-fund --workspace=@flow/api --workspace=@flow/worker
FROM base AS backend
ENV NODE_ENV=production
COPY --from=pruned /app/node_modules node_modules
COPY --from=build /app/apps/api/prisma apps/api/prisma
COPY --from=build /app/apps/api/dist apps/api/dist
COPY --from=build /app/apps/api/package.json apps/api/
COPY --from=build /app/apps/worker/package.json apps/worker/
COPY --from=build /app/apps/worker/dist apps/worker/dist
COPY --from=build /app/apps/worker/test/leases.mjs apps/worker/test/leases.mjs
USER node
CMD ["node","apps/api/dist/main.js"]
FROM base AS frontend
ENV NODE_ENV=production PORT=3000 HOSTNAME=0.0.0.0
COPY --from=build --chown=node:node /app/apps/web/.next/standalone ./
COPY --from=build --chown=node:node /app/apps/web/.next/static apps/web/.next/static
USER node
CMD ["node","apps/web/server.js"]

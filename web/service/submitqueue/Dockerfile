FROM node:22.20.0-bookworm-slim@sha256:b21fe589dfbe5cc39365d0544b9be3f1f33f55f3c86c87a76ff65a02f8f5848e AS node

FROM node AS build
WORKDIR /workspace/web
COPY web/package.json web/pnpm-lock.yaml web/pnpm-workspace.yaml ./
COPY web/api/package.json ./api/
COPY web/platform/package.json ./platform/
COPY web/submitqueue/package.json ./submitqueue/
COPY web/service/shared/package.json ./service/shared/
COPY web/service/submitqueue/package.json ./service/submitqueue/
RUN corepack enable
RUN --mount=type=cache,target=/pnpm-store pnpm --store-dir /pnpm-store --filter '@submitqueue/service-submitqueue-web...' install --frozen-lockfile
COPY web/ ./
ENV NEXT_TELEMETRY_DISABLED=1
RUN --network=none pnpm --dir service/submitqueue build

FROM node AS runtime
WORKDIR /app
COPY --from=build /workspace/web/service/submitqueue/.next/standalone/ ./
COPY --from=build /workspace/web/service/submitqueue/.next/static/ ./service/submitqueue/.next/static/
COPY --from=build /workspace/web/service/submitqueue/public/ ./service/submitqueue/public/
ENV HOSTNAME=0.0.0.0 NODE_ENV=production PORT=3000
USER node
CMD ["node", "service/submitqueue/server.js"]

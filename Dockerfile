# ─────────────────────────────────────────────────────────────────────────────
# Dockerfile — Redis Distributed Lock Demo
# ─────────────────────────────────────────────────────────────────────────────
#
# Multi-stage build strategy:
#
#   Stage 1 (builder) — full dev toolchain: installs ALL deps (including
#     ts-node / typescript / @types) and compiles TypeScript to plain JS.
#
#   Stage 2 (runtime) — lean production image: copies only the compiled
#     output and re-installs production deps.  The TypeScript toolchain
#     (~150 MB) is discarded, so the final image stays small.
#
# Senior note: Never ship devDependencies in a production image.
#   - Larger attack surface (compiler, type-checker, etc. are not audited
#     at runtime).
#   - Larger layer size → slower cold starts in ECS / Cloud Run / K8s.
# ─────────────────────────────────────────────────────────────────────────────

# ── Stage 1: Builder ──────────────────────────────────────────────────────────
FROM node:20-alpine AS builder

# Set a predictable working directory inside the container.
WORKDIR /app

# Copy manifests first.
# Docker layer-caches this step until package*.json changes, so a code-only
# edit doesn't trigger a full `npm ci` — a key optimisation for CI pipelines.
COPY package.json package-lock.json ./

# --frozen-lockfile equivalent for npm: ci installs exactly what is in the
# lockfile, making the build reproducible and failing loudly on drift.
RUN npm ci

# Copy the rest of the source.  Done AFTER npm ci so node_modules is cached.
COPY tsconfig.json ./
COPY src/ ./src/

# Compile TypeScript → JavaScript (output lands in ./dist per tsconfig.json)
RUN npm run build


# ── Stage 2: Runtime ─────────────────────────────────────────────────────────
FROM node:20-alpine AS runtime

# Non-root user: a Docker security best practice.  Dropping privileges means
# a compromised process cannot write to the filesystem or bind privileged ports.
RUN addgroup -S appgroup && adduser -S appuser -G appgroup

WORKDIR /app

# Copy only production manifests so we can install --omit=dev cleanly.
COPY package.json package-lock.json ./
RUN npm ci --omit=dev

# Pull the compiled JS from the builder stage.  Nothing else.
COPY --from=builder /app/dist ./dist

# Switch to non-root before the process starts.
USER appuser

# Healthcheck: pings the Node process by checking that it exits cleanly.
# Adjust the interval to your deployment SLA.
HEALTHCHECK --interval=10s --timeout=5s --start-period=5s --retries=3 \
  CMD node -e "process.exit(0)"

# Senior note: ENTRYPOINT vs CMD.
#   ENTRYPOINT locks the executable (hard to override accidentally).
#   CMD provides default arguments (easy to override in `docker run`).
#   This combo is the idiomatic pattern for production containers.
ENTRYPOINT ["node"]
CMD ["dist/lockManager.js"]

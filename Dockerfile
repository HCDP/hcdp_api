# ---- Stage 1: Build TS & C++ ----
FROM node:26-bookworm-slim AS builder

RUN apt-get update && apt-get install -y --no-install-recommends \
  g++ \
  && rm -rf /var/lib/apt/lists/*

WORKDIR /api

COPY package*.json ./
RUN npm ci

COPY tsconfig.json ./
COPY tiffextract ./tiffextract
COPY src ./src

RUN npm run build
RUN g++ ./tiffextract/driver.cpp -o dist/assets/tiffextract.out -fopenmp
RUN npm prune --omit=dev

# ---- Stage 2: Lean Runtime ----
FROM node:26-bookworm-slim

# libgomp1 provides the OpenMP runtime for tiffextract.out without shipping g++
RUN apt-get update && apt-get install -y --no-install-recommends \
  zip \
  uuid-runtime \
  libgomp1 \
  curl \
  python3-openstackclient \
  && rm -rf /var/lib/apt/lists/*

WORKDIR /api

COPY --from=builder /api/package*.json ./
COPY --from=builder /api/node_modules ./node_modules
COPY --from=builder /api/dist ./dist

EXPOSE 8080

ARG API_VERSION=unknown
ENV API_VERSION=$API_VERSION

WORKDIR /api/dist/app
CMD [ "node", "cluster.js" ]
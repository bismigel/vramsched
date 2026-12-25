# syntax=docker/dockerfile:1

FROM golang:1.27-alpine AS build
WORKDIR /src
COPY go.mod go.sum ./
RUN go mod download
COPY . .
RUN CGO_ENABLED=0 GOOS=linux go build -trimpath -ldflags="-s -w" -o /out/vramsched ./cmd/scheduler \
 && CGO_ENABLED=0 GOOS=linux go build -trimpath -ldflags="-s -w" -o /out/node-agent ./cmd/node-agent

FROM debian:bookworm-slim
RUN apt-get update \
 && apt-get install -y --no-install-recommends ca-certificates \
 && rm -rf /var/lib/apt/lists/*
COPY --from=build /out/vramsched /usr/local/bin/vramsched
COPY --from=build /out/node-agent /usr/local/bin/node-agent
# On GPU nodes, run with runtimeClassName: nvidia (or ROCm device mounts).
# The NVIDIA container runtime injects nvidia-smi into PATH automatically.
USER 65532:65532
EXPOSE 8080 8090
STOPSIGNAL SIGTERM
ENTRYPOINT ["/usr/local/bin/vramsched"]
CMD ["serve", "--config", "/etc/vramsched/config.yaml"]

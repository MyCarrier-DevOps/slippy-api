FROM harbor.mycarrier.tech/proxy-cache/golang:1.27.5 AS builder
# The build context is the repository root: this module builds against ../slippy.
# The pipeline's dockerfile_analyzer reads "COPY ../" as "the context is one level above
# this Dockerfile"; the builder resolves the path from the context root either way.
WORKDIR /src
COPY ../slippy/ ./slippy/
COPY ./slippy-migrator/go.mod ./slippy-migrator/go.sum ./slippy-migrator/
WORKDIR /src/slippy-migrator
RUN go mod download && go mod verify
COPY ./slippy-migrator/ ./
RUN CGO_ENABLED=0 GOOS=linux go build -trimpath -ldflags="-s -w" -o /slippy-migrator

FROM harbor.mycarrier.tech/proxy-cache/alpine:3.23.0
RUN apk add --no-cache ca-certificates \
 && adduser -D -u 65532 slippy
WORKDIR /app

COPY --from=builder /slippy-migrator /usr/local/bin/slippy-migrator

# Run as a non-root user (defense-in-depth; pair with a pod securityContext).
USER 65532

# Runs once as a k8s Job (ArgoCD/Helm PreSync hook), applies the schema, and exits.
ENTRYPOINT ["/usr/local/bin/slippy-migrator"]

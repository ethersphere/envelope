# Build: docker build -t envelope .
# go.mod replaces bee with ../bee, so the build clones bee next to the
# envelope. BEE_REF picks the bee commit or branch; pin a commit for releases.
FROM golang:1.27 AS build

ARG BEE_REPO=https://github.com/ethersphere/bee.git
ARG BEE_REF=cli-embedding-poc

WORKDIR /src
# Blobless rather than shallow: the Makefile reads bee's version from its
# latest tag, which a shallow clone doesn't have.
RUN git init -q bee \
    && git -C bee fetch -q --filter=blob:none --tags "$BEE_REPO" "$BEE_REF" \
    && git -C bee checkout -q FETCH_HEAD

WORKDIR /src/envelope
# enable modules caching in a separate layer
COPY go.mod go.sum ./
RUN go mod download
COPY . ./

RUN make binary

FROM debian:12.15-slim

ENV DEBIAN_FRONTEND=noninteractive

# Same user, uid and data directory as bee's image, so a volume from a bee
# container mounts unchanged.
RUN apt-get update && apt-get install -y --no-install-recommends \
    ca-certificates; \
    apt-get clean; \
    rm -rf /var/lib/apt/lists/*; \
    groupadd -r bee --gid 999; \
    useradd -r -g bee --uid 999 --no-log-init -m bee;

# make sure mounted volumes have correct permissions
RUN mkdir -p /home/bee/.bee && chown 999:999 /home/bee/.bee && chmod 700 /home/bee/.bee

COPY --from=build /src/envelope/dist/envelope /usr/local/bin/envelope

# The envelope API listens on all interfaces inside the container; bee's own
# API keeps its default, 127.0.0.1:1633, reachable only from inside.
ENV BEE_ENVELOPE_API_ADDR=:1733

EXPOSE 1733 1634
USER bee
WORKDIR /home/bee
VOLUME /home/bee/.bee

ENTRYPOINT ["envelope"]

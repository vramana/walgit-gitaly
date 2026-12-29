# walgit-gitaly: a Gitaly-compatible gRPC server whose repositories live in object storage.
#
#   docker build -t walgit-gitaly .
#   docker run --rm -p 8075:8075 \
#       -e AWS_ACCESS_KEY_ID -e AWS_SECRET_ACCESS_KEY \
#       -v ./walgit-gitaly.toml:/etc/walgit-gitaly/walgit-gitaly.toml:ro \
#       -v walgit-gitaly-cache:/var/cache/walgit-gitaly \
#       walgit-gitaly
#
# The bucket is the only durable state; /var/cache/walgit-gitaly (repository cache and scratch)
# can be wiped at any time. Requires the vendor/walgit submodule to be checked out.

# ---- 1. git ------------------------------------------------------------------------------
# Debian ships git 2.47. walgit-gitaly needs >= 2.49 for `git diff-pairs` (DiffBlobs) and
# >= 2.51 for `git last-modified` (fast ListLastCommitsForTree), so build a current release.
FROM docker.io/library/debian:trixie-slim AS git
ARG GIT_VERSION=2.56.1
RUN apt-get update && apt-get install -y --no-install-recommends \
        build-essential ca-certificates curl xz-utils \
        libcurl4-openssl-dev libexpat1-dev libpcre2-dev libssl-dev zlib1g-dev \
    && rm -rf /var/lib/apt/lists/*
WORKDIR /src
RUN curl -fsSL "https://mirrors.edge.kernel.org/pub/software/scm/git/git-${GIT_VERSION}.tar.xz" \
        | tar -xJ --strip-components=1
RUN make -j"$(nproc)" prefix=/usr/local USE_LIBPCRE2=1 NO_GETTEXT=1 NO_TCLTK=1 NO_PERL=1 NO_PYTHON=1 NO_RUST=1 \
        INSTALL_SYMLINKS=1 DESTDIR=/out install \
    && /out/usr/local/bin/git --version

# ---- 2. rust build -------------------------------------------------------------------------
FROM docker.io/library/rust:1.97-trixie AS build
RUN apt-get update && apt-get install -y --no-install-recommends protobuf-compiler libprotobuf-dev cmake clang \
    && rm -rf /var/lib/apt/lists/*
WORKDIR /src
COPY . .
RUN test -f vendor/walgit/Cargo.toml || { echo "vendor/walgit is empty: git submodule update --init" >&2; exit 1; }
RUN --mount=type=cache,target=/usr/local/cargo/registry \
    --mount=type=cache,target=/src/target \
    cargo build --release --locked -p walgit-gitaly \
    && install -D target/release/walgit-gitaly /out/walgit-gitaly

# ---- 3. runtime ------------------------------------------------------------------------------
FROM docker.io/library/debian:trixie-slim
RUN apt-get update && apt-get install -y --no-install-recommends \
        ca-certificates tini tar gzip bzip2 xz-utils zstd \
        libcurl4t64 libexpat1 libpcre2-8-0 zlib1g \
    && rm -rf /var/lib/apt/lists/*
COPY --from=git /out/usr/local /usr/local
COPY --from=build /out/walgit-gitaly /usr/local/bin/walgit-gitaly
RUN git --version \
    && useradd --uid 1000 --create-home --shell /bin/sh git \
    && mkdir -p /etc/walgit-gitaly /var/cache/walgit-gitaly/scratch \
    && chown -R git:git /var/cache/walgit-gitaly
COPY walgit-gitaly.example.toml /etc/walgit-gitaly/walgit-gitaly.toml
ENV WALGIT_GITALY_CONFIG=/etc/walgit-gitaly/walgit-gitaly.toml
USER git
WORKDIR /var/cache/walgit-gitaly
EXPOSE 8075
VOLUME ["/var/cache/walgit-gitaly"]
ENTRYPOINT ["tini", "--", "walgit-gitaly"]

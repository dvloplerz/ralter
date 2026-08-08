# Configuration
export UPSTREAM_API_KEY := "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"
export UPSTREAM_BASE_URL := "https://integrate.api.nvidia.com"
export LISTEN_ADDR := "127.0.0.1:8080"
export RPM_LIMIT := "28"

default: run

# Build the project
build:
    cargo build

# Build the project in release mode
build-release:
    cargo build --release

# Run the project
run:
    UPSTREAM_API_KEY={{UPSTREAM_API_KEY}}
    UPSTREAM_BASE_URL={{UPSTREAM_BASE_URL}}
    LISTEN_ADDR={{LISTEN_ADDR}}
    RPM_LIMIT={{RPM_LIMIT}}
    cargo run -r

# Run the Python version
startpy:
    UPSTREAM_API_KEY={{UPSTREAM_API_KEY}}
    UPSTREAM_BASE_URL={{UPSTREAM_BASE_URL}}
    LISTEN_ADDR={{LISTEN_ADDR}}
    RPM_LIMIT={{RPM_LIMIT}}
    uv run --directory python python limiter.py

# Run tests
test:
    cargo test

# Check for errors
check:
    cargo check

# Format the code
fmt:
    cargo fmt

# Run clippy
clippy:
    cargo clippy
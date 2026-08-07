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

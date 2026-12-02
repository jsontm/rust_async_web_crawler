# Rust Async Web Crawler
* Demonstrates the `async`/`await` built-in functionality of Rust.
* Demonstrates the use of the `Tokio` crate to write event-driven, non-blocking code.

## Usage

Run the crawler with default seed URLs (set `RUST_LOG` to adjust log verbosity):

```bash
cargo run -p crawler
RUST_LOG=crawler=trace cargo run -p crawler
```

Or pass custom seed URLs as arguments:

```bash
cargo run -p crawler -- https://www.rust-lang.org/ https://docs.rs/
```

Run the cooperative yielding demo (`toys`):

```bash
cargo run -p toys
```

Run the workspace test suite:

```bash
cargo test --workspace
```
# udp-engine (Rust engine for udp.py)

Optional fast engine. udp.py runs it automatically when a binary is found, otherwise it uses its Python code.

## Where the binary is
- Build here:   `cd UDP_Rust && cargo build --release` -> `UDP_Rust/target/release/udp-engine` (`.exe` on Windows)
- Or let udp.py do it: `python3 udp.py --bin compile` -> builds, copies the binary next to `udp.py` as `udp-engine-<os>-<arch>`, prints the path
- Or download:  `python3 udp.py --bin get` (GitHub release of the git remote) -> next to `udp.py` (`UDP_Rust/bin/` is also searched)
- Use another location: `--engine-path FILE` or env `UDP_MANIFEST_ENGINE` (the old `RSYS_UDP_ENGINE` still works)
- Check what udp.py picked: `python3 udp.py --help engine`

## After updating
Get or build the binary again after a change to the Rust code. udp.py refuses an engine that is too old for
`--save-path @discard` (receive and hash-check, write nothing; quote it in PowerShell: `"@discard"`).

## Tests
`cargo test` (vectors in `tests/golden*` are committed; regenerate with `python3 tests/gen_golden.py`).
Loopback test: `python3 tests/smoke.py ENGINE_BINARY`.

Contract and wire format: `UDP_ENGINE_SPEC.md`.

# GBFS Archiver

For any question about bikes, docks, stations or trends, use the `divvy-analysis` skill. It loads the production archive and explains the data's quirks.

This repository is public, and Divvy's terms for redistributing historical data are unresolved (`docs/divvy-profile.md`). Keep archive data and results derived from it out of commits, pull requests and published pages unless the user asks for them there. `data/` is ignored by git and is the place for local copies.

Checks for code changes:

```sh
cargo fmt --all --check
cargo clippy --locked --all-features --all-targets -- -D warnings
cargo test --locked --all-features
node --test deploy/cloudflare/worker.test.mjs
```

# Atlas development architecture

## Current Status and Scope
Phase 02A provisioned isolated project atlas-dev, separate from /home/ubuntu/druvex-atlas and the public Lakehouse.
Test runner (non-root UID 10001, read-only filesystem, tmpfs 256 MiB, no capabilities) -> PostgreSQL 16.4 (metadata volume) and RustFS (object volume), exclusively over atlas-dev_private internal Docker network.
No published host ports, shared live network, production mounts or reused credentials. Image digests pinned. Local development credentials in root-restricted /etc/atlas-dev/infra.env, excluded from repository. S3 HTTP is internal only; this is not a production encryption assertion.
Resource allocation: PostgreSQL 0.45 CPU/512 MiB, RustFS 0.45 CPU/896 MiB, ephemeral runner 0.60 CPU/1536 MiB; total configured maxima 1.50 CPU, 2944 MiB. 10 GiB disk budget is a manual operational threshold, not filesystem quota; image builds and caches not included in runtime CPU caps. No external public service or application API started.

Future code: src/atlas/metadata (02B), storage (02C), snapshots (02D), transactions (02E), query (02F), schema (02G), maintenance (02H), api (02I). Current connection adapters and tests are scaffold only. Live Iceberg/Polaris is independent. PostgreSQL atomic commit, immutable object files and query isolation contract defined in ATF-1.md.

# Runtime Environment Note

- **Target container spec**: `environment/Dockerfile` pins `python:3.11.11-slim` with optional `pytest==8.3.4` (`network_required = false`, zero external credentials).
- **Local verification host**: Executed natively on **Android Linux (`aarch64` / ARM64), `Python 3.14.10`** (stdlib only).
- **Docker status**: No `docker` daemon exists locally, so `Dockerfile` was **not** built on this host. All code uses Python 3.11+-compatible stdlib APIs only; run one container parity build/test pass in a Docker-capable CI host.

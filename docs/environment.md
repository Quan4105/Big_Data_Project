# Environment Baseline

Recorded before implementation on the project workstation:

| Tool | Observed value |
|---|---|
| Python | 3.11.9 |
| Java | Not installed yet |
| Docker CLI | 29.2.1 |
| Docker engine | CLI present, daemon not running when checked |
| Docker Compose | v5.1.0 |
| Node.js | v24.14.0 |
| npm | 11.9.0 |
| kubectl | v1.34.1 client |
| kind | Not installed |
| minikube | Not installed |
| Host architecture | macOS ARM64 |

The first execution target is the owner's computer. No cloud account or resource is required for the sample workflow. Oracle remains an optional future deployment target.

The batch runner uses PySpark 3.5.8. Its documented Java options are 8, 11, and 17; use Java 17 for this project. See [Spark's installation requirements](https://spark.apache.org/docs/3.5.8/api/python/getting_started/install.html).

## Before the first cloud command

1. Confirm the Oracle account and home region.
2. Confirm billing alerts or a zero-spend limit where available.
3. Record the tenancy/compartment identifiers in a local ignored `.env` file, never in Git.
4. Run a read-only identity check before provisioning anything.
5. Provision only the smallest approved resources and record their names.


## Windows workstation (reference machine, D-20)

Recorded 2026-11-29T23:02:35+07:00 (Plan 2 P0-T5) with PowerShell (`Get-CimInstance Win32_OperatingSystem`, `Win32_Processor`, `Win32_ComputerSystem`, `Get-PSDrive D`) and the version commands listed. Values are pasted from command output.

| Item | Command | Observed |
|---|---|---|
| OS | `Get-CimInstance Win32_OperatingSystem` | Microsoft Windows 10 Pro 10.0.19045 build 19045 64-bit |
| CPU | `Get-CimInstance Win32_Processor` | Intel(R) Core(TM) i5-9300H CPU @ 2.40GHz, cores=4, logical=8 |
| RAM | `Get-CimInstance Win32_ComputerSystem` | 15.9 GiB (17020092416 bytes) |
| Free disk D: | `Get-PSDrive D` | 21.1 GiB free (22690656256 bytes), 304.9 GiB used. Includes the two raw CSVs already in `data/raw/` (~14.7 GB). Below the Plan 2 P2 disk gate of 45 GB. |
| Python | `python --version` | Python 3.11.9 |
| Java (`java` on PATH, new shell) | `java -version` | openjdk version "17.0.21.1" 2026-11-17; OpenJDK Runtime Environment Temurin-17.0.21.1+2 (build 17.0.21.1+2); OpenJDK 64-Bit Server VM Temurin-17.0.21.1+2 (build 17.0.21.1+2, mixed mode, sharing) |
| JAVA_HOME (machine) | `[Environment]::GetEnvironmentVariable('JAVA_HOME','Machine')` | `C:\Program Files\Eclipse Adoptium\jdk-17.0.21.10002-hotspot\` (installed 2026-11-29 with `winget install EclipseAdoptium.Temurin.17.JDK`). An older JDK 11.0.2 is still installed at `C:\Program Files\Java\jdk-11.0.2`; shells opened before the install may still resolve `java` to it. |
| Node.js | `node --version` | not available (command not found) |
| npm | `npm --version` | not available (command not found) |
| Docker | `docker --version` | **Docker: not installed (2026-11-29)** — command not found; Docker Desktop version and memory limit are therefore not recorded yet |
| `.venv` / project Python deps | – | not created; PySpark not installed in the host interpreter |

Node.js/npm are needed for `web/` (`ui-build`, `ui-dev`) and Docker Desktop (WSL2 backend, memory limit ≥ 10 GB) for Plan 2 P1.

### Update 2026-11-30: Docker Desktop and Node.js installed

The table above is kept as the 2026-11-29 record. Values below are pasted from command output on 2026-11-30.

| Item | Command | Observed |
|---|---|---|
| WSL | `wsl --status`, `wsl -l -v` | Default Version: 2; distro `docker-desktop` Running, version 2 |
| Docker Desktop | `docker version` | Server: Docker Desktop 4.100.1 (247138); Engine 29.9.3 (API 1.56), linux/amd64; client 29.9.3 windows/amd64; containerd v2.4.2; runc 1.5.3 |
| Docker Compose | `docker compose version` | Docker Compose version v5.7.1 |
| Docker resources | `docker info --format "CPUs={{.NCPU}} Mem={{.MemTotal}}"` | CPUs=6 Mem=10431332352 (9.7 GiB), set by `C:\Users\Admin\.wslconfig` (`memory=10GB`, `processors=6`, `swap=4GB`). Before `.wslconfig`: CPUs=8 Mem=8247738368. |
| Docker disk image location | Docker Desktop `settings-store.json` `CustomWslDistroDir` | `D:\DockerData` (`disk\docker_data.vhdx`, `main\ext4.vhdx`) |
| Smoke test | `docker run --rm hello-world` | "Hello from Docker!" |
| Node.js | `node -v` | v26.13.1 (`winget install OpenJS.NodeJS.LTS`) |
| npm | `npm -v` | 11.20.0 |
| Free disk | `Get-PSDrive C,D` | C: 21.9 GiB free; D: 87.5 GiB free (Win32_LogicalDisk size 326.1 GiB). About 66 GiB was freed on D: between the two measurements; the cause was not identified (no change made by the implementer). D: is now above the P2 disk gate of 45 GB. |
| Task runner | `python scripts/tasks.py check` | all tools found; ports 9092/9042/8020/9870/8000 free; `CHECK OK` (log `evidence/logs/check-20261129T183349Z.log`) |

### Compose images (P1, recorded 2026-11-30 on Windows amd64)

| Service(s) | Image | Digest (`docker image inspect --format "{{index .RepoDigests 0}}"`) | Notes |
|---|---|---|---|
| `kafka`, `kafka-init` | `apache/kafka:3.7.0` | `sha256:41c20d65b0a2180b9deca056d47540771752e69fe9225d5748dd65a25a9675d7` | |
| `cassandra`, `cassandra-init` | `cassandra:4.1` | `sha256:f18f9030c121260759e4d3ccef9462c9ea4f8c53ee85e2164144eb5ee9d2814c` | server reports v4.1.12 |
| `namenode`, `datanode`, `hdfs-init` | `apache/hadoop:3.3.6` | `sha256:62a22627f35a1bbf29c721192c02fe311c93749cc43d51df01792b2ac40ff144` | amd64 only (`docker image inspect` arch=amd64), 2.64 GB; Apple silicon needs emulation (risk K3) - `PENDING-MAC` |
| `spark-runner` | `adaptive-rec/spark-runner:dev` (built from `deploy/spark/Dockerfile`, base `python:3.11-slim-bookworm`) | local build | 1.65 GB, amd64 |

Spark packages resolved from Maven Central into the `ivy-cache` volume (P3-T0 `python scripts/tasks.py lake-check`, 2026-11-30, `evidence/commands/lake-check.txt`), all working with PySpark 3.5.8 / Java 17:

| Package (`common/spark.py`) | Resolved jar(s) | Runtime check |
|---|---|---|
| `org.apache.iceberg:iceberg-spark-runtime-3.5_2.12:1.6.1` | `iceberg-spark-runtime-3.5_2.12-1.6.1.jar` | `IcebergBuild.fullVersion()` = Apache Iceberg 1.6.1 (commit 8e9d59d2); create/insert×2/select/`.snapshots`/`VERSION AS OF`/`.files` on `hdfs://namenode:8020/warehouse` |
| `com.datastax.spark:spark-cassandra-connector_2.12:3.5.1` | `spark-cassandra-connector_2.12-3.5.1.jar`, `spark-cassandra-connector-driver_2.12-3.5.1.jar`, `java-driver-core-shaded-4.18.1.jar` (+ mapper-runtime, query-builder 4.18.1) | read `ecommerce.product_stats` via `org.apache.spark.sql.cassandra` |
| `org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.8` | (P1-T7) | e2e-fixture stream |

Peak memory sampled by `docker stats` during `e2e-fixture` (`evidence/commands/docker-stats-e2e.txt`): spark-runner 1.45 GiB, Cassandra 1.40 GiB, Kafka 333 MiB, NameNode 288 MiB, DataNode 293 MiB (Docker limit 9.7 GiB).

### P3 additions (2026-11-30)

| Item | Value |
|---|---|
| pandas | `pandas==2.2.3` added to `pyproject.toml` for `applyInPandas` (P3-T4); image rebuilt; the container reports pandas 2.2.3, numpy 1.26.4, pyarrow 18.1.0, pyspark 3.5.8; image size 1,761,314,152 B |
| JVM | Debian OpenJDK 17.0.21.1+2 (deb12u1); Iceberg vectorized Parquet reads crashed it (`hs_err` dumps in `evidence/logs/`), so lake jobs set `spark.sql.iceberg.vectorization.enabled=false` |

### P3 Part B: Cassandra settings (2026-11-30, owner decision)

| Item | Value |
|---|---|
| Cassandra heap | `MAX_HEAP_SIZE` 1536M, `HEAP_NEWSIZE` 384M (was 1G / 256M; the 9.8M-row `recommendation_candidates` load timed out at 1G) |
| `write_request_timeout` | 10000 ms (was 2000 ms), set by an entrypoint `sed` on the image's stock `cassandra.yaml` in `docker-compose.yml` |
| Seed write settings | Spark connector `concurrent.writes=1`, `batch.grouping.key=partition`, `batch.size.rows=50`, `throughputMBPerSec=4`, `query.retry.count=10`, `coalesce(2)`, candidates in 20 chunks (5 attempts, 30 s sleep) |
| Cassandra peak memory | 1.53 GiB (small-table run), 1.99 GiB (candidate run) |

## Mac M4 16 GB (owner machine, secondary reproduction target)

pending owner — run the same commands (`sw_vers`, `sysctl -n hw.ncpu hw.memsize`, `df -h .`, `python3 --version`, `java -version`, `node --version`, `npm --version`, `docker version`, Docker Desktop memory limit) and paste the outputs here. The "Environment Baseline" table at the top of this file was recorded on macOS before implementation and has not been re-verified.

# Cluster Redis: In-Memory Key-Value Server Daemon & RESP Engine

> [!IMPORTANT]
> **Project Status: Active Development**  
> This project is currently under active development. Developers, researchers, and AI agents are invited to explore the codebase, test native builds, and contribute! See [Contribution Guidelines & Zero-Dependency Rule](#-contribution-guidelines--zero-dependency-rule) below.

**Author:** zk-mohammad <zk-mohammad@proton.me>  
**Organization:** [cluster-lang](https://github.com/cluster-lang)  
**License:** Cluster Community & Fair-Source License (CCFL v2.0 / Strict-Distribution)  

Cluster Redis is a high-performance in-memory key-value database daemon and RESP protocol engine written in pure Cluster with zero external dependencies. Compiled to a native standalone binary via LLVM `-O3`.

---

## ⚡ Cluster v2 Status & Concurrency Verification (Linux x86-64)

- **Borrow-Checked & Formatter-Clean:** Migrated `&s: RedisStore`, `&session: ClientSession`, `&d: Dict`, `&ql: QuickList`, `&keys`, `&argv`, and `&args` to Cluster v2 borrows (`0` `E4001` errors on `cl check` / `cl build`; `cl fmt --check` clean).
- **ThreadSanitizer (`--tsan`) Verified:** `bin/cluster-redis` rebuilt cleanly with `--llvm -O3` (`218,768` bytes) and `CL-IL` (`--test` passed); concurrent 4-thread TCP RESP workload (`120` live `SET`/`GET`/`DEL` + `PING` ops) passed under `--tsan` with `0` data races.
- **17-Phase Engine + ASan Clean:** All 17 Redis protocol & persistence phases (Strings, Lists, Hashes, Sets, ZSets, MULTI/EXEC, Pub/Sub, SCAN glob matching, `.clb` snapshots, Streams, Bitmaps, HyperLogLog, Geospatial, AOF, Lua `EVAL`/`EVALSHA`) pass under `--llvm -O3` and `--asan`.

---

## 🛠️ Architecture & Modules

The server engine consists of modular components under `src/`:

```
redis/
├── bin/
│   └── cluster-redis    # Standalone 218,768-byte native executable (LLVM -O3)
├── src/
│   ├── dict.cl          # O(1) Hash Table with DJB2 hashing and intrusive node recycling
│   ├── quicklist.cl     # O(1) Doubly-linked deque for LPUSH, RPUSH, LPOP, RPOP, LRANGE
│   ├── resp.cl          # RESP wire protocol serializer and pipeline stream decoder
│   ├── store.cl         # Mutex-guarded in-memory storage engine & glob SCAN matcher
│   ├── server.cl        # Command dispatcher and transaction execution router
│   └── main.cl          # Standalone TCP daemon listener and client coroutine spawner
└── tests/
    └── test_redis.cl    # 17-Phase Automated Test Verification (LLVM -O3 & ASan clean)
```

---

## 🚀 Supported Commands

- **Strings & Counters:** `SET`, `GET`, `MSET`, `MGET`, `SETNX`, `GETSET`, `INCR`, `DECR`, `INCRBY`, `DECRBY`, `APPEND`, `STRLEN`, `GETRANGE`, `SETRANGE`
- **Lists & Deques:** `LPUSH`, `RPUSH`, `LPOP`, `RPOP`, `LLEN`, `LRANGE`, `LINDEX`
- **Hashes:** `HSET`, `HGET`, `HMSET`, `HMGET`, `HDEL`, `HEXISTS`, `HLEN`, `HGETALL`, `HKEYS`, `HVALS`
- **Sets:** `SADD`, `SREM`, `SMEMBERS`, `SISMEMBER`, `SCARD`
- **Sorted Sets (ZSets):** `ZADD`, `ZREM`, `ZSCORE`, `ZRANGE`, `ZCARD`
- **Transactions:** `MULTI`, `EXEC`, `DISCARD`
- **Pub/Sub Messaging:** `PUBLISH`, `SUBSCRIBE`, `UNSUBSCRIBE`
- **Key Management:** `DEL`, `EXISTS`, `TYPE`, `EXPIRE`, `TTL`, `PERSIST`, `KEYS`, `SCAN`
- **Server Diagnostics:** `PING`, `ECHO`, `INFO`, `DBSIZE`, `FLUSHALL`, `FLUSHDB`
- **Persistence:** `SAVE`, `LOAD` using high-speed `.clb` binary snapshot bundles

---

## 🤝 Contribution Guidelines & Zero-Dependency Rule

The fundamental mission of **Cluster** is to eliminate external dependency bloat and provide a self-contained, high-performance ecosystem.

### Core Rules for Contributions:
1. **100% Pure Cluster (`.cl`):** All commands, data structures, and protocol parsers must be written purely in Cluster.
2. **Zero Foreign Dependencies:** Absolutely no external C/C++ third-party library dependencies, no external header packages, and no platform-locked runtimes.
3. **Compiler-Only Execution:** Every program must compile and run using **only the Cluster compiler (`cluster`)** with zero external tooling requirements.
4. **Universal Device Portability:** Code must compile natively across all devices and architectures (x86-64, ARM64, embedded) with consistent deterministic behavior.

---

## 🧪 Running the Verification Suite

```bash
cl run tests/test_redis.cl
```

---

## 📜 License & Commercial Terms

This software is released under the **Cluster Community & Fair-Source License (CCFL v2.0 / Strict-Distribution)**:

- **100% Free for Independent & Research Use:**
  - Individual software developers, students, educators, academic researchers, non-profits, and scientific research groups have full rights to inspect, test, run, compile, and contribute without any license fees (any modification or derivative reproduction strictly requires prior written permission, including for research).
- **Commercial Enterprise License Required:**
  - Commercial companies, startups, and for-profit businesses using Cluster Redis in commercial products, SaaS services, proprietary closed-source systems, or revenue-generating operations are required to purchase a commercial license.
  - Contact: **`zk-mohammad@proton.me`** (`mohammadzaid/(cluster)`).


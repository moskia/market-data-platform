# Market data platform

This project is a distributed market data system. It simulates three stock exchanges and sends their prices through Kafka. A Java engine combines the prices into one book for each symbol. A Python monitor finds problems in the data and shows them on a dashboard.

The project shows these topics:

- Concurrency: one writer thread for each symbol, and lock-free hand-off between threads.
- Low latency: the engine processes one quote in approximately 1 µs.
- Distributed processing: two or more engines share the work through a Kafka consumer group.
- Recovery: an engine that stops does not cause data loss. Another engine continues its work in approximately 2 s.

## Contents

1. [Architecture](#1-architecture)
2. [Components](#2-components)
3. [Data flow of one quote](#3-data-flow-of-one-quote)
4. [Failure and recovery](#4-failure-and-recovery)
5. [Requirements](#5-requirements)
6. [Start the platform](#6-start-the-platform)
7. [Run the tests](#7-run-the-tests)
8. [Run the benchmarks](#8-run-the-benchmarks)
9. [Project structure](#9-project-structure)

## 1. Architecture

![Architecture of the market data platform](docs/architecture/architecture.svg)

The diagram shows the five parts of the platform and the data between them:

1. The simulator makes quotes and sends them to the Kafka topic `raw-feed-events`.
2. The consolidation engine reads the quotes and finds the best bid and the best ask for each symbol.
3. The engine sends each new book to the Kafka topic `consolidated-book`.
4. The monitor reads the two topics, does checks on the data, and writes the results to SQLite.
5. The dashboard reads SQLite and shows the results in a web browser.

Each Kafka topic has three partitions. Kafka puts all the quotes for one symbol in the same partition. Thus the order of the quotes for one symbol does not change.

NOTE: To change the diagram, open `docs/architecture/architecture.excalidraw` at [excalidraw.com](https://excalidraw.com). You can also change `docs/architecture/draw.py` and run it again. The script writes the `.excalidraw` file and the `.svg` file.

## 2. Components

### 2.1 Simulator (Java)

The simulator is an agent-based model of a market. It does not use random prices. Prices change because agents send orders to the exchanges.

| Part | Function |
|---|---|
| Exchanges `EX_A`, `EX_B`, `EX_C` | Each exchange has one order book for each of the 20 symbols. The order book matches orders by price, then by time. |
| Market makers | Put a bid and an ask near the fundamental value. They move their orders when the value changes. |
| Noise traders | Send random buy and sell orders. These orders make trades. |
| Arbitrageur | Buys on one exchange and sells on a different exchange when the prices cross. |
| Unreliable feed | Adds a delay of 1 ms to 50 ms. It makes 2 % of the messages late by 300 ms. It loses 1 % of the messages. |

An exchange sends a quote only when its best bid or its best ask changes. Each quote has a session ID and a sequence number. The session ID changes when the simulator starts again.

### 2.2 Consolidation engine (Java)

The engine has one Kafka thread and two worker threads.

1. The Kafka thread reads the quotes from Kafka.
2. `SymbolRouter` selects the worker for each symbol. One symbol always goes to the same worker.
3. The Kafka thread puts the quote in the queue of that worker.
4. The worker updates its `QuoteBook` and calculates the new best bid and best ask.
5. The worker sends the book to Kafka only if the book changed.

Each worker is the only writer of its data. Thus the workers do not use locks.

The queue between the threads is a conflating queue. If a newer quote for the same symbol and exchange arrives before the worker takes the older quote, the newer quote replaces the older quote. Thus a slow worker always gets the latest price, and the queue does not become longer.

The engine also does these checks:

- It ignores a quote that is older than the last quote from the same exchange and session.
- It does not use a quote that is older than 5 s to find the best bid and the best ask.
- It rejects a quote with a missing symbol, a negative price or a negative quantity.

### 2.3 Monitor (Python)

The monitor reads the two Kafka topics. It does four checks:

| Check | Alert |
|---|---|
| Stale feed | An exchange sends no quote for a symbol during 5 s. |
| Sequence gap | A sequence number does not arrive in 1 s. |
| Latency | A quote arrives more than 200 ms after the exchange made it. |
| Crossed book | The best bid is higher than the best ask for more than 100 ms. |

The monitor writes the alerts, the latest books and the message counts to SQLite. SQLite uses WAL mode. Thus the dashboard can read while the monitor writes.

### 2.4 Dashboard (Python)

The dashboard is a Streamlit application at <http://localhost:8501>. It shows the latest book for each symbol, the alerts and the number of messages each second.

## 3. Data flow of one quote

This example shows one quote from the start to the end.

1. A noise trader buys 100 AAPL on `EX_B`. The trade removes the best ask.
2. `EX_B` sends a quote with the new best ask. The quote has sequence number 41.
3. The unreliable feed holds the quote for 12 ms. Then it sends the quote to `raw-feed-events`.
4. Kafka puts the quote in partition 0, because the key is `AAPL`.
5. Engine 1 owns partition 0. Its Kafka thread reads the quote.
6. `SymbolRouter` sends the quote to worker 0.
7. Worker 0 updates the book for AAPL. The best ask changes from 190.05 on `EX_B` to 190.06 on `EX_A`.
8. Worker 0 sends the new book to `consolidated-book`.
9. The monitor reads the two messages. It does the checks and writes the new book to SQLite.
10. The dashboard shows the new best ask.

## 4. Failure and recovery

### 4.1 An engine stops

The engines are in one Kafka consumer group. Kafka gives each partition of `raw-feed-events` to one engine only.

When an engine stops, Kafka gives its partitions to the other engines. This is a rebalance.

- If the engine stops correctly, the rebalance starts immediately.
- If the engine crashes, Kafka waits for the session timeout of 6 s.

The new owner of a partition does not have the old books. To make the books again, the engine does these steps:

1. It reads the partition again from 5 s before the rebalance. Quotes older than 5 s are not valid.
2. It updates the books but does not send them.
3. When it reads to the end of the partition, it sends the complete books.

Thus the engine does not send a book with a missing side. The engine that lost the partition removes its books for those symbols.

Measured result: after an engine stops correctly, the other engines send complete books again after approximately 2.3 s.

### 4.2 The monitor stops

The monitor writes its position in Kafka only after SQLite saves the data. If the monitor crashes, it reads some messages again. It does not skip messages.

When the monitor starts again, it reads the messages that it did not read before. It uses the Kafka timestamp of each message as the time, not the clock time. Thus an old message does not look late.

Measured result: after the monitor stops for 30 s, it reads 70 000 messages again in 8.8 s.

### 4.3 The simulator starts again

The simulator starts a new session with a new session ID. The sequence numbers start at 1 again. The engine accepts the new session. It rejects late messages from the old session.

## 5. Requirements

| Tool | Version |
|---|---|
| Docker with Docker Compose | Docker Desktop 4 or newer |
| Java (JDK) | 17 or newer. The project uses Java 21 in the containers. |
| Maven | 3.9 or newer |
| Python | 3.10 or newer, only to run the monitor outside Docker |

## 6. Start the platform

### 6.1 Start all the parts in Docker

1. Start Docker Desktop.
2. Go to the root folder of the project.
3. Start the platform:

   ```bash
   scripts/platform.sh up
   ```

4. Open <http://localhost:8501> in a web browser.
5. To see the output of all the containers, run this command:

   ```bash
   scripts/platform.sh logs
   ```

6. To stop the platform, run this command:

   ```bash
   scripts/platform.sh down
   ```

NOTE: The `kafka-init` container makes the topics. Kafka does not make topics automatically. Thus a wrong topic name causes an error.

### 6.2 Start more engines

1. Start three engines:

   ```bash
   docker compose --profile platform up -d --scale engine=3
   ```

2. Look at the logs of the engines. Each engine shows the partitions that it owns.
3. Stop one engine:

   ```bash
   docker stop market-data-platform-engine-3
   ```

4. Look at the logs again. The other engines get the partitions of engine 3.

### 6.3 Run a short demo without containers

1. Start Kafka:

   ```bash
   docker compose up -d
   ```

2. Run the demo. The demo runs the engine and runs the simulator for 10 s:

   ```bash
   scripts/run-demo.sh
   ```

3. Read the logs in `java-engine/target/demo/`.

To run the monitor and the dashboard outside Docker, use `scripts/monitor.sh` and `scripts/dashboard.sh`.

## 7. Run the tests

### 7.1 Java tests

| Command | Tests | Docker |
|---|---|---|
| `scripts/test.sh unit` | 168 unit tests | Not necessary |
| `scripts/test.sh e2e` | 5 end-to-end tests | Necessary |
| `scripts/test.sh` | All the tests | Necessary |

The end-to-end tests start a temporary Kafka container with Testcontainers. Two tests start two engines in one consumer group. Then they make sure that no engine sends a book with a missing side.

### 7.2 Python tests

1. Go to the `python-monitor` folder.
2. If the `.venv` folder does not exist, make it:

   ```bash
   python3 -m venv .venv
   .venv/bin/pip install -r requirements.txt
   ```

3. Run the tests:

   ```bash
   .venv/bin/python -m pytest -q
   ```

The project has 44 Python tests.

## 8. Run the benchmarks

1. Run all the JMH benchmarks. This takes approximately 3 minutes:

   ```bash
   scripts/bench.sh
   ```

2. To run only some benchmarks, give a part of the name:

   ```bash
   scripts/bench.sh QuoteBook
   ```

The results are in [BENCHMARKS.md](BENCHMARKS.md). This table shows the main results:

| Operation | p50 | Throughput |
|---|---|---|
| Store a quote (`QuoteBook.update`) | 0.074 µs | 24.4 M/s |
| Process one quote (`ConsolidationService.onQuote`) | 1.03 µs | 0.83 M/s for each worker |
| Hand-off through the conflating queue | 0.137 µs | 8.4 M/s |
| From Kafka to the engine, live | 2.2 ms | Rate of the simulator |

CAUTION: Do not compare these results with results from a different computer. The results come from one laptop with WSL2. On this laptop, the WSL2 clock is 8.4 % fast. Thus some results are approximately 8 % too good.

## 9. Project structure

```text
market-data-platform/
├── java-engine/            Simulator and consolidation engine (Java 17, Maven)
│   └── src/main/java/com/marketdata/
│       ├── app/            Main classes, ConsolidationEngine, PartitionTracker
│       ├── kafka/          Kafka configuration, publishers and parser
│       ├── model/          RawQuoteEvent and ConsolidatedQuote
│       └── service/
│           ├── concurrency/    Conflating queue, workers, SymbolRouter
│           ├── consolidation/  QuoteBook, validator, ConsolidationService
│           ├── metrics/        Latency statistics (HdrHistogram)
│           └── simulator/      Exchanges, agents, scheduler, unreliable feed
├── benchmarks/             JMH benchmarks and results
├── python-monitor/
│   ├── monitor/            Checks, SQLite store, message clock
│   ├── dashboard/          Streamlit application
│   └── tests/
├── docs/architecture/      Architecture diagram and its script
├── scripts/                Scripts to start, test and measure the platform
├── docker-compose.yml      Kafka, topic setup and the platform containers
└── BENCHMARKS.md           Benchmark method and results
```

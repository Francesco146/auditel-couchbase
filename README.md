# 📺 Auditel TV Viewing Analytics on Couchbase

An application for analyzing Italian TV viewing data (Auditel dataset) using Couchbase as the NoSQL database. The system imports massive CSV datasets (506MB+ viewing logs) into optimized bucket structures and automatically creates performance indexes for analytics queries.

![divider](https://raw.githubusercontent.com/andreasbm/readme/master/assets/lines/aqua.png)

## 🎯 Core Objectives

**Primary Analytics Queries:**

- **Q1**: Find program views by groups of 3+ users
- **Q2**: Find most viewed channel in time period  
- **Q3**: Find users who didn't watch specific genre

## 🧩 Solution

### Q1: Find program views by groups of 3+ users

#### First solution (efficient, but only Log ID returned)

The `idx_viewing_logs_pid_group` index covers the `program.pid`, `group_id`, and `id` fields, allowing the query to filter by `program.pid` and select document IDs without having to fetch the complete documents. The query first identifies groups with more than three views and then retrieves the document IDs belonging to those groups, leveraging the index to maximize efficiency and minimize data access. It has been chosen the `program.pid = 109428` as it is a common program in the dataset with substantial views, ensuring the query returns a meaningful number of results for analysis.

```sql
-- Index:
CREATE INDEX idx_viewing_logs_pid_group ON viewing_logs (program.pid, group_id, id);

-- Query:
SELECT vl.id
FROM viewing_logs vl
WHERE vl.program.pid = 109428
    AND vl.group_id IN (
        SELECT RAW vl2.group_id
        FROM viewing_logs vl2
        WHERE vl2.program.pid = 109428
        GROUP BY vl2.group_id
        HAVING COUNT(*) >= 3 
    );
```

Sample Output:

```json
[
    {
        "id": 22399
    },
    {
        "id": 22400
    },
    // ...
]
```

Statistics:

- **Execution Time**: ~580ms
- **Index Used**: `idx_viewing_logs_pid_group`
- **Documents Returned**:  25,920 docs
- **Bytes Returned**: 745,665 bytes

Plan:

<details>
<summary>Query Plan</summary>
<img src="imgs/Q1.1-explain-plan.png">
</details>

#### Second solution (less efficient, but full documents returned)

This query aggregates all `viewing_logs` documents for a given `program.pid` into separate arrays for each `viewing_group.group_id`, returning the entire contents of each document. While simple, the query requires fetching all documents involved (146k), resulting in high time and resource costs in the Fetch phase because Couchbase must read and materialize all 146k documents before applying the aggregation.

```sql
-- Index:
CREATE INDEX idx_viewing_logs_pid_group2 ON viewing_logs (program.pid);

-- Query:
SELECT ARRAY_AGG(vl) AS logs
FROM viewing_logs vl
WHERE vl.program.pid = 109428
GROUP BY vl.group_id
HAVING COUNT(*) >= 3;
```

Sample Output:

```json
[
    {
        "logs": [
            {
                "channel": {
                    "id": 86,
                    "lag": 0,
                    "title": "6121AXN/HD",
                    "type": "channel"
                },
                "day_of_week": "weekend",
                "duration_seconds": 1740,
                "endtime": "2002-12-23 14:00:00",
                "id": 2689847,
                "program": {
                    "genre": "information",
                    "pid": 109428,
                    "subgenre": "newscast",
                    "type": "program"
                },
                "starttime": "2002-12-23 13:31:00",
                "time_slot": "DayTime",
                "type": "viewing_log",
                "user_id": 2450,
                "group_id": 1921589,
            },
            // ...
        ]
    },
    // ...
]
```

Statistics:

- **Execution Time**: ~8s
- **Index Used**: `idx_viewing_logs_pid_group2`
- **Documents Returned**: 7,838 docs
- **Bytes Returned**: 25,057,265 bytes

Plan:

<details>
<summary>Query Plan</summary>
<img src="imgs/Q1.2-explain-plan.png">
</details>

### Q2: Find most viewed channel in time period

The query counts how many times each channel was viewed in `2002`, grouping the logs by channel and sorting the results by number of views. To handle any ties, channels with the same count are aggregated into an array, and the `LIMIT 1` clause is used to obtain the absolute maximum. The index on (`endtime`, `starttime`, `channel`) acts as a covering index and allows you to quickly filter by time interval and directly access the channel without having to return to the table, optimizing both selection and grouping.

```sql
-- Index:
CREATE INDEX idx_endtime_starttime_channel ON viewing_logs(endtime, starttime, channel);

-- Query:
SELECT ARRAY_AGG(canali_piu_visti.canale) AS canale,
       canali_piu_visti.numero_visioni
FROM (
    SELECT vl.channel AS canale,
           COUNT(*) AS numero_visioni
    FROM viewing_logs vl
    WHERE vl.starttime >= "2002-01-01 00:00:00"
        AND vl.endtime <= "2002-12-31 23:59:59"
    GROUP BY vl.channel) canali_piu_visti
GROUP BY canali_piu_visti.numero_visioni
ORDER BY numero_visioni DESC
LIMIT 1;
```

Sample Output:

```json
[
    {
        "canale": [
            {
                "id": 86,
                "lag": 0,
                "title": "6121AXN/HD",
                "type": "channel"
            }
        ],
        "numero_visioni": 344225
    }
]
```

Statistics:

- **Execution Time**: ~1s
- **Index Used**: `idx_endtime_starttime_channel`
- **Documents Returned**: 1 doc
- **Bytes Returned**: 224 bytes

Plan:

<details>
<summary>Query Plan</summary>
<img src="imgs/Q2-explain-plan.png">
</details>

### Q3: Find users who didn't watch specific genre

The query selects all users who **have never watched `sports` programs** between `2000` and `2008`, comparing the user table with the viewing logs using a subquery with `NOT IN`. The `idx_user_id` index allows for efficient coverage of the search and unique identification of users, while the `idx_program_genre_endtime_starttime_user_id` index was designed as a complete covering index for the subquery, optimizing filters on genre and time intervals and directly returning the `user_id` field. The design choices aim to reduce access to raw data, transforming the operation into a set difference between the total set of users and those who meet the display condition, with a linear and efficient logical flow.

```sql
-- Index 1:
CREATE INDEX idx_user_id ON users(user_id);

-- Index 2:
CREATE INDEX idx_program_genre_endtime_starttime_user_id ON viewing_logs((program.genre), endtime, starttime, user_id);

-- Query:
SELECT u AS utente
FROM users u
WHERE u.user_id NOT IN (
    SELECT RAW vl.user_id
    FROM viewing_logs vl
    WHERE vl.program.genre = "sport"
        AND vl.starttime >= "2000-01-01 00:00:00"
        AND vl.endtime <= "2008-01-01 00:00:00" );
```

Sample Output:

```json
[
    {
        "utente": {
            "type": "user",
            "user_id": 7,
            "is_subscriber": false,
            "gender": "2",
            "year_of_birth": 1975,
            "age": 38,
            "age_class": 6,
            "occupation": 3,
            "cultural_background": 4,
            "family": {
                "family_id": 1,
                "fam_socio_economic_class": 6,
                "fam_city_size": 3
            },
            "preferences": [{
                    "seconds": 11520,
                    "preference": 0.136654804270463
                },
                // ...
            ]
        },
        // ...
    }
]
```

Statistics:

- **Execution Time**: ~1s
- **Index Used**: `idx_user_id`, `idx_program_genre_endtime_starttime_user_id`
- **Documents Returned**: 6,380 docs
- **Bytes Returned**: 3,843,512 bytes

Plan:

<details>
<summary>Query Plan</summary>
<img src="imgs/Q3-explain-plan.png">
</details>

## 🏗️ Architecture Overview

### System Architecture Diagram

```mermaid
graph TB
    subgraph "Docker Environment"
        subgraph "Application Layer"
            APP[AuditelApp<br/>Main Orchestrator]
            
            subgraph "Service Layer" 
                HS[HealthService]
                IS[ImportService]
                BMK[Benchmarker]
            end
            
            subgraph "Data Layer"
                UP[UserProcessor]
                VL[ViewingLogProcessor]
                CSV[CSVReader]
            end
            
            subgraph "Database Layer"
                CONN[CouchbaseConnection]
                BM[BucketManager]
                IM[IndexManager<br/>Deferred Build]
                DO[DocumentOperations]
            end
        end
        
        subgraph "Couchbase Cluster"
            CB[(Couchbase)]
            subgraph "Buckets"
                UB[(users<br/>256MB)]  
                VB[(viewing_logs<br/>4096MB)]
            end
            subgraph "Indexes"
                IDX[Deferred Indexes<br/>Built After Import]
            end
        end
        
        subgraph "Data Sources"
            CSV1[epg_programs.csv<br/>21K records]
            CSV2[epg_channels.csv<br/>218 records]
            CSV3[user_demographic_features.csv<br/>13K records]
            CSV4[user_preferences.csv<br/>115k records]
            CSV5[log2_3min_groups_clean_timeslot_wdwe.csv<br/>5.4M records]
        end
        
        subgraph "Benchmark Phases"
            B1[Phase 1: Without Indexes<br/>30min timeout]
            B2[Phase 2: With Indexes<br/>5min timeout]
        end
    end
    
    APP --> HS
    APP --> IS
    APP --> BMK
    IS --> UP
    IS --> VL
    IS --> CSV
    IS --> CONN
    CONN --> BM
    CONN --> IM
    CONN --> DO
    BM --> CB
    IM --> CB
    IM --> IDX
    DO --> CB
    CB --> UB
    CB --> VB
    BMK --> B1
    BMK --> B2
    B1 --> CB
    B2 --> CB
    
    CSV1 --> VL
    CSV2 --> VL
    CSV3 --> UP
    CSV4 --> UP
    CSV5 --> VL
```

### Data Flow Sequence

```mermaid
sequenceDiagram
    participant Docker as Docker Container
    participant App as AuditelApp
    participant Health as HealthService
    participant Import as ImportService
    participant BucketMgr as BucketManager
    participant IndexMgr as IndexManager
    participant Bench as Benchmarker
    participant CSV as CSVReader
    participant Processor as DataProcessors
    participant Couchbase as Couchbase Cluster
    
    Docker->>+App: Start Application
    App->>+Health: Check Couchbase Health
    Health->>+Couchbase: Health Check Request
    Couchbase-->>-Health: Status Response
    Health-->>-App: Ready Status
    
    App->>+Import: Setup Buckets
    Import->>+BucketMgr: Create Buckets
    BucketMgr->>+Couchbase: Create Bucket Commands
    Couchbase-->>-BucketMgr: Buckets Created
    BucketMgr-->>-Import: Setup Complete
    Import-->>-App: Buckets Ready
    
    App->>+Import: Create Deferred Indexes
    Import->>+IndexMgr: Create Index Definitions
    loop For Each Index
        IndexMgr->>+Couchbase: CREATE INDEX WITH defer_build
        Couchbase-->>-IndexMgr: Index Definition Created (not built)
    end
    IndexMgr-->>-Import: Index Definitions Ready
    Import-->>-App: Deferred Indexes Created
    
    App->>+Import: Import All Data
    
    loop For Each Data Type
        Import->>+CSV: Read CSV Chunks
        CSV-->>-Import: Data Chunks
        
        loop For Each Chunk
            Import->>+Processor: Process Rows
            Processor->>+Couchbase: Lookup Dependencies (cached)
            Couchbase-->>-Processor: Related Data
            Processor-->>-Import: Processed Documents
            
            Import->>+Couchbase: Bulk Upsert Batch
            Couchbase-->>-Import: Insert Results
        end
    end
    
    Import-->>-App: Import Complete
    
    App->>+Bench: Run Benchmarks WITHOUT Indexes
    Note over Bench: Phase 1: No indexes (30min timeout)
    Bench->>+Couchbase: Execute Queries (full scans)
    Couchbase-->>-Bench: Query Results
    Bench->>+Docker: Write no_indexes_*.json
    Bench-->>-App: Benchmark Phase 1 Complete
    
    App->>+Import: Build Deferred Indexes
    Import->>+IndexMgr: Build All Deferred Indexes
    IndexMgr->>+Couchbase: BUILD INDEX (batch operation)
    Couchbase-->>-IndexMgr: Building Started
    
    loop Wait for Indexes
        IndexMgr->>+Couchbase: Check Index Status
        Couchbase-->>-IndexMgr: Building/Online Status
    end
    
    IndexMgr-->>-Import: All Indexes Built
    Import-->>-App: Indexes Ready
    
    App->>+Bench: Run Benchmarks WITH Indexes
    Note over Bench: Phase 2: With indexes (5min timeout)
    Bench->>+IndexMgr: Wait for Indexes Online
    IndexMgr-->>-Bench: All Indexes Online
    Bench->>+Couchbase: Execute Queries (using indexes)
    Couchbase-->>-Bench: Query Results
    Bench->>+Docker: Write with_indexes_*.json
    Bench-->>-App: Benchmark Phase 2 Complete

    App-->>-Docker: Success/Failure
```

### Original Auditel UML Design

![Couchbase Database Design](imgs/UML%20Auditel.png)

### Physical Design

![Couchbase Physical Design](imgs/Physical%20Design%20Auditel.png)

## 🎯 Index Building & Benchmarking Strategy

The application implements a **deferred index building strategy** for optimal performance:

### Deferred Index Creation

1. **Before Data Import**: Index definitions are created with `defer_build: true`
   - Fast operation (~0.3 seconds for 4 indexes)
   - No data scanning or building occurs
   - Index structures are prepared but not populated

2. **During Data Import**: Data is imported without index overhead
   - Faster import speeds (no real-time index updates)
   - All 5.4M+ viewing logs imported efficiently

3. **After Data Import**: Indexes are built in a single batch operation
   - Much faster than building during creation (~8 minutes vs. 24+ minutes)
   - All data is already in place for efficient index building

### Two-Phase Benchmarking

The system runs benchmarks in **two distinct phases** to measure index impact:

#### Phase 1: Without Indexes

- **Timing**: After data import, before index building
- **Query Timeout**: 30 minutes (queries perform full collection scans)
- **Purpose**: Establish baseline performance without indexes
- **Output**: `no_indexes_bench_results_*.json`

#### Phase 2: With Indexes  

- **Timing**: After all indexes are built and online
- **Query Timeout**: 5 minutes (queries use index-optimized paths)
- **Purpose**: Measure performance improvements from indexes
- **Output**: `with_indexes_bench_results_*.json`

This approach provides clear metrics on index effectiveness.

## 📂 Project Structure

```bash
auditel-couchbase/
├── src/auditel/                    # Main package
│   ├── __init__.py
│   ├── app.py                      # Main application orchestrator
│   ├── config/                     # Configuration layer
│   │   ├── __init__.py
│   │   └── settings.py             # App configuration & dataclasses
│   ├── database/                   # Database operations layer  
│   │   ├── __init__.py
│   │   ├── connection.py           # Connection management
│   │   ├── manager.py              # Bucket management
│   │   ├── index_manager.py        # Index management
│   │   └── operations.py           # Document operations
│   ├── data/                       # Data processing layer
│   │   ├── __init__.py
│   │   ├── models.py               # Data models & schemas
│   │   ├── readers.py              # CSV reading utilities
│   │   └── processors.py           # Row processing logic
│   ├── benchmark/                  # Benchmarking helpers
│   │   ├── __init__.py
│   │   └── benchmarker.py          # Benchmarker implementation and query set
│   ├── services/                   # Business logic layer
│   │   ├── __init__.py
│   │   ├── health_service.py       # Health checks
│   │   └── import_service.py       # Import orchestration
│   └── utils/                      # Utility functions
│       ├── __init__.py
│       ├── environment.py          # Environment detection
│       ├── logging.py              # Logging configuration
│       └── progress.py             # Progress tracking
├── data-set/                       # CSV data files (user-provided)
│   ├── epg_channels.csv
│   ├── epg_programs.csv
│   ├── log2_3min_groups_clean_timeslot_wdwe.csv
│   ├── user_demographic_features.csv
│   └── user_preferences.csv
├── scripts/                        # Utility scripts
│   └── benchmark.py                # Simple CLI wrapper for benchmarker
├── main.py                         # Main entry point
├── requirements.txt                # Dependencies
├── Dockerfile                      # Container configuration
├── compose.yaml                    # Docker Compose setup
└── README.md                       # This file
```

## 🚀 Quick Start

```bash
# Create virtual environment
uv venv --python 3.13

# Install dependencies
uv pip install -r requirements.txt

# Start Couchbase via Docker
# it will import data automatically
docker compose up
```

## 🏁 Import Process Output

```console
INFO     auditel: 🚀 Starting Auditel Couchbase import
INFO     auditel.services.health_service: 🔄 Waiting for Couchbase to be ready...
INFO     auditel.services.health_service: ✅ Couchbase is ready!
INFO     auditel.services.import_service: 🗃️ Setting up buckets...
INFO     auditel.database.manager: ✅ Bucket 'users' created!
INFO     auditel.database.manager: ✅ Bucket 'viewing_logs' created!
INFO     auditel.database.manager: ⏳ Waiting for buckets to be ready...
INFO     auditel: 🔍 Creating deferred indexes...
INFO     auditel.database.index_manager: 🔍 Creating database indexes...
INFO     auditel.database.index_manager: 📝 Index 'idx_viewing_logs_pid_group' needs to be created
INFO     auditel.database.index_manager: 🔨 Creating index: idx_viewing_logs_pid_group
Creating Indexes: 100%|██████████| 4/4 [00:00<00:00, 125.43idx/s]
INFO     auditel.database.index_manager: 📝 Index 'idx_endtime_starttime_channel' needs to be created
INFO     auditel.database.index_manager: 🔨 Creating index: idx_endtime_starttime_channel
INFO     auditel.database.index_manager: 📝 Index 'idx_user_id' needs to be created
INFO     auditel.database.index_manager: 🔨 Creating index: idx_user_id
INFO     auditel.database.index_manager: 📝 Index 'idx_program_genre_endtime_starttime_user_id' needs to be created
INFO     auditel.database.index_manager: 🔨 Creating index: idx_program_genre_endtime_starttime_user_id
INFO     auditel.database.index_manager: 📋 Indexes created with deferred building
INFO     auditel: ⏱️  Index definitions created in 0.32 seconds
INFO     auditel: 📊 Starting data import phase...
INFO     auditel.services.import_service: 📦 Loaded 21,228 programs from CSV
INFO     auditel.services.import_service: 📺 Loaded 218 channels from CSV
INFO     auditel.data.processors: 📊 Loaded preferences for 7,767 users
INFO     auditel.services.import_service: 👥 Starting import of 13,664 users...
Users:  100%|██████████| 13.7k/13.7k [00:01<00:00, 12.8kdocs/s]
INFO     auditel.services.import_service: ✅ Users import completed: 13,664 records
INFO     auditel.services.import_service: 📊 Starting import of 5,424,255 viewing logs...
Viewing Logs: 100%|█████████▉| 5.42M/5.42M [31:42<00:00, 2.85kdocs/s]
INFO     auditel.services.import_service: ✅ Viewing logs import completed: 5,424,255 records
INFO     auditel: 🏁 Checking if 'without indexes' benchmark should run...
INFO     auditel: 🏁 Running benchmarks WITHOUT indexes...
INFO     auditel.benchmark.benchmarker: ⏱️  Query timeout set to 30.00 minutes
INFO     auditel.benchmark.benchmarker: Skipping index wait - benchmarking without indexes
INFO     auditel.benchmark.benchmarker: Warmup: running 1 warmup runs for q1_efficient
INFO     auditel.benchmark.benchmarker: Benchmark: running 5 runs (concurrency=1) for q1_efficient
INFO     auditel.benchmark.benchmarker: Warmup: running 1 warmup runs for q1_full
INFO     auditel.benchmark.benchmarker: Benchmark: running 5 runs (concurrency=1) for q1_full
INFO     auditel.benchmark.benchmarker: Warmup: running 1 warmup runs for q2
INFO     auditel.benchmark.benchmarker: Benchmark: running 5 runs (concurrency=1) for q2
INFO     auditel.benchmark.benchmarker: Warmup: running 1 warmup runs for q3
INFO     auditel.benchmark.benchmarker: Benchmark: running 5 runs (concurrency=1) for q3
INFO     auditel.benchmark.benchmarker: ✅ Benchmark results saved to: bench-results/no_indexes_bench_results_....json
INFO     auditel.benchmark.benchmarker: ✅ Benchmark without indexes completed successfully
INFO     auditel: 🔨 Building indexes from imported data...
INFO     auditel.database.index_manager: 🔨 Building deferred indexes...
INFO     auditel.database.index_manager: 🔨 Building 3 indexes for bucket 'viewing_logs'...
INFO     auditel.database.index_manager: ✅ Started building indexes for 'viewing_logs'
INFO     auditel.database.index_manager: 🔨 Building 1 indexes for bucket 'users'...
INFO     auditel.database.index_manager: ✅ Started building indexes for 'users'
INFO     auditel.database.index_manager: ⏳ Waiting for indexes to be built...
Building Indexes: 100%|██████████| 4/4 [07:52<00:00, 118.24s/idx]
INFO     auditel.database.index_manager: ✅ Index 'idx_user_id' is now built
INFO     auditel.database.index_manager: ✅ Index 'idx_viewing_logs_pid_group' is now built
INFO     auditel.database.index_manager: ✅ Index 'idx_endtime_starttime_channel' is now built
INFO     auditel.database.index_manager: ✅ Index 'idx_program_genre_endtime_starttime_user_id' is now built
INFO     auditel.database.index_manager: 🎉 All indexes have been built successfully!
INFO     auditel: 🏁 Running benchmarks WITH indexes...
INFO     auditel.benchmark.benchmarker: ⏱️  Query timeout set to 5.00 minutes
INFO     auditel.benchmark.benchmarker: Benchmarker: waiting for required indexes to be online...
INFO     auditel.benchmark.benchmarker: Index idx_user_id is online
INFO     auditel.benchmark.benchmarker: Index idx_endtime_starttime_channel is online
INFO     auditel.benchmark.benchmarker: Index idx_program_genre_endtime_starttime_user_id is online
INFO     auditel.benchmark.benchmarker: Index idx_viewing_logs_pid_group is online
INFO     auditel.benchmark.benchmarker: Warmup: running 1 warmup runs for q1_efficient
INFO     auditel.benchmark.benchmarker: Benchmark: running 5 runs (concurrency=1) for q1_efficient
INFO     auditel.benchmark.benchmarker: Warmup: running 1 warmup runs for q1_full
INFO     auditel.benchmark.benchmarker: Benchmark: running 5 runs (concurrency=1) for q1_full
INFO     auditel.benchmark.benchmarker: Warmup: running 1 warmup runs for q2
INFO     auditel.benchmark.benchmarker: Benchmark: running 5 runs (concurrency=1) for q2
INFO     auditel.benchmark.benchmarker: Warmup: running 1 warmup runs for q3
INFO     auditel.benchmark.benchmarker: Benchmark: running 5 runs (concurrency=1) for q3
INFO     auditel.benchmark.benchmarker: ✅ Benchmark results saved to: bench-results/with_indexes_bench_results_....json
INFO     auditel.benchmark.benchmarker: ✅ Benchmark with indexes completed successfully
INFO     auditel: 🎉 Import, indexing, and benchmarking completed successfully!
INFO     auditel: ⏱️  Data import time: 31.73 minutes
INFO     auditel: ⏱️  Index building time: 7.88 minutes
INFO     auditel: ⏱️  Benchmark time: 19.42 minutes
INFO     auditel: ⏱️  Total time: 59.03 minutes
INFO     auditel.database.connection: 🔌 Couchbase connections closed
```

## 📊 Data Processing Pipeline

### Document Key Patterns

| Bucket | Key Pattern | Example |
|--------|-------------|---------|
| Users | `user::{user_id}` | `user::1016` |
| Viewing Logs | `vlog::{date}::{pid}::{group_id}::{log_id}` | `vlog::2003-02-08::366146::1333007::1851868` |

## 🐳 Docker Configuration

### Memory Allocation

| Component | RAM | Purpose |
|-----------|-----|---------|
| Users Bucket | 256MB | User demographics |  
| Viewing Logs Bucket | 4096MB | **Primary analytics** |
| **Total** | **~4.3GB** | **Complete system** |

### Environment Variables

```bash
# Docker environment detection
DOCKER_HEALTHCHECK=true

# Debug mode
DEBUG=false  

# Couchbase connection
COUCHBASE_HOST=couchbase
COUCHBASE_USERNAME=admin
COUCHBASE_PASSWORD=admin1234
```

## ⚡ Benchmarking

This repository includes a lightweight benchmark tool that runs a few representative queries and saves timing results to a JSON file.

### Run it locally

You can run the benchmark script after data import to measure query performance:

```fish
# example: 2 warmup runs, 5 timed runs, single-threaded
python scripts/benchmark.py --warmup 2 --runs 5 --concurrency 1 --output-dir ./bench-results
```

### Full Command-Line Options

The benchmark script accepts the following command-line arguments:

```bash
usage: python scripts/benchmark.py [-h] [--warmup WARMUP] [--runs RUNS]
                    [--concurrency CONCURRENCY] [--host HOST]
                    [--username USERNAME] [--password PASSWORD] [--port PORT]
                    [--output-dir OUTPUT_DIR]
                    [--loglevel {DEBUG,INFO,WARNING,ERROR,CRITICAL}]

Run Auditel Couchbase benchmarks

options:
  -h, --help            show this help message and exit
  --warmup WARMUP       Number of warmup runs (Default: 1)
  --runs RUNS           Number of timed runs (Default: 5)
  --concurrency CONCURRENCY
                        Parallel concurrency (Default: 1)
  --host HOST           Couchbase host (overrides config) (Default: 127.0.0.1)
  --username USERNAME   Couchbase username (Default: admin)
  --password PASSWORD   Couchbase password (Default: admin1234)
  --port PORT           Couchbase admin port (Default: 8091)
  --output-dir OUTPUT_DIR
                        Directory to write timestamped JSON results file to
                        (Default: ./bench-results)
  --loglevel {DEBUG,INFO,WARNING,ERROR,CRITICAL}
                        Logging level (Default: INFO)
```

### Metrics Collected

The benchmark tool collects the following metrics for each query:

1. Minimum Execution Time
2. Maximum Execution Time
3. Mean Execution Time
4. Median Execution Time
5. 95th Percentile Execution Time
6. Standard Deviation
7. Number of Runs
8. Average Number of Rows Returned

### Output Format

The benchmark results are saved in JSON format, containing detailed statistics for each query executed. Example output:

```json
{
    "q1_efficient": {
        "query": "q1_efficient",
        "description": "Q1 efficient - only returns ids",
        "metrics": {
            "runs": 5,
            "min": 1.2198061259996393,
            "max": 2.108760459000223,
            "mean": 1.673667025800205,
            "median": 1.692894876000537,
            "p95": 2.069247376000021,
            "stddev": 0.37656282304487226
        },
        "sample": {
            "rows_mean": 25920,
            "runs": 5
        }
    },
    // ...
}
```

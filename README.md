# 📺 Auditel TV Viewing Analytics on Couchbase

An application for analyzing Italian TV viewing data (Auditel dataset) using Couchbase as the NoSQL database. The system imports massive CSV datasets (506MB+ viewing logs) into optimized bucket structures.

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

- **Execution Time**: ~600ms
- **Index Used**: `idx_viewing_logs_pid_group`
- **Documents Returned**:  25,920 docs
- **Bytes Returned**: 745,665 bytes

Plan:

![Q1.1-explain-plan.png](imgs/Q1.1-explain-plan.png)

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
                "user": {
                    "age_class": 8,
                    "gender": "1",
                    "is_subscriber": false,
                    "user_id": 2450
                },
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

![Q1.2-explain-plan.png](imgs/Q1.2-explain-plan.png)

### Q2: Find most viewed channel in time period

The query counts how many times each channel was viewed in `2002`, grouping the logs by channel and sorting the results by number of views. To handle any ties, channels with the same count are aggregated into an array, and the `LIMIT 1` clause is used to obtain the absolute maximum. The index on (`endtime`, `starttime`, `channel`) acts as a covering index and allows you to quickly filter by time interval and directly access the channel without having to return to the table, optimizing both selection and grouping.

```sql
-- Index:
CREATE INDEX idx_endtime_starttime_channel ON viewing_logs(endtime, starttime, channel)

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

![Q2-explain-plan.png](imgs/Q2-explain-plan.png)

### Q3: Find users who didn't watch specific genre

The query selects all users who **have never watched `sports` programs** between `2000` and `2008`, comparing the user table with the viewing logs using a subquery with `NOT IN`. The `idx_user_id` index allows for efficient coverage of the search and unique identification of users, while the `idx_program_genre_endtime_starttime_user` index was designed as a complete covering index for the subquery, optimizing filters on genre and time intervals and directly returning the `user` field. The design choices aim to reduce access to raw data, transforming the operation into a set difference between the total set of users and those who meet the display condition, with a linear and efficient logical flow.

```sql
-- Index 1:
CREATE INDEX idx_user_id ON users(user_id)

-- Index 2:
CREATE INDEX idx_program_genre_endtime_starttime_user ON viewing_logs((program.genre), endtime, starttime, user)

-- Query:
SELECT u AS utente
FROM users u
WHERE u.user_id NOT IN (
    SELECT RAW vl.`user`.user_id
    FROM viewing_logs vl
    WHERE vl.program.genre = "sport"
        AND vl.starttime >= "2000-01-01 00:00:00"
        AND vl.endtime <= "2008-01-01 00:00:00" )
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
- **Index Used**: `idx_user_id`, `idx_program_genre_endtime_starttime_user`
- **Documents Returned**: 6,380 docs
- **Bytes Returned**: 3,843,512 bytes

Plan:

![Q3-explain-plan.png](imgs/Q3-explain-plan.png)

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
            end
            
            subgraph "Data Layer"
                PR[ProgramProcessor]
                CH[ChannelProcessor] 
                UP[UserProcessor]
                VL[ViewingLogProcessor]
                CSV[CSVReader]
            end
            
            subgraph "Database Layer"
                CONN[CouchbaseConnection]
                BM[BucketManager]
                DO[DocumentOperations]
            end
        end
        
        subgraph "Couchbase Cluster"
            CB[(Couchbase)]
            subgraph "Buckets"
                PB[(programs<br/>128MB)]
                CB_B[(channels<br/>128MB)]
                UB[(users<br/>256MB)]  
                VB[(viewing_logs<br/>7168MB)]
            end
        end
        
        subgraph "Data Sources"
            CSV1[epg_programs.csv<br/>21K records]
            CSV2[epg_channels.csv<br/>220 records]
            CSV3[user_demographics.csv<br/>13K records]
            CSV4[user_preferences.csv]
            CSV5[viewing_logs.csv<br/>1.7M+ records<br/>506MB+]
        end
    end
    
    APP --> HS
    APP --> IS
    IS --> PR
    IS --> CH
    IS --> UP
    IS --> VL
    IS --> CSV
    IS --> CONN
    CONN --> BM
    CONN --> DO
    BM --> CB
    DO --> CB
    CB --> PB
    CB --> CB_B
    CB --> UB
    CB --> VB
    
    CSV1 --> PR
    CSV2 --> CH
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
    App-->>-Docker: Success/Failure
```

### Original Auditel UML Design

![Couchbase Database Design](imgs/UML%20Auditel.png)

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
│   │   └── operations.py           # Document operations
│   ├── data/                       # Data processing layer
│   │   ├── __init__.py
│   │   ├── models.py               # Data models & schemas
│   │   ├── readers.py              # CSV reading utilities
│   │   └── processors.py           # Row processing logic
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
├── main.py                         # New main entry point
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

## ⚙️ Configuration

## 📊 Data Processing Pipeline

### Document Key Patterns

| Bucket | Key Pattern | Example |
|--------|-------------|---------|
| Programs | `program::{pid}` | `program::244875` |
| Channels | `channel::{id}` | `channel::8` |
| Users | `user::{user_id}` | `user::1016` |
| Viewing Logs | `vlog::{date}::{pid}::{group_id}::{log_id}` | `vlog::2003-02-08::366146::1333007::1851868` |

## 🐳 Docker Configuration

### Memory Allocation

| Component | RAM | Purpose |
|-----------|-----|---------|
| Programs Bucket | 128MB | Program catalog |
| Channels Bucket | 128MB | Channel data |
| Users Bucket | 256MB | User demographics |  
| Viewing Logs Bucket | 7168MB | **Primary analytics** |
| **Total** | **~8GB** | **Complete system** |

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

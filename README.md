# Heterogeneous Multi-Model Database Synchronization Engine

A high-performance, eventual-consistency database synchronization engine designed to bridge state changes between **Relational (PostgreSQL)**, **Document (MongoDB)**, and **Big Data Storage (Hadoop HDFS / Apache Pig)**. 

The system relies on write-ahead transaction logging (OpLogs), logical clocks, and sorting/merge-replay algorithms to resolve write conflicts across independent databases without locking.

---

## 🏗️ System Architecture

```mermaid
graph TD
    User([User / Test Client]) --> Main[main.js / main2.js]
    Main --> Mongo[MongoOps.js]
    Main --> Postgres[PostgreSQLOps.js]
    Main --> Pig[PigOps.js]

    subgraph "Relational Storage"
        Postgres --> PostgresDB[(PostgreSQL)]
        Postgres --> PostgresLog[OpLogs/opLog_Postgres.jsonl]
    end

    subgraph "NoSQL Document Storage"
        Mongo --> MongoDB[(MongoDB)]
        Mongo --> MongoLog[OpLogs/opLog_MongoDB.jsonl]
    end

    subgraph "Big Data Distributed Storage"
        Pig --> HDFS[(Hadoop HDFS)]
        Pig --> PigLog[OpLogs/opLog_Pig.jsonl]
        Pig -.->|Dynamic Generation| PigScript[update_script.pig]
        PigScript -->|MapReduce Execution| Hadoop[Hadoop MapReduce Engine]
        Hadoop --> HDFS
    end

    PostgresLog <-->|Merge / Sync Replay| MongoLog
    MongoLog <-->|Merge / Sync Replay| PigLog
    PigLog <-->|Merge / Sync Replay| PostgresLog
```

---

## 🌟 Key Features

1. **Heterogeneous DB Bridge:** Seamlessly propagates state updates between unstructured document streams, structured table rows, and raw CSV files in a distributed file system.
2. **Replay-based Eventual Consistency:** Uses transaction logs (OpLog) recorded in append-only JSONL formats to trace database mutations. Re-plays history chronologically to resolve concurrent writes using a **Last-Write-Wins** policy.
3. **Binary Search & Two-Pointer Merge Optimization:** 
   - Uses **binary search** ($O(\log N)$) to index logs and locate the starting point of un-synchronized transactions based on the last sync timestamp.
   - Replays merged updates using a **two-pointer merge sort** algorithm, guaranteeing a linear timeline reconciliation of independent mutations.
4. **Dynamic Compiler-like Query Generation:** Dynamically writes Pig Latin scripts depending on database commands, compiling transaction steps into MapReduce tasks executed natively on Hadoop clusters.
5. **Fault Tolerant Rollbacks:** Implements file-level backup rotation (`.bak` copies) and transaction state rolls on HDFS commands, ensuring operations either succeed fully or roll back to protect the cluster state.

---

## 📂 Project Structure

```
├── insertion_creation/         # Seeding and Setup Scripts
│   ├── PostgreSQLSetup.js      # Creates tables and indexes in Postgres
│   ├── mongoSetup.js           # Seeds databases and creates indexes in Mongo
│   ├── insert_psql.js          # Inserts initial records into Postgres
│   ├── insert_pig.js           # Uploads initial datasets to HDFS
│   └── student_grades.pig      # Seed Pig script template
├── OpLogs/                     # Sync State & Write Logs (Generated at Runtime)
│   ├── opLog_MongoDB.jsonl     # Write-Ahead Log for MongoDB
│   ├── opLog_Postgres.jsonl    # Write-Ahead Log for PostgreSQL
│   ├── opLog_Pig.jsonl         # Write-Ahead Log for Apache Pig
│   └── *_LastSync.json         # Timestamp markers tracking peer DB synchronization
├── MongoOps.js                 # Mongo CRUD, OpLog tracking, & Merge logic
├── PostgreSQLOps.js            # PostgreSQL CRUD, OpLog tracking, & Merge logic
├── PigOps.js                   # Apache Pig Latin writer, MapReduce trigger, & HDFS sync
├── opLog.js                    # Core logger (JSONL Reader/Writer/Flusher)
├── main.js                     # Interactive console interface for manual operations
├── main2.js                    # Batch file runner processing testcase.in
├── testcase.in                 # Pre-defined test inputs & synchronization steps
├── testcase.out                # Outputs generated from batch processing
└── package.json                # Dependencies and configuration
```

---

## ⚙️ Installation & Prerequisites

Ensure the following environments are running:
* **Node.js** (v18+)
* **MongoDB** (running on `mongodb://localhost:27017`)
* **PostgreSQL** (running on `127.0.0.1:5432`)
* **Hadoop HDFS & Apache Pig** (configured with environment path access to HDFS commands and MapReduce compiler execution)

### 1. Install Dependencies
```bash
npm install
```

### 2. Configure Environment Variables
Create a `.env` file in the root directory to store database passwords and user credentials, or customize the configurations directly inside:
* `MongoOps.js`
* `PostgreSQLOps.js`
* `PigOps.js`

### 3. Initialize & Seed Databases
Run the seeding scripts inside `insertion_creation/` to load data:
```bash
node insertion_creation/mongoSetup.js
node insertion_creation/PostgreSQLSetup.js
```

---

## 🚀 Running the Application

### Option A: Interactive Mode (`main.js`)
Launches a CLI prompt to manually trigger insertions, reads, and database-to-database merges.
```bash
node main.js
```
* **Update Record:** Modifies records and appends transactions into database-specific OpLogs.
* **Merge Ops:** Triggers an active sync between two target engines.

### Option B: Batch Test Mode (`main2.js`)
Reads command sequences from `testcase.in` and outputs the chronological results directly into `testcase.out`.
```bash
node main2.js
```

#### Sample `testcase.in` Command Formats:
* `1718000000000 MONGO.SET((SID1033, CSE016), A+)` — Triggers a MongoDB write at timestamp.
* `1718000001000 POSTGRES.SET((SID1033, CSE016), B)` — Triggers a Postgres write at timestamp.
* `1718000002000 MONGO.MERGE(Postgres)` — Synchronizes Postgres operations into MongoDB.

---

## 🔄 Internals & Synchronization Logic

The core merge function logic in the driver classes performs the following:

1. **Find Un-merged Deltas:** Queries the source database OpLog. It executes a binary search to find the index of the first mutation whose timestamp is strictly greater than the target's `LastSync` marker.
2. **Merge Mutations Chronologically:** Combines the target's own log changes with the newly retrieved source modifications using a two-pointer merge sorting pass.
3. **Replay Modifications:** Iterates through the sorted list, invoking local `performOperation()` updates sequentially to align final values.
4. **Flush Log & Advance Timestamps:** Flushes the consolidated transaction state to the `.jsonl` file and saves the updated timestamp reference in the local `*LastSync.json` config.

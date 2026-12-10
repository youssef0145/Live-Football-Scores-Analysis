# ⚽ Live Football Scores Analysis Pipeline

A real-time Big Data streaming pipeline that ingests, cleans, validates, and analyzes live football match events using **Apache Kafka**, **Apache NiFi**, **Apache Spark Structured Streaming (PySpark)**, **Docker**, and **SQLite**.

---

## 🏗️ System Architecture

```mermaid
flowchart LR
    A["sample_events_extended.json"] --> B["producer.py"]
    B --> C[("Kafka<br/>raw_football_events")]
    subgraph NiFi["Apache NiFi (Streaming ETL)"]
        D["ConsumeKafka"] --> E["EvaluateJsonPath"]
        E --> F["RouteOnAttribute"]
        F -->|Valid Events| G["PublishKafka"]
    end
    C --> D
    G --> H[("Kafka<br/>processed_football_events")]
    H --> I["Spark Structured Streaming<br/>(spark_streaming.py + analytics.py)"]
    I --> J[("SQLite<br/>football_analytics.db")]
    J --> K["view_db.py"]
```

### Pipeline Stages
1. **Data Ingestion (`producer.py`):** Reads simulated live football match events from `sample_events_extended.json` and streams them as JSON messages into the `raw_football_events` Kafka topic.
2. **Streaming ETL (`NiFi_Flow.json`):** A 4-processor Apache NiFi workflow:
   - **`ConsumeKafka`**: Consumes raw JSON events from `raw_football_events`.
   - **`EvaluateJsonPath`**: Extracts `match_id` and `event_type` as FlowFile attributes without modifying the original JSON payload.
   - **`RouteOnAttribute`**: Validates required fields and filters out missing/corrupted records.
   - **`PublishKafka`**: Publishes clean, validated JSON events to `processed_football_events`.
3. **Real-Time Processing (`spark_streaming.py` & `analytics.py`):** Consumes clean events from Kafka in micro-batches, parses the JSON schema, performs deduplication, and computes live match aggregations.
4. **Storage & Reporting (`football_analytics.db` & `view_db.py`):** Persists aggregated results into 6 analytical tables in SQLite and displays formatted statistics via CLI.

---

## 🛠️ Tech Stack

| Layer | Technology | Role |
| :--- | :--- | :--- |
| **Message Broker** | Apache Kafka | Real-time event streaming (`raw` & `processed` topics) |
| **ETL & Data Routing** | Apache NiFi | Attribute extraction, validation, and data cleaning |
| **Stream Processing** | Apache Spark (PySpark) | Micro-batch processing, deduplication, and aggregations |
| **Containerization** | Docker & Docker Compose | Running Kafka and NiFi services seamlessly |
| **Storage** | SQLite | Lightweight analytical database for aggregated tables |
| **Language** | Python | Producer, Spark streaming engine, and DB viewer |

---

## 📊 Analytical Tables (SQLite)

The pipeline generates and continuously updates **6 analytical tables** inside `football_analytics.db`:

| Table Name | Description |
| :--- | :--- |
| **`goals_per_match`** | Total goals scored per match across competing teams. |
| **`goals_by_half`** | Breakdown of goals scored in the 1st half vs. 2nd half. |
| **`home_vs_away`** | Comparison of goals scored by Home teams vs. Away teams. |
| **`cards`** | Yellow and red card counts aggregated per player. |
| **`assists`** | Total assists recorded per player. |
| **`team_performance`** | Overall performance summary for each team. |

---

## 📁 Project Structure

```text
Live-Football-Scores-Analysis/
├── docker-compose.yml           # Docker setup for Apache Kafka & Apache NiFi
├── NiFi_Flow.json               # Exported Apache NiFi ETL flow (4 processors)
├── sample_events_extended.json  # Simulated football match events dataset
├── producer.py                  # Kafka producer streaming JSON events
├── spark_streaming.py           # PySpark Structured Streaming job
├── analytics.py                 # Aggregation logic & SQLite persistence
├── view_db.py                   # CLI script to inspect the 6 SQLite tables
└── README.md
```

---

## 🚀 How to Run

### Prerequisites
- **Docker Desktop** installed and running
- **Python 3.x** & **Java (JDK)** installed
- Required Python packages:
  ```bash
  pip install pyspark kafka-python pandas
  ```
- *(Windows only)* `HADOOP_HOME` configured with `winutils.exe` and `hadoop.dll`.

### Step-by-Step Execution

1. **Start Kafka and NiFi containers:**
   ```bash
   docker compose up -d
   ```

2. **Create Kafka topics:**
   ```bash
   docker exec kafka /opt/kafka/bin/kafka-topics.sh --create --if-not-exists --topic raw_football_events --bootstrap-server localhost:9092
   docker exec kafka /opt/kafka/bin/kafka-topics.sh --create --if-not-exists --topic processed_football_events --bootstrap-server localhost:9092
   ```

3. **Configure & Start Apache NiFi:**
   - Open `https://localhost:8443/nifi` in your browser and log in.
   - Import `NiFi_Flow.json`.
   - Enable `Kafka3ConnectionService` under **Controller Services** (pointing to `kafka:29092`).
   - Start all 4 processors.

4. **Start Spark Streaming (Terminal 1):**
   ```bash
   python spark_streaming.py
   ```

5. **Run the Producer (Terminal 2):**
   ```bash
   python producer.py
   ```

6. **View Live Analytics (Terminal 3):**
   ```bash
   python view_db.py
   ```

---

## 👥 Team & Contributors

- **Youssef Ahmed** — [GitHub](https://github.com/youssef0145)
- **Youssef Essam**
- **Adel Yasser**
- **Samy**
- **Abdallah Yehiaa**
- **Ahmed**
- **Taha**

# 📊 Wikipedia Real-Time Data Pipeline (Kafka + Spark + Docker)

## 🚀 Overview

This project builds a **real-time data pipeline** that streams live Wikipedia changes, processes them using Apache Spark, and manages messaging with Apache Kafka — all containerized using Docker.

The processed data is visualized through an interactive web dashboard that provides live analytics, historical analysis, and pipeline execution controls.

---

## 🖥️ Dashboard Preview

### Light Mode

![Light Dashboard](screenshots/dashboard-light.png)

### Dark Mode

![Dark Dashboard](screenshots/dashboard-dark.png)

---

## 🏗️ Architecture

```mermaid
flowchart TD
    A[Wikipedia EventStreams] --> B[Python Producer]
    B --> C[Apache Kafka]
    C --> D[Apache Spark Structured Streaming]
    D --> E[CSV Output]
    E --> F[Flask Backend]
    F --> G[Analytics Dashboard]
    G --> H[Pipeline Controller]
    H --> I[Docker Compose]
    I -.-> B
    I -.-> C
    I -.-> D
```

* **Producer**: Fetches live Wikipedia changes
* **Kafka**: Handles real-time messaging
* **Spark**: Processes and aggregates streaming data
* **Docker**: Runs the pipeline services in isolated containers
* **Flask**: Provides analytics APIs and manages pipeline execution
* **Dashboard**: Visualizes live and historical data

---

## 🛠️ Tech Stack

* 🐳 Docker & Docker Compose
* ⚡ Apache Kafka (KRaft mode)
* 🔥 Apache Spark (Structured Streaming)
* 🐍 Python
* 🌐 Flask
* 🎨 HTML & CSS
* ⚙️ JavaScript
* 📊 Chart.js

---

## ✨ Key Features

### Data Pipeline

* Real-time data ingestion from Wikimedia EventStreams
* Kafka-based message streaming
* Spark Structured Streaming
* 10-second event-time aggregation windows
* 3-second watermarking
* Human and bot activity analysis
* Checkpointing for streaming recovery
* Persistent CSV output

### Analytics Dashboard

* Real-time event activity visualization
* Human vs bot activity distribution
* Historical analytics with date and time filters
* Automatic data refresh every 5 seconds
* Incremental CSV processing and caching
* Event-count-weighted percentage calculations
* IST timestamps
* Light and dark themes
* Responsive user interface

---

## 🎮 Pipeline Controls

The pipeline can be managed directly through the dashboard.

### Starting the Pipeline

![Pipeline Starting](screenshots/pipeline-starting.png)

The dashboard starts the Docker Compose services and waits for fresh Spark output before beginning the session countdown.

### Running the Pipeline

![Live Pipeline](screenshots/live-pipeline.png)

* **Start**: Launches the pipeline
* **Stop**: Stops the dashboard-managed pipeline
* **Extend 60s**: Resets the session countdown to 60 seconds
* **Automatic Shutdown**: Stops the managed pipeline when the countdown expires

The session timer is managed by the backend and continues operating independently of the browser while Flask is running.

### Historical Analytics

![Historical Analytics](screenshots/historical-analytics.png)

Previously collected data remains accessible even when the pipeline is stopped.

---

## 📂 Project Structure

```
.
├── docker-compose.yml
├── jobs/
│   ├── spark-streaming.py
│   ├── checkpoint_csv/
│   └── output_csv/
├── producer/
│   ├── python_wikipedia.py
│   ├── requirements.txt
│   └── Dockerfile
├── spark/
│   └── Dockerfile
├── runtime/
│   └── conf/
├── dashboard/
│   ├── app.py
│   ├── spark_cache.py
│   ├── pipeline_controller.py
│   ├── requirements.txt
│   ├── templates/
│   │   └── index.html
│   ├── static/
│   │   ├── style.css
│   │   ├── script.js
│   │   └── vendor/
│   └── README.md
├── screenshots/
├── .gitignore
└── README.md
```

---

## ⚙️ Setup & Run

### Prerequisites

* Python 3.11+
* Docker & Docker Compose
* Git
* Internet connection

### 1. Clone the repository

```
git clone https://github.com/Faizankhan113/wikipedia-analysis.git
```

```
cd wikipedia-analysis
```

---

### 2. Start services manually

#### First Time

```
docker compose up --build
```

#### Repeating runs

```
docker compose up -d
```

> **Note:** Use the command below to stop the running program.
> ```
> docker compose down
> ```

On Linux, ensure that the Spark container has write permissions to the output, checkpoint and runtime log directories.

---

### 3. What happens

* Kafka starts and auto-creates topics
* Producer streams live Wikipedia data
* Spark consumes and processes the stream
* Events are aggregated into 10-second windows
* Processed output is written to `jobs/output_csv/`
* Spark checkpoints maintain streaming progress

---

## 🖥️ Running the Dashboard

### 1. Create a virtual environment

```
python -m venv .venv
```

#### Windows

```
.venv\Scripts\activate
```

#### Linux / macOS

```
source .venv/bin/activate
```

### 2. Install dependencies

```
pip install -r dashboard/requirements.txt
```

### 3. Start the dashboard

```
python dashboard/app.py
```

Open the dashboard in your browser:

```
http://127.0.0.1:5000
```

Ensure Docker is running before starting a live session.

The pipeline can be started directly from the dashboard without manually executing Docker Compose commands.

> **Note:** Stop any active dashboard-managed pipeline before terminating the Flask application. The dashboard is intended for local use.

---

## 📡 Kafka Topic

* `wiki-changes` → Stores real-time Wikipedia events

---

## 🔥 Spark Stream Processing

Apache Spark Structured Streaming consumes incoming events from Kafka and performs:

* JSON parsing and schema-based extraction
* Event timestamp conversion
* Event-time window aggregation
* 3-second watermarking
* 10-second processing triggers
* Total event calculation
* Human and bot activity percentage calculation

The aggregated results are written to CSV files in append mode.

---

## 🔄 Dashboard Data Processing

The Flask backend reads committed CSV files using Spark's `_spark_metadata` logs.

* Existing historical data is loaded on startup
* Newly committed CSV files are processed incrementally
* Processed analytics are cached in memory
* Duplicate aggregation windows are prevented
* Incomplete and uncommitted files are ignored
* Analytics are sorted chronologically
* The frontend fetches updated analytics every 5 seconds

---

## 📈 Output

Processed data is saved in:

```
jobs/output_csv/
```

### Output Schema

| Column | Description |
|---|---|
| `start_time` | Start of the aggregation window |
| `end_time` | End of the aggregation window |
| `total` | Total events within the window |
| `bot%` | Percentage of bot activity |
| `human%` | Percentage of human activity |

Checkpointing (for streaming recovery):

```
jobs/checkpoint_csv/
```

Generated CSV files, checkpoints and runtime data are excluded from version control.

---

## 👨‍💻 Author

Faizan Khan

---

## ⭐ If you like this project

Give it a star on GitHub!

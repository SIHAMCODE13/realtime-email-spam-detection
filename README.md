# 🚀 Real-Time Email Spam Detection

### Distributed Big Data Pipeline | Apache Kafka · Apache Spark · MLlib · Docker

![Apache Spark](https://img.shields.io/badge/Apache%20Spark-3.5.5-E25A1C?style=for-the-badge&logo=apachespark&logoColor=white)
![Apache Kafka](https://img.shields.io/badge/Apache%20Kafka-Streaming-231F20?style=for-the-badge&logo=apachekafka&logoColor=white)
![Spark MLlib](https://img.shields.io/badge/Spark%20MLlib-Machine%20Learning-FF6F00?style=for-the-badge)
![Docker](https://img.shields.io/badge/Docker-Containerization-2496ED?style=for-the-badge&logo=docker&logoColor=white)
![Python](https://img.shields.io/badge/Python-3.x-3776AB?style=for-the-badge&logo=python&logoColor=white)

> **From distributed data ingestion to intelligent real-time email classification.**

---

## 🌟 1. Project Overview

**Real-Time Email Spam Detection** is a Big Data engineering project focused on designing and deploying a distributed architecture capable of automatically classifying incoming emails into two categories:

- 🟢 **Ham:** Legitimate emails.
- 🔴 **Spam:** Unwanted or suspicious emails.

The project combines distributed data processing, Machine Learning and real-time streaming technologies to build an end-to-end email classification pipeline.

Unlike traditional classification systems that process static datasets, this architecture enables continuous email ingestion through Apache Kafka and real-time classification using Apache Spark Structured Streaming.

## 🎯 2. Project Objectives

- Deploy a containerized Big Data environment using Docker.
- Configure Apache Kafka and ZooKeeper for message management.
- Generate and prepare a dataset containing at least 10,000 emails.
- Build a Machine Learning pipeline using Spark MLlib.
- Train a Naive Bayes classification model.
- Evaluate model performance using Accuracy and F1-score.
- Stream email messages through Kafka using JSON serialization.
- Implement real-time classification using Spark Structured Streaming.
- Ensure processing continuity through checkpoint management.

---

## 🏗️ 3. System Architecture

The project consists of two complementary pipelines:

**Training Pipeline**
- Dataset generation and preparation.
- Text preprocessing and feature extraction.
- Model training and evaluation.
- PipelineModel persistence.

**Real-Time Streaming Pipeline**
- Continuous email ingestion.
- Kafka message transmission.
- Spark Streaming consumption.
- Real-time Spam/Ham prediction.
- Results storage.

### Architecture Diagram

```mermaid
flowchart TB
    A["📄 Email Dataset<br/>10,000+ Emails"] --> B["PySpark<br/>Data Cleaning"]
    B --> C["Text Preprocessing<br/>Tokenizer + StopWords"]
    C --> D["Feature Extraction<br/>CountVectorizer + IDF"]
    D --> E["Naive Bayes<br/>Spark MLlib"]
    E --> F[("Saved PipelineModel")]

    G["📨 New Emails<br/>Test CSV"] --> H["Python Kafka Producer"]
    H --> I[("Apache Kafka<br/>Topic: emails")]
    Z["ZooKeeper"] -.-> I

    I --> J["Spark Structured Streaming"]
    F --> J
    J --> K["JSON Parsing<br/>foreachBatch"]
    K --> L["Spam / Ham Prediction"]
    L --> M["📊 Classification Results"]

    style F fill:#d1fae5,stroke:#059669,color:#065f46
    style I fill:#ffedd5,stroke:#ea580c,color:#9a3412
    style M fill:#dbeafe,stroke:#2563eb,color:#1e40af
```

### Technology Stack

| Technology | Responsibility |
|---|---|
| Docker & Docker Compose | Infrastructure deployment and containerization |
| ZooKeeper | Kafka coordination in the selected architecture |
| Apache Kafka | Distributed message transmission |
| Python | Dataset generation and Kafka producer |
| PySpark | Distributed data processing |
| Spark MLlib | Machine Learning pipeline |
| Naive Bayes | Email classification |
| Spark Structured Streaming | Real-time stream processing |

---

## ⚙️ 4. Pipeline Workflow

### 01 — Big Data Infrastructure

The infrastructure is deployed using Docker Compose.

Services include:

- **ZooKeeper:** Coordination service for the selected Kafka deployment.
- **Kafka:** Distributed messaging platform.
- **Spark 3.5.5:** Distributed data processing engine.

Docker ensures a reproducible and isolated execution environment.

### 02 — Dataset Generation & Preprocessing

A synthetic dataset containing at least 10,000 emails is generated, with balanced Spam and Ham categories.

**Dataset schema:**

| Column | Description |
|---|---|
| `id` | Unique email identifier |
| `subject` | Email subject |
| `content` | Email body |
| `date` | Sending date |
| `label` | Spam or Ham |

**Text preprocessing operations:**

1. Remove null values.
2. Concatenate subject and content.
3. Convert text to lowercase.
4. Remove punctuation and special characters.
5. Tokenize text into individual words.
6. Remove stopwords.

### 03 — Feature Engineering & Machine Learning

A Spark MLlib Pipeline is constructed to transform textual emails into numerical representations before classification.

| Step | Component | Purpose |
|---|---|---|
| 1 | StringIndexer | Encode textual labels into numerical values |
| 2 | Tokenizer | Split text into individual tokens |
| 3 | StopWordsRemover | Remove common words |
| 4 | CountVectorizer | Build the vocabulary and generate word vectors |
| 5 | IDF | Calculate term importance |
| 6 | NaiveBayes | Predict Spam or Ham |

#### 📐 Mathematical Foundations

**TF-IDF — Term Frequency–Inverse Document Frequency**

TF-IDF measures the importance of a word within a document relative to the entire document collection.

$$
TFIDF(t,d)=TF(t,d)\times IDF(t)
$$

Where:

$$
IDF(t)=\log\left(\frac{N+1}{DF(t)+1}\right)
$$

- \(N\): Total number of documents.
- \(DF(t)\): Number of documents containing term \(t\).
- \(TF(t,d)\): Frequency of term \(t\) in document \(d\).

**Naive Bayes Classification**

Naive Bayes uses Bayes' theorem to estimate the probability that an email belongs to a particular class.

$$
P(C|X)=\frac{P(C)\times P(X|C)}{P(X)}
$$

The predicted class is the one with the highest posterior probability:

$$
\hat{C}=\arg\max_C P(C)\prod_{i=1}^{n}P(x_i|C)
$$

The trained model is saved as a Spark `PipelineModel` and reused by the streaming application.

### 04 — Real-Time Data Ingestion with Kafka

A Python producer implemented with `kafka-python` simulates the continuous arrival of new emails.

Its responsibilities include:

- Reading emails from the test CSV dataset.
- Serializing each email into JSON.
- Sending messages progressively to the Kafka topic `emails`.

**Example Kafka message:**

```json
{
  "id": 1001,
  "subject": "Congratulations! You won a prize",
  "content": "Claim your exclusive reward now.",
  "date": "2026-12-13",
  "label": "Spam"
}
```

### 05 — Real-Time Classification with Spark Streaming

Spark Structured Streaming consumes the messages published to Kafka.

Processing stages:

1. Connect to Kafka using `readStream`.
2. Extract and parse JSON messages using `from_json`.
3. Load the previously trained MLlib model.
4. Apply the same text preprocessing transformations.
5. Classify each micro-batch using `foreachBatch`.
6. Display predictions in the console.
7. Save classification results to an output directory.

**Illustrative classification output:**

| Email ID | Subject | Predicted Class |
|---|---|---|
| 1001 | Congratulations! | 🔴 Spam |
| 1002 | Meeting tomorrow | 🟢 Ham |
| 1003 | Claim your reward | 🔴 Spam |

### 06 — Fault Tolerance & Checkpointing

Spark Structured Streaming uses checkpointing to preserve processing progress and the necessary state information.

Checkpoints support application recovery after interruptions, depending on the streaming query configuration and the source and sink guarantees.

---

## 📊 5. Model Evaluation

The dataset is divided into two subsets:

- **80% Training Set:** Used to train the classification model.
- **20% Testing Set:** Used to evaluate its performance on unseen data.

### Evaluation Metrics

**Accuracy**

Measures the proportion of correctly classified emails.

$$
Accuracy=\frac{TP+TN}{TP+TN+FP+FN}
$$

**Precision**

Measures how many emails predicted as Spam are actually Spam.

$$
Precision=\frac{TP}{TP+FP}
$$

**Recall**

Measures the proportion of actual Spam emails successfully detected.

$$
Recall=\frac{TP}{TP+FN}
$$

**F1-score**

Combines Precision and Recall into a single metric.

$$
F1=2\times\frac{Precision\times Recall}{Precision+Recall}
$$

> Recall is particularly important in spam detection because it measures the model's ability to identify unwanted emails.

**Note:** Actual evaluation results should be added after executing the training script. No performance figures are assumed.

---

## 📁 6. Project Structure

```text
TP-classification/
│
├── docker-compose.yml
│
├── data/
│   ├── emails.csv
│   ├── test_emails.csv
│   └── predictions/
│
├── model/
│   └── spam_classifier/
│
├── checkpoint/
│   └── streaming_checkpoint/
│
└── scripts/
    ├── generate_data.py
    ├── train_model.py
    ├── kafka_producer.py
    └── spark_streaming.py
```

---

## 🚀 7. Installation & Execution

### Prerequisites

- Windows 10/11 or Linux.
- Docker Desktop and Docker Compose.
- WSL 2 (Windows).
- Python 3.x.
- Apache Spark 3.5.5.
- A Java version compatible with Spark 3.5.5.

### Step 1 — Clone the Repository

```bash
git clone https://github.com/SIHAMCODE13/realtime-email-spam-detection.git

cd realtime-email-spam-detection
```

### Step 2 — Start the Infrastructure

```bash
docker compose up -d
```

Verify running containers:

```bash
docker compose ps
```

### Step 3 — Generate the Dataset

```bash
python scripts/generate_data.py
```

### Step 4 — Train the Classification Model

```bash
python scripts/train_model.py
```

The trained model will be saved in the `model/` directory.

### Step 5 — Create the Kafka Topic

```bash
docker exec -it kafka kafka-topics \
  --create \
  --topic emails \
  --bootstrap-server localhost:9092 \
  --partitions 1 \
  --replication-factor 1
```

Adapt the container name according to your Docker Compose configuration.

### Step 6 — Launch the Kafka Producer

```bash
python scripts/kafka_producer.py
```

### Step 7 — Launch Spark Structured Streaming

For Spark 3.5.5 with Scala 2.12:

```bash
spark-submit \
  --packages org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.5 \
  scripts/spark_streaming.py
```

**Configuration note:** Kafka bootstrap addresses and model paths must match the execution environment. If Spark runs inside a container, `localhost` refers to that container, not automatically to the host machine.

### Step 8 — Stop the Infrastructure

```bash
docker compose down
```

---

## 🧠 8. Key Concepts Explored

| Domain | Concepts |
|---|---|
| Big Data | Distributed processing, scalable data pipelines |
| Apache Kafka | Producers, consumers, topics, brokers, partitions |
| Apache Spark | DataFrames, Spark SQL, distributed processing |
| Spark Streaming | readStream, micro-batches, foreachBatch, checkpointing |
| Machine Learning | Naive Bayes, model training, model evaluation |
| NLP | Tokenization, StopWords, CountVectorizer, TF-IDF |
| DevOps | Docker, Docker Compose, reproducible environments |

---




## 👩‍💻 10. Author

**SIHAM TALBI**

Software Engineering Student | Full Stack · Cloud & DevOps · Big Data

- **GitHub:** [@SIHAMCODE13](https://github.com/SIHAMCODE13)
- **Portfolio:** [sihamcode13.github.io/portfolio](https://sihamcode13.github.io/portfolio)

---

<p align="center">
  <b>Building intelligent data pipelines with distributed technologies.</b>
  <br>
  ⭐ Explore the repository and discover the complete Big Data workflow.
</p>

# 🚀 Real-Time Email Spam Detection

### Distributed Big Data Pipeline | Apache Kafka · Apache Spark · MLlib · Docker

\<p align="center">
&#x20; \<img src="[https://img.shields.io/badge/Apache%20Spark-3.5.5-E25A1C?style=for-the-badge&logo=apachespark&logoColor=white](https://img.shields.io/badge/Apache%20Spark-3.5.5-E25A1C?style=for-the-badge\&logo=apachespark\&logoColor=white)" />
&#x20; \<img src="[https://img.shields.io/badge/Apache%20Kafka-Streaming-231F20?style=for-the-badge&logo=apachekafka&logoColor=white](https://img.shields.io/badge/Apache%20Kafka-Streaming-231F20?style=for-the-badge\&logo=apachekafka\&logoColor=white)" />
&#x20; \<img src="[https://img.shields.io/badge/MLlib-Machine%20Learning-FF6F00?style=for-the-badge](https://img.shields.io/badge/MLlib-Machine%20Learning-FF6F00?style=for-the-badge)" />
&#x20; \<img src="[https://img.shields.io/badge/Docker-Containerization-2496ED?style=for-the-badge&logo=docker&logoColor=white](https://img.shields.io/badge/Docker-Containerization-2496ED?style=for-the-badge\&logo=docker\&logoColor=white)" />
&#x20; \<img src="[https://img.shields.io/badge/Python-3.x-3776AB?style=for-the-badge&logo=python&logoColor=white](https://img.shields.io/badge/Python-3.x-3776AB?style=for-the-badge\&logo=python\&logoColor=white)" />
\</p>

\<p align="center">
&#x20; \<b>From distributed data ingestion to real-time intelligent email classification.\</b>
\</p>

---

## 🌟 Présentation du projet

**Real-Time Email Spam Detection** est un projet Big Data qui consiste à concevoir et déployer une architecture distribuée capable de classifier automatiquement des emails en deux catégories :

- 🟢 **Ham** : emails légitimes.
- 🔴 **Spam** : emails indésirables.

L'objectif est de construire un pipeline complet combinant le traitement distribué, le Machine Learning et le streaming de données.

Contrairement à une classification classique réalisée sur un fichier statique, cette architecture permet de traiter progressivement les emails entrants, de les transmettre via Apache Kafka et de les classifier en temps réel avec Apache Spark Structured Streaming.

## 🎯 Objectifs

- Déployer un environnement Big Data conteneurisé avec Docker.
- Configurer Apache Kafka et ZooKeeper pour la gestion des flux.
- Générer et préparer un dataset contenant au minimum 10 000 emails.
- Construire un pipeline de Machine Learning avec Spark MLlib.
- Entraîner un classificateur Naive Bayes.
- Évaluer les performances avec Accuracy et F1-score.
- Transmettre les emails sous format JSON via Kafka.
- Exploiter Spark Structured Streaming pour la classification en temps réel.
- Assurer la continuité du traitement grâce aux checkpoints.

---

## 🏗️ Architecture du système

Le projet repose sur deux pipelines complémentaires :

1. **Pipeline d'entraînement** : préparation des données et apprentissage du modèle.
2. **Pipeline de streaming** : réception continue des emails et classification à l'aide du modèle sauvegardé.

### Architecture globale

```mermaid
flowchart TB
    A["📄 Dataset CSV<br/>10 000+ Emails"] --> B["PySpark<br/>Data Cleaning"]
    B --> C["Text Processing<br/>Tokenizer & StopWords"]
    C --> D["Feature Extraction<br/>CountVectorizer + IDF"]
    D --> E["Naive Bayes<br/>Spark MLlib"]
    E --> F["PipelineModel<br/>Saved Model"]

    G["📨 New Emails<br/>CSV Test Dataset"] --> H["Python Kafka Producer"]
    H --> I["Apache Kafka<br/>Topic: emails"]
    Z["ZooKeeper"] -.-> I
    I --> J["Spark Structured Streaming"]
    F --> J
    J --> K["JSON Parsing &<br/>foreachBatch"]
    K --> L["Spam / Ham Prediction"]
    L --> M["📊 Classification Results"]
```

### Technologies et responsabilités

| Technologie                | Rôle dans le projet                            |
| -------------------------- | ---------------------------------------------- |
| Docker & Docker Compose    | Déploiement et isolation des services          |
| ZooKeeper                  | Coordination de Kafka dans cette configuration |
| Apache Kafka               | Transmission et stockage des flux d'emails     |
| Python                     | Génération des données et producteur Kafka     |
| PySpark                    | Préparation et traitement distribué            |
| Spark MLlib                | Construction et entraînement du modèle         |
| Naive Bayes                | Classification des emails                      |
| Spark Structured Streaming | Traitement des emails en continu               |

---

## ⚙️ Fonctionnement du pipeline

### 01 — Infrastructure Big Data

Déploiement des services avec Docker Compose :

- ZooKeeper : service de coordination.
- Kafka : plateforme de transmission des messages.
- Spark 3.5.5 : moteur de traitement distribué.

Cette approche permet de disposer d'un environnement reproductible sans installation manuelle de chaque service.

### 02 — Génération et préparation des données

Création d'un dataset synthétique de plus de 10 000 emails, équilibré entre les deux catégories.

Chaque email contient :

| Champ     | Description        |
| --------- | ------------------ |
| `id`      | Identifiant unique |
| `subject` | Sujet de l'email   |
| `content` | Corps du message   |
| `date`    | Date d'envoi       |
| `label`   | Spam ou Ham        |

**Prétraitement textuel :**

1. Suppression des valeurs nulles.
2. Concaténation du sujet et du contenu.
3. Conversion en minuscules.
4. Suppression de la ponctuation et des caractères spéciaux.
5. Tokenisation.
6. Suppression des mots vides (*StopWords*).

### 03 — Feature Engineering & Machine Learning

Le modèle utilise un pipeline Spark MLlib composé de plusieurs transformations :

| Étape | Composant        | Fonction                                     |
| ----- | ---------------- | -------------------------------------------- |
| 1     | StringIndexer    | Conversion des labels en valeurs numériques  |
| 2     | Tokenizer        | Découpage du texte en tokens                 |
| 3     | StopWordsRemover | Suppression des mots vides                   |
| 4     | CountVectorizer  | Construction du vocabulaire et vectorisation |
| 5     | IDF              | Pondération des termes                       |
| 6     | NaiveBayes       | Classification Spam / Ham                    |

#### 📐 Formules mathématiques

**TF-IDF**

La pondération TF-IDF permet de représenter l'importance d'un mot dans un document par rapport à l'ensemble du corpus.

[
TFIDF(t,d)=TF(t,d)\times IDF(t)
]

Avec :

[
IDF(t)=\log\left(\frac{N+1}{DF(t)+1}\right)
]

- (N) : nombre total de documents.
- (DF(t)) : nombre de documents contenant le terme (t).
- (TF(t,d)) : fréquence du terme dans le document.

**Naive Bayes**

Le classificateur estime la probabilité qu'un email appartienne à une classe donnée :

[
P(C|X)=\frac{P(C)\times P(X|C)}{P(X)}
]

La classe prédite correspond à la probabilité a posteriori la plus élevée :

[
\hat{C}=\arg\max_C P(C)\prod\_{i=1}^{n}P(x_i|C)
]

Le modèle entraîné est sauvegardé sous forme de `PipelineModel` afin d'être réutilisé dans l'application Streaming.

### 04 — Transmission avec Apache Kafka

Un producteur Python utilise la bibliothèque `kafka-python` pour :

- Lire les emails du fichier CSV de test.
- Convertir chaque email en objet JSON.
- Envoyer progressivement les messages au topic `emails`.

Exemple de message :

```json
{
  "id": 1001,
  "subject": "Congratulations! You won a prize",
  "content": "Claim your exclusive reward now.",
  "date": "2026-12-13",
  "label": "Spam"
}
```

### 05 — Classification en temps réel

Spark Structured Streaming consomme les messages provenant du topic Kafka.

Le traitement suit les étapes suivantes :

1. Connexion au topic Kafka avec `readStream`.
2. Extraction du contenu JSON avec `from_json`.
3. Récupération du modèle MLlib sauvegardé.
4. Application du prétraitement textuel.
5. Classification des emails avec `foreachBatch`.
6. Affichage des prédictions.
7. Enregistrement des résultats dans un fichier de sortie.

**Exemple de résultat attendu :**

| ID   | Sujet             | Classe prédite |
| ---- | ----------------- | -------------- |
| 1001 | Congratulations!  | 🔴 Spam        |
| 1002 | Meeting tomorrow  | 🟢 Ham         |
| 1003 | Claim your reward | 🔴 Spam        |

### 06 — Fiabilité et continuité du traitement

Spark Structured Streaming utilise les checkpoints pour sauvegarder les informations nécessaires à la reprise du traitement.

Les checkpoints permettent notamment de conserver les informations de progression et l'état du traitement, selon la configuration de l'application.

---

## 📊 Évaluation du modèle

Le dataset est divisé en deux ensembles :

- **80 % Training set** : apprentissage du modèle.
- **20 % Test set** : évaluation sur des données non utilisées pendant l'entraînement.

Deux métriques principales sont utilisées.

**Accuracy**

[
Accuracy=\frac{TP+TN}{TP+TN+FP+FN}
]

**F1-score**

[
F1=2\times\frac{Precision\times Recall}{Precision+Recall}
]

Avec :

[
Precision=\frac{TP}{TP+FP}
]

[
Recall=\frac{TP}{TP+FN}
]

Le Recall est particulièrement intéressant pour mesurer la capacité du modèle à identifier les emails Spam.

> Les résultats numériques doivent être renseignés après l'exécution réelle du modèle. Aucune performance n'est supposée à l'avance.

---

## 📁 Structure du projet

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

## 🚀 Installation et exécution

### Prérequis

- Windows 10/11 ou Linux.
- Docker Desktop et Docker Compose.
- WSL 2 sous Windows.
- Python 3.x.
- Apache Spark 3.5.5.
- Java compatible avec Spark 3.5.5.

### 1. Cloner le dépôt

```bash
git clone https://github.com/USERNAME/REPOSITORY.git

cd REPOSITORY
```

### 2. Démarrer l'infrastructure

```bash
docker compose up -d
```

Vérifier les conteneurs :

```bash
docker compose ps
```

### 3. Générer le dataset

```bash
python scripts/generate_data.py
```

### 4. Entraîner le modèle

```bash
python scripts/train_model.py
```

Le modèle entraîné sera sauvegardé dans le dossier `model/`.

### 5. Créer le topic Kafka

```bash
docker exec -it kafka kafka-topics \
  --create \
  --topic emails \
  --bootstrap-server localhost:9092 \
  --partitions 1 \
  --replication-factor 1
```

> Adapter le nom du conteneur Kafka à celui défini dans `docker-compose.yml`.

### 6. Lancer le producteur Kafka

```bash
python scripts/kafka_producer.py
```

### 7. Démarrer Spark Streaming

Exemple de lancement avec le connecteur Kafka correspondant à Spark 3.5.5 et Scala 2.12 :

```bash
spark-submit \
  --packages org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.5 \
  scripts/spark_streaming.py
```

**Remarque :** les adresses Kafka et les chemins du modèle doivent être adaptés à l'environnement d'exécution. Si Spark fonctionne dans un conteneur, `localhost` désigne ce conteneur et non automatiquement la machine hôte.

### 8. Arrêter les services

```bash
docker compose down
```

---

## 🔍 Concepts Big Data abordés

\<details> \<summary>\<b>Apache Kafka : architecture de messagerie\</b>\</summary>

Kafka permet de transmettre les emails entre le producteur et le consommateur à travers un topic.

Concepts étudiés :

- Producer
- Consumer
- Topic
- Partition
- Broker
- Message Serialization

\</details>

\<details>
\<summary>\<b>Apache Spark : traitement distribué\</b>\</summary>

Spark permet de traiter efficacement des volumes importants de données grâce à son moteur de calcul distribué.

Concepts étudiés :

- Spark DataFrame
- Spark SQL
- Spark MLlib
- Spark Structured Streaming
- Micro-batch Processing
- Checkpointing

\</details>

\<details> \<summary>\<b>Machine Learning : classification de texte\</b>\</summary>

Le projet met en pratique les différentes étapes d'un pipeline NLP :

- Text Cleaning
- Tokenization
- StopWords Removal
- Feature Extraction
- TF-IDF
- Naive Bayes Classification
- Model Evaluation

\</details>

---

## 🎓 Contexte académique

**Établissement :** École Nationale des Sciences Appliquées de Fès (ENSA Fès)
**Université :** Université Sidi Mohamed Ben Abdellah de Fès
**Formation :** Cycle ingénieur – 3ème année
**Module :** Big Data Analytics
**Année universitaire :** 2026–2027
**Travail :** TP N°4 – Classification des emails avec Kafka et Spark MLlib.

---

## 👩‍💻 Auteur

**SIHAM TALBI**

Software Engineering Student | Full Stack · Cloud & DevOps · Big Data

- GitHub : [@SIHAMCODE13](https://github.com/SIHAMCODE13)
- Portfolio : [sihamcode13.github.io/portfolio](https://sihamcode13.github.io/portfolio)

---

\<p align="center">
&#x20; \<b>Building intelligent data pipelines with distributed technologies.\</b>
&#x20; \<br/>
&#x20; ⭐ If you find this project interesting, feel free to explore the repository!
\</p>

# ✈️ Flight Analytics — Lambda Architecture

Infrastructure Big Data pour l'analyse prédictive et historique des données de vols (2017-2018).

## Architecture

```
┌─────────────────────────────────────────────────────────────────┐
│                     ARCHITECTURE LAMBDA                         │
├─────────────────────────────────────────────────────────────────┤
│                                                                 │
│  ┌──────────────┐    ┌──────────────┐    ┌──────────────────┐  │
│  │  2017.csv     │    │  2018.csv     │    │   Airflow        │  │
│  │  (Batch)      │    │  (Real-Time)  │    │   Orchestration  │  │
│  └──────┬───────┘    └──────┬───────┘    └──────────────────┘  │
│         │                   │                                   │
│         ▼                   ▼                                   │
│  ┌──────────────┐    ┌──────────────┐                          │
│  │  HDFS         │    │  Kafka        │                          │
│  │  (Data Lake)  │    │  (Streaming)  │                          │
│  │  Parquet      │    │  Topic        │                          │
│  └──────┬───────┘    └──────┬───────┘                          │
│         │                   │                                   │
│         ▼                   ▼                                   │
│  ┌──────────────┐    ┌──────────────┐                          │
│  │  Spark Batch  │    │  Spark        │                          │
│  │  Processing   │    │  Streaming    │                          │
│  └──────┬───────┘    └──────┬───────┘                          │
│         │                   │                                   │
│         └──────┬────────────┘                                   │
│                ▼                                                │
│         ┌──────────────┐                                        │
│         │  ClickHouse   │                                        │
│         │  (Serving DB) │                                        │
│         └──────┬───────┘                                        │
│                ▼                                                │
│         ┌──────────────┐                                        │
│         │  Streamlit    │                                        │
│         │  Dashboard    │                                        │
│         └──────────────┘                                        │
└─────────────────────────────────────────────────────────────────┘
```

## Services

| Service | Port | Description |
|---------|------|-------------|
| HDFS NameNode UI | 9870 | Interface Web HDFS |
| Spark Master UI | 8080 | Interface Web Spark |
| Airflow UI | 8082 | Orchestration DAGs |
| Streamlit Dashboard | 8501 | Visualisation analytique |
| ClickHouse HTTP | 8123 | API ClickHouse |
| Kafka | 29092 | Broker (accès host) |

## Démarrage Rapide

### 1. Lancer toute l'infrastructure

```bash
docker-compose up -d --build
```

### 2. Accéder aux interfaces

- **Airflow** : http://localhost:8082 (admin / admin)
- **Spark Master** : http://localhost:8080
- **HDFS** : http://localhost:9870
- **Streamlit** : http://localhost:8501
- **ClickHouse** : http://localhost:8123

### 3. Exécuter le pipeline

1. Ouvrir Airflow → http://localhost:8082
2. Activer le DAG `flight_lambda_pipeline`
3. Déclencher manuellement (bouton ▶️)

Le DAG exécute automatiquement :
1. ✅ Vérification HDFS, Kafka, ClickHouse
2. 📤 Upload 2017.csv vers HDFS
3. ⚡ Spark Batch : nettoyage → Parquet → KPIs ClickHouse
4. 📡 Création topic Kafka
5. 🔄 Kafka Producer : streaming de 2018.csv
6. ⚡ Spark Streaming : agrégation temps réel → ClickHouse

### 4. Explorer le Dashboard

Ouvrir http://localhost:8501 pour :
- Vue d'ensemble 2017 vs 2018
- Analyse par aéroport
- Analyse par compagnie
- Efficacité des couloirs aériens
- SQL Explorer (requêtes ad-hoc)

## Structure du Projet

```
.
├── docker-compose.yml          # Infrastructure complète
├── config/
│   └── hadoop.env              # Config HDFS
├── data/
│   ├── 2017.csv                # Données batch (historique)
│   └── 2018.csv                # Données speed (temps réel)
├── spark/
│   ├── apps/
│   │   ├── batch_processing.py # Couche Batch (Spark)
│   │   └── stream_processing.py# Couche Speed (Spark Streaming)
│   └── conf/
│       └── spark-defaults.conf
├── kafka_producer/
│   ├── Dockerfile
│   ├── requirements.txt
│   └── producer.py             # Producteur Kafka (2018)
├── clickhouse/
│   └── init/
│       └── 01_init.sql         # Schéma DB (batch + speed + vues)
├── airflow/
│   ├── Dockerfile
│   ├── dags/
│   │   └── flight_pipeline_dag.py  # DAG d'orchestration
│   └── logs/
└── streamlit/
    ├── Dockerfile
    ├── requirements.txt
    └── app.py                  # Dashboard analytique
```

## KPIs Calculés

| KPI | Description |
|-----|-------------|
| Taux d'annulation | % de vols annulés par mois/aéroport/compagnie |
| Retard moyen arrivée | Retard moyen en minutes à l'arrivée |
| Retard moyen départ | Retard moyen en minutes au départ |
| Taux de retard | % de vols avec retard > 15 min |
| Efficacité couloir | Ratio temps réel / temps planifié |
| Décomposition retards | Carrier, météo, NAS, sécurité, avion |

## Commandes Utiles

```bash
# Voir les logs d'un service
docker-compose logs -f spark-master

# Accéder au shell ClickHouse
docker exec -it clickhouse clickhouse-client -d flights

# Vérifier les topics Kafka
docker exec -it kafka kafka-topics --list --bootstrap-server localhost:9092

# Redémarrer un service
docker-compose restart airflow-scheduler

# Arrêter tout
docker-compose down

# Arrêter et supprimer les volumes
docker-compose down -v
```

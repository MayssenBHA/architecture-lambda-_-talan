# 🚀 Guide d'Exécution - Flight Analytics Lambda Architecture

## ✅ Statut de l'Infrastructure

### Services Démarrés
| Service | État | Port | URL |
|---------|------|------|-----|
| **HDFS NameNode** | ✅ Running | 9870 | http://localhost:9870 |
| **HDFS DataNode** | ✅ Running | - | - |
| **Kafka Broker** | ✅ Running | 9092, 29092 | - |
| **Zookeeper** | ✅ Running | 2181 | - |
| **Spark Master** | ✅ Running | 7077, 8080 | http://localhost:8080 |
| **Spark Worker** | ✅ Running | - | - |
| **ClickHouse** | ✅ Running | 8123, 9000 | http://localhost:8123 |
| **Airflow Webserver** | ✅ Running | 8082 | http://localhost:8082 |
| **Airflow Scheduler** | ✅ Running | - | - |
| **Streamlit Dashboard** | ✅ Running | 8501 | http://localhost:8501 |

## 📋 Pipeline Airflow - flight_lambda_pipeline

### État : 🟢 EN COURS D'EXÉCUTION

Le DAG a été déclenché avec succès et est en cours d'exécution.

### Étapes du Pipeline

1. **Vérifications d'infrastructure** ⏳
   - ✓ check_hdfs_health
   - ✓ check_clickhouse_health
   - ✓ check_kafka_health

2. **Couche Batch (2017)** ⏸️
   - upload_csv_to_hdfs
   - run_batch_processing (Spark)

3. **Couche Speed (2018)** ⏸️
   - create_kafka_topic
   - start_kafka_producer
   - run_stream_processing (Spark Streaming)

## 🔍 Commandes de Monitoring

### Vérifier l'état du DAG
```bash
docker exec airflow-scheduler airflow dags list-runs -d flight_lambda_pipeline
```

### Voir les logs d'Airflow
```bash
docker logs airflow-scheduler --tail 100 -f
```

### Vérifier les topics Kafka
```bash
docker exec kafka kafka-topics --list --bootstrap-server localhost:9092
```

### Voir les fichiers dans HDFS
```bash
docker exec namenode hdfs dfs -ls /datalake/flights/raw
```

### Accéder à ClickHouse
```bash
docker exec -it clickhouse clickhouse-client -d flights
```

## 📊 Accès aux Interfaces Web

### Airflow (Orchestration)
- **URL**: http://localhost:8082
- **Login**: admin
- **Password**: admin

### Spark Master (Monitoring)
- **URL**: http://localhost:8080

### HDFS NameNode (Stockage)
- **URL**: http://localhost:9870

### Streamlit (Dashboard)
- **URL**: http://localhost:8501

## 🎯 Prochaines Étapes

1. **Surveiller le pipeline Airflow**
   - Ouvrir http://localhost:8082
   - Se connecter avec admin/admin
   - Observer la progression du DAG `flight_lambda_pipeline`

2. **Attendre la fin du pipeline**
   - Le pipeline va traiter les données de 2017 (batch)
   - Puis streamer les données de 2018 en temps réel via Kafka
   - Les KPIs seront calculés et stockés dans ClickHouse

3. **Visualiser le dashboard**
   - Une fois le pipeline terminé, ouvrir http://localhost:8501
   - Explorer les différentes vues analytiques:
     - Vue d'ensemble 2017 vs 2018
     - Analyse par aéroport
     - Analyse par compagnie
     - Efficacité des couloirs aériens
     - SQL Explorer

## ⚠️ Dépannage

### Si Kafka ne démarre pas
```bash
docker compose restart kafka
```

### Si HDFS n'est pas accessible
```bash
docker compose restart namenode datanode
```

### Reinitialiser le pipeline
```bash
docker exec airflow-scheduler airflow dags delete flight_lambda_pipeline
docker compose restart airflow-scheduler
```

### Voir tous les conteneurs
```bash
docker compose ps
```

## 📝 Architecture Lambda

```
┌─────────────────────────────────────────────────────────────────┐
│                     ARCHITECTURE LAMBDA                         │
├─────────────────────────────────────────────────────────────────┤
│                                                                 │
│  2017.csv (Batch) ──▶ HDFS ──▶ Spark Batch ──▶ ClickHouse     │
│                                                                 │
│  2018.csv (Stream) ─▶ Kafka ─▶ Spark Streaming ─▶ ClickHouse  │
│                                                                 │
│  ClickHouse ──────────────────────▶ Streamlit Dashboard        │
│                                                                 │
└─────────────────────────────────────────────────────────────────┘
```

## 🛑 Arrêter le Projet

```bash
# Arrêter tous les services
docker compose down

# Arrêter et supprimer les volumes (réinitialisation complète)
docker compose down -v
```

---

*Dernière mise à jour: 2026-02-10*

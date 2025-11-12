# Projet Kafka - Pipeline de données météo en temps réel

## ✅ Exercices complétés (1-7)

### Exercice 1 : Mise en place Kafka
- Création du topic `weather_stream`
- Envoi de messages statiques

### Exercice 2 : Consommateur Kafka
- Script Python qui lit les messages depuis un topic
- Affichage en temps réel avec métadonnées

### Exercice 3 : Streaming météo
- Producteur qui interroge l'API Open-Meteo
- Géocodage ville/pays → coordonnées
- Envoi dans `weather_stream`

### Exercice 4 : Traitement Spark
- Traitement du flux `weather_stream` avec Spark Streaming
- Parsing JSON depuis Kafka

### Exercice 5 : Transformation avec alertes
- Production du topic `weather_transformed` avec :
  - Alertes vent : level_0 (< 10 m/s), level_1 (10-20 m/s), level_2 (> 20 m/s)
  - Alertes chaleur : level_0 (< 25°C), level_1 (25-35°C), level_2 (> 35°C)
- Colonnes ajoutées : `event_time`, `wind_alert_level`, `heat_alert_level`

### Exercice 6 : Extension producteur
- Producteur accepte ville et pays comme arguments
- Utilisation API géocodage Open-Meteo
- Messages incluent : `city`, `country`, `latitude`, `longitude`, `timezone`

### Exercice 7 : Stockage HDFS
- Consommateur lit `weather_transformed`
- Sauvegarde dans HDFS : `/hdfs-data/{country}/{city}/alerts.json`

---

## ❌ Exercice 8 : Non complété

### Objectif
Consommer les logs HDFS et créer des visualisations :
- Évolution température et vitesse du vent
- Nombre d'alertes par niveau
- Code météo le plus fréquent par pays

### Problème rencontré

**Erreur :**
```
[PATH_NOT_FOUND] Path does not exist: hdfs://namenode:8020/hdfs-data/*/*/alerts.json
```

**Analyse :**
- Les fichiers existent bien dans HDFS (vérifié avec `hdfs dfs -ls -R /hdfs-data`)
- Les fichiers sont lisibles (vérifié avec `hdfs dfs -cat`)
- Spark ne peut pas les lire avec `spark.read.json()`

**Tentatives :**
- Port 9000 → 8020 : échec
- Différents patterns de chemin : échec
- Format JSONL (une ligne = un JSON) : peut-être la cause

**Cause probable :**
- Configuration réseau Docker entre Spark et HDFS
- Format JSON Lines non reconnu par Spark
- Problème de permissions ou d'accès

---


## 🔧 Commandes utiles

```bash
# HDFS
docker exec namenode hdfs dfs -ls -R /hdfs-data
docker exec namenode hdfs dfs -cat /hdfs-data/France/Paris/alerts.json

# Kafka
docker exec kafka kafka-topics.sh --list --bootstrap-server localhost:9092

# Jupyter (récupérer le token)
docker logs pyspark_notebook 2>&1 | grep "token=" | tail -1
```

---

## 📝 Notes

- **Kafka** : `kafka:9092`
- **HDFS** : `namenode:8020`
- **Format** : JSON Lines dans HDFS, JSON dans Kafka

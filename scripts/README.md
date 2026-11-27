# Projet Big Data ISSE-12 : Agriculture de Précision
## Partie Étudiant 1 : Sources de données & Ingestion (MQTT / Kafka)

Ce module constitue la première couche de l'architecture. Il est responsable de la simulation des mesures de sol pour 4 parcelles, de leur transmission via le protocole MQTT, et de leur ingestion dans un topic Kafka pour être consommées par les couches suivantes (Bronze, Silver, Gold).

### 🏗️ Architecture de la Partie 1
1. **Simulateur Python** : Génère des données réalistes pour 4 parcelles (P1, P2, P3, P4) toutes les 5 secondes.
2. **Mosquitto (MQTT)** : Broker de messages qui reçoit les données du simulateur.
3. **Bridge Python** : S'abonne au topic MQTT et transfère les messages vers Kafka.
4. **Kafka** : Reçoit les messages dans le topic `sol` avec `parcel_id` comme clé de partitionnement.

### 📦 Prérequis
- Docker & Docker Compose installés.
- Python 3.10+ installé.
- VS Code (recommandé).

### 🚀 Guide de démarrage (Étape par étape)

#### 1. Démarrer l'infrastructure (Docker)
Ouvrir un terminal et lancer les services Mosquitto et Kafka :
```bash
docker compose -f docker-compose.yml up -d
# CryptoViz

            Système de streaming de données en temps réel pour la collecte, le traitement et l'analyse de données de cryptomonnaies avec Kafka, PostgreSQL et Docker.

## Table des matières

- [Vue d'ensemble](#vue-densemble)
- [Architecture](#architecture)
- [Technologies utilisées](#technologies-utilisées)
- [Structure du projet](#structure-du-projet)
- [Prérequis](#prérequis)
- [Installation](#installation)
- [Utilisation](#utilisation)
- [Sources de données](#sources-de-données)
- [Base de données](#base-de-données)
- [Notebooks d'analyse](#notebooks-danalyse)

## Vue d'ensemble

CryptoViz est une plateforme de streaming de données qui collecte et analyse en temps réel :
- **Prix et volumes** de trading depuis Binance
- **Capitalisation boursière** et métriques depuis CoinMarketCap
- **Actualités crypto** avec analyse de sentiment

Les données sont collectées via des producteurs Kafka, traitées par des consommateurs, puis stockées dans PostgreSQL pour analyse.

## Architecture

```
┌─────────────────┐     ┌──────────────┐     ┌─────────────────┐
│   Producteurs   │────▶│    Kafka     │────▶│  Consommateurs  │
│  (API Calls)    │     │   Topics     │     │  (Processing)   │
└─────────────────┘     └──────────────┘     └─────────────────┘
                                                       │
                                                       ▼
                                              ┌─────────────────┐
                                              │   PostgreSQL    │
                                              │   Database      │
                                              └─────────────────┘
                                                       │
                                                       ▼
                                              ┌─────────────────┐
                                              │    Jupyter      │
                                              │   Notebooks     │
                                              └─────────────────┘
```

### Flux de données :

1. **Producteurs** : Récupèrent les données depuis les APIs externes
   - `producer_binance.py` : Prix BTCUSDT toutes les 60 secondes
   - `producer_cmc.py` : Top 5 cryptos par market cap toutes les 60 secondes
   - `producer_news.py` : Actualités BTC toutes les 300 secondes (5 min)

2. **Kafka Topics** :
   - `binance_topic` : Stream des données de prix Binance
   - `cmc_topic` : Stream des données CoinMarketCap
   - `news_topic` : Stream des actualités avec sentiment

3. **Consommateurs** : Consomment les messages Kafka et les stockent en base
   - `consumer_binance.py` → Table `binance_prices`
   - `consumer_cmc.py` → Table `cmc_prices`
   - `consumer_news.py` → Table `crypto_news`

## Technologies utilisées

- **Apache Kafka** (7.6.1) - Plateforme de streaming distribué
- **PostgreSQL** (17.6) - Base de données relationnelle
- **Python** (3.10) - Langage de programmation
- **Docker & Docker Compose** - Containerisation et orchestration
- **Jupyter Notebook** - Analyse et visualisation de données

### Bibliothèques Python :
- `kafka-python` - Client Kafka
- `requests` - Appels HTTP aux APIs
- `pandas` - Manipulation de données
- `sqlalchemy` - ORM et connexion PostgreSQL
- `psycopg2-binary` - Driver PostgreSQL
- `textblob` - Analyse de sentiment
- `python-dateutil` - Parsing de dates

## Structure du projet

```
CryptoViz/
│
├── docker-compose.yml          # Orchestration des services Docker
├── Dockerfile                  # Image Docker pour les producteurs/consommateurs
├── requirements.txt            # Dépendances Python
│
├── producers/                  # Services de production de données
│   ├── producer_binance.py    # Producteur Binance (BTCUSDT)
│   ├── producer_cmc.py        # Producteur CoinMarketCap
│   └── producer_news.py       # Producteur d'actualités + sentiment
│
├── consumers/                  # Services de consommation et stockage
│   ├── consumer_binance.py    # Consommateur Binance → DB
│   ├── consumer_cmc.py        # Consommateur CMC → DB
│   └── consumer_news.py       # Consommateur News → DB
│
├── notebooks/                  # Dossier pour notebooks d'analyse
│
├── DataMarket.ipynb           # Notebook d'analyse des marchés
└── DataNews.ipynb             # Notebook d'analyse des news
```

## Prérequis

- Docker (20.10+)
- Docker Compose (2.0+)
- (Optionnel) Python 3.10+ pour développement local
- (Optionnel) CoinMarketCap API Key (sandbox incluse dans le code)

## Installation

1. **Cloner le projet**
```bash
git clone <votre-repo>
cd CryptoViz
```

2. **Lancer l'infrastructure complète**
```bash
docker-compose up -d
```

Cette commande va :
- Démarrer Kafka (KRaft mode - sans ZooKeeper)
- Créer automatiquement les 3 topics Kafka
- Démarrer PostgreSQL sur le port 5433
- Lancer les 3 producteurs
- Lancer les 3 consommateurs

3. **Vérifier que les services sont actifs**
```bash
docker-compose ps
```

Vous devriez voir 9 services en cours d'exécution.

## Utilisation

### Vérifier les logs des producteurs
```bash
docker-compose logs -f producer_binance
docker-compose logs -f producer_cmc
docker-compose logs -f producer_news
```

### Vérifier les logs des consommateurs
```bash
docker-compose logs -f consumer_binance
docker-compose logs -f consumer_cmc
docker-compose logs -f consumer_news
```

### Accéder à PostgreSQL
```bash
# Depuis l'hôte (port mappé)
psql "postgresql://postgres:postgres@localhost:5434/crypto_db"

# Depuis le container (exemple)
docker compose exec postgres psql -U postgres -d crypto_db
```

Exemples de requêtes SQL :
```sql
-- Voir les dernières données Binance
SELECT * FROM binance_prices ORDER BY open_time DESC LIMIT 10;

-- Voir les cryptos par market cap
SELECT name, symbol, price, market_cap FROM cmc_prices ORDER BY timestamp DESC LIMIT 10;

-- Voir les news avec sentiment
SELECT title, sentiment_score, timestamp FROM crypto_news ORDER BY timestamp DESC LIMIT 10;
```

### Arrêter les services
```bash
docker-compose down
```

### Arrêter et supprimer les volumes (données)
```bash
docker-compose down -v
```

## Sources de données

### 1. Binance API
- **Endpoint** : `https://api.binance.com/api/v3/klines`
- **Données** : Prix OHLCV (Open, High, Low, Close, Volume) pour BTC/USDT
- **Fréquence** : 60 secondes
- **Documentation** : https://binance-docs.github.io/apidocs/spot/en/

### 2. CoinMarketCap API
- **Endpoint** : `https://sandbox-api.coinmarketcap.com/v1/cryptocurrency/listings/latest`
- **Données** : Top 5 cryptomonnaies avec prix, market cap, volume
- **Fréquence** : 60 secondes
- **API Key** : Sandbox (limitée) - Remplacer par une vraie clé pour production
- **Documentation** : https://coinmarketcap.com/api/documentation/v1/

### 3. CoinMarketCap News API
- **Endpoint** : `https://api.coinmarketcap.com/content/v3/news`
- **Données** : Actualités Bitcoin avec analyse de sentiment (TextBlob)
- **Fréquence** : 300 secondes (5 minutes)
- **Sentiment** : Score de -1 (négatif) à +1 (positif)

## Base de données

### Configuration PostgreSQL
- **Host** : localhost
- **Port** : 5433 (mappé depuis 5432 du container)
- **Database** : crypto_db
- **User** : postgres
- **Password** : postgres

### Tables créées automatiquement

#### `binance_prices`
```sql
open_time    TIMESTAMP
open         NUMERIC
high         NUMERIC
low          NUMERIC
close        NUMERIC
volume       NUMERIC
```

#### `cmc_prices`
```sql
id           INTEGER
name         VARCHAR
symbol       VARCHAR
price        NUMERIC
market_cap   NUMERIC
timestamp    TIMESTAMP
```

#### `crypto_news`
```sql
title            TEXT
url              TEXT
timestamp        TIMESTAMP
sentiment_score  NUMERIC
```

## Notebooks d'analyse

### DataMarket.ipynb
Analyse des données de marché :
- Récupération directe depuis les APIs Binance et CoinMarketCap
- Insertion dans PostgreSQL
- Affichage et visualisation des prix

### DataNews.ipynb
Analyse des actualités :
- Scraping des news CoinMarketCap
- Analyse de sentiment avec TextBlob
- Stockage et visualisation

### Lancer Jupyter
Si vous souhaitez exécuter les notebooks localement :
```bash
# Créer un environnement virtuel
python3 -m venv venv
source venv/bin/activate

# Installer les dépendances
pip install -r requirements.txt

# Lancer Jupyter
jupyter notebook
```

**Note** : Modifier l'URL de connexion PostgreSQL dans les notebooks (si vous utilisez la connection depuis l'hôte) :
```python
# Pour connexion locale vers le container (port hôte mappé)
engine = create_engine("postgresql+psycopg2://postgres:postgres@localhost:5434/crypto_db")
```

## Configuration avancée

### Changer la fréquence de collecte

Modifier les `time.sleep()` dans les producteurs :
```python
# producer_binance.py
time.sleep(60)  # Collecte toutes les 60 secondes

# producer_cmc.py
time.sleep(60)  # Collecte toutes les 60 secondes

# producer_news.py
time.sleep(300)  # Collecte toutes les 5 minutes
```

### Ajouter des cryptomonnaies

Modifier les paramètres dans `producer_binance.py` :
```python
params = {"symbol": "ETHUSDT", "interval": "1m", "limit": 1}
```

### Utiliser une vraie API Key CoinMarketCap

Remplacer dans `producer_cmc.py` :
```python
API_KEY = "votre-vraie-cle-api"
cmc_url = "https://pro-api.coinmarketcap.com/v1/cryptocurrency/listings/latest"
```

## Troubleshooting

### Kafka ne démarre pas
```bash
# Vérifier les logs
docker-compose logs kafka

# Recréer le service
docker-compose down
docker-compose up -d kafka
```

### Erreur de connexion PostgreSQL
Vérifier que le port 5433 est disponible :
```bash
netstat -tuln | grep 5433
```

### Les consommateurs n'insèrent pas de données
Vérifier que les topics existent :
```bash
docker-compose exec kafka kafka-topics --bootstrap-server localhost:9092 --list
```

## Améliorations futures

- [ ] Dashboard de visualisation en temps réel (Grafana/Streamlit)
- [ ] Ajout d'alertes sur des seuils de prix
- [ ] Machine Learning pour prédiction de prix
- [ ] API REST pour interroger les données
- [ ] Tests unitaires et intégration
- [ ] Monitoring avec Prometheus
- [ ] Support de plus de cryptomonnaies
- [ ] Analyse de sentiment avancée (BERT, FinBERT)

## Licence

Ce projet est à des fins éducatives et de démonstration.

## Auteur

Stanley Honkpehedji

---

**Note** : Ce projet utilise des APIs publiques et une sandbox. Pour une utilisation en production, assurez-vous de respecter les limites de taux et d'obtenir les clés API appropriées.

# LAB1 — EXO 2 : Pipeline automatisé de traitement de livres numériques

Pipeline complet d'ingestion, d'extraction et de synthèse de livres PDF/EPUB, orchestré par Apache Airflow et propulsé par Ollama en local.

---

## Prérequis

Avant de commencer, assure-toi d'avoir installé sur ta machine :

| Outil | Version minimale | Vérification |
|---|---|---|
| [Docker Desktop](https://www.docker.com/products/docker-desktop/) | 24+ | `docker --version` |
| [Docker Compose](https://docs.docker.com/compose/) | 2.20+ | `docker compose version` |
| [Ollama](https://ollama.com/) | dernière | `ollama --version` |
| [uv](https://docs.astral.sh/uv/) | 0.4+ | `uv --version` |

---

## Structure du projet

```
LAB1_EXO2/
├── book_pipeline/
│   ├── data/
│   │   ├── inputs/          ← Mettre ici les PDF et EPUB à traiter
│   │   ├── parsed/          ← Textes extraits (générés par DAG 1)
│   │   ├── key_ideas/       ← Idées clés (générées par DAG 2)
│   │   └── summaries/
│   │       ├── chapter/     ← Résumés par chapitre (DAG 3)
│   │       ├── two_pages/   ← Résumés 2 pages (DAG 4)
│   │       └── paragraph/   ← Résumés paragraphe (DAG 5)
│   └── scripts/             ← Scripts Python du pipeline
│       ├── parse_livres.py
│       ├── extract_key_ideas.py
│       ├── summarize_chapter.py
│       ├── summarize_two_pages.py
│       ├── summarize_paragraph.py
│       └── tts.py
├── dags/                    ← DAGs Airflow
│   ├── dag_parse_livres.py
│   ├── dag_extract_key_ideas.py
│   ├── dag_summarize_chapters.py
│   ├── dag_summarize_two_pages.py
│   ├── dag_summarize_paragraph.py
│   └── dag_tts.py
├── Dockerfile               ← Image Airflow custom avec les dépendances
├── docker-compose.yaml
├── pyproject.toml
└── .env
```

---

## Étape 1 — Préparer le modèle Ollama

Le pipeline utilise **gemma3:4b** pour toutes les tâches d'inférence. Télécharge-le avant de lancer Docker :

```bash
ollama pull gemma3:4b
```

Vérifie qu'Ollama tourne bien en arrière-plan :

```bash
ollama list
```

> **Important :** Ollama doit rester actif pendant toute l'exécution du pipeline.

---

## Étape 2 — Configurer le fichier .env

Le fichier `.env` à la racine du projet doit contenir les variables suivantes. Crée-le s'il n'existe pas :

```env
AIRFLOW_UID=50000
FERNET_KEY=<ta_clé_fernet>
AIRFLOW__API_AUTH__JWT_SECRET=airflow_jwt_secret
AIRFLOW__API_AUTH__JWT_ISSUER=airflow
```

Pour générer une clé Fernet :

```bash
python -c "from cryptography.fernet import Fernet; print(Fernet.generate_key().decode())"
```

---

## Étape 3 — Ajouter tes livres

Place tes fichiers PDF et/ou EPUB dans le dossier :

```
book_pipeline/data/inputs/
```

Le pipeline supporte les formats **.pdf** et **.epub**.

---

## Étape 4 — Builder et lancer Airflow

### 4.1 — Builder l'image custom

L'image Airflow officielle ne contient pas les dépendances du projet. La première fois, il faut builder l'image custom :

```bash
docker compose build
```

> Cette étape prend quelques minutes — elle installe docling, langchain, ollama, gtts, etc. dans l'image.

### 4.2 — Lancer tous les services

```bash
docker compose up -d
```

Attends que tous les containers soient healthy (environ 1 à 2 minutes) :

```bash
docker compose ps
```

Tous les services doivent afficher **healthy** ou **running**.

---

## Étape 5 — Accéder à l'interface Airflow

Ouvre ton navigateur à l'adresse :

```
http://localhost:8080
```

Connecte-toi avec les identifiants par défaut :

| Champ | Valeur |
|---|---|
| Identifiant | `airflow` |
| Mot de passe | `airflow` |

---

## Étape 6 — Lancer les DAGs dans l'ordre

Les DAGs doivent être exécutés **dans l'ordre suivant** — chaque DAG consomme la sortie du précédent :

| Ordre | DAG | Description |
|---|---|---|
| 1 | `dag_parse_livres` | Parse les PDF et EPUB → `data/parsed/` |
| 2 | `dag_extract_key_ideas` | Extrait les idées clés → `data/key_ideas/` |
| 3 | `dag_summarize_chapters` | Résumé par chapitre → `data/summaries/chapter/` |
| 4 | `dag_summarize_two_pages` | Résumé 2 pages → `data/summaries/two_pages/` |
| 5 | `dag_summarize_paragraph` | Résumé paragraphe → `data/summaries/paragraph/` |
| 6 | `dag_tts` | Génère les fichiers audio → `data/audio/` |

Pour chaque DAG :
1. Clique sur le nom du DAG dans la liste
2. Clique sur le bouton **▶ Trigger DAG** (en haut à droite)
3. Attends que toutes les tasks passent au vert avant de lancer le DAG suivant

> **Note :** Les DAGs qui utilisent Ollama (2 à 5) peuvent prendre **30 à 60 minutes** selon la taille des livres et les performances de ta machine. C'est normal.

---

## Commandes utiles

### Voir les logs d'un container

```bash
docker compose logs airflow-scheduler -f
docker compose logs airflow-worker -f
```

### Redémarrer un service

```bash
docker compose restart airflow-worker
```

### Arrêter tout proprement

```bash
docker compose down
```

### Arrêter et supprimer les volumes (repart de zéro)

```bash
docker compose down -v
```

### Rebuilder après une modification du Dockerfile ou des dépendances

```bash
docker compose down
docker compose build
docker compose up -d
```

---

## Résolution des problèmes fréquents

### `ModuleNotFoundError: No module named 'parse_livres'`

Le volume `book_pipeline/` n'est pas monté dans les containers. Vérifie que dans `docker-compose.yaml`, la section `x-airflow-common > volumes` contient :

```yaml
- ${AIRFLOW_PROJ_DIR:-.}/book_pipeline:/opt/airflow/book_pipeline
```

### `ModuleNotFoundError: No module named 'ollama'`

Les dépendances ne sont pas installées dans l'image. Relance le build :

```bash
docker compose build --no-cache
docker compose up -d
```

### `Bind for 0.0.0.0:5432 failed: port is already allocated`

PostgreSQL est déjà actif sur ta machine. Dans `docker-compose.yaml`, change le port du service `postgres` :

```yaml
ports:
  - "5433:5432"   # 5432 → 5433
```

### `Connection refused` pour Ollama depuis les containers

Ollama tourne sur ta machine mais les containers ne peuvent pas y accéder via `localhost`. Ajoute cette variable dans `x-airflow-common > environment` dans le yaml :

```yaml
# Windows / Mac
OLLAMA_HOST: "http://host.docker.internal:11434"

# Linux — remplace par l'IP de ta machine
OLLAMA_HOST: "http://192.168.X.X:11434"
```

### Les DAGs n'apparaissent pas dans l'interface

Le dag-processor prend jusqu'à 30 secondes pour détecter de nouveaux fichiers. Attends, puis rafraîchis la page. Si le problème persiste :

```bash
docker compose logs airflow-dag-processor -f
```

---

## Environnement Python local (optionnel)

Si tu veux exécuter les scripts en dehors de Docker :

```bash
# Créer l'environnement
uv sync

# Activer l'environnement
# Windows
.venv\Scripts\activate

# Mac / Linux
source .venv/bin/activate

# Exécuter un script manuellement
python book_pipeline/scripts/parse_livres.py
```

---

## Technologies utilisées

| Technologie | Rôle |
|---|---|
| Apache Airflow 3.2 | Orchestration du pipeline |
| Ollama + gemma:2b | Inférence LLM locale (idées clés + résumés) |
| Docling + LangChain | Parsing des PDF |
| EbookLib + BeautifulSoup4 | Parsing des EPUB |
| gTTS | Synthèse vocale (Text-to-Speech) |
| Docker + Docker Compose | Containerisation de l'environnement Airflow |
| uv | Gestion de l'environnement Python local |

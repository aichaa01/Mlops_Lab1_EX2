# ============================================================
# Dockerfile — Image Airflow custom avec les dépendances du projet
# ============================================================

# On part de l'image Airflow officielle
FROM apache/airflow:3.2.0

# On bascule sur l'utilisateur airflow pour installer les packages
# (ne jamais installer en root dans les images Airflow)
USER airflow

# On installe toutes les dépendances du projet
# dans l'environnement Python du container
RUN pip install --no-cache-dir \
    # Q1 — Parsing PDF
    docling \
    langchain-docling \
    langchain \
    # Q1 — Parsing EPUB
    ebooklib \
    beautifulsoup4 \
    # Q2 à Q5 — LLM local via Ollama
    ollama \
    # Q6 — Synthèse vocale
    gtts\
    pypdf 

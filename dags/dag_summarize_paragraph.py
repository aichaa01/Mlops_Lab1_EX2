# ============================================================
# DAG 5 — Résumé d'un paragraphe avec Ollama
# ============================================================

# Ce DAG correspond à la Question 5 du projet.
# Il traduit la fonction principale summarize_paragraph_all() du fichier
# summarize_paragraph.py en un ensemble de tasks Airflow ordonnées.

# Flux des tasks :
#
# verify_two_pages_dir >> task_summarize_paragraph >> save_paragraph_summaries

# ============================================================

from airflow.sdk import dag, task
from datetime import datetime
import sys
from pathlib import Path

sys.path.append(str(Path(__file__).parent.parent / "book_pipeline" / "scripts"))

from summarize_paragraph import (
    summarize_paragraph,
    save_paragraph_summary,
    TWO_PAGE_SUMMARY_DIR,
    PARAGRAPH_SUMMARY_DIR,
)


# ============================================================
# Définition du DAG et de ses tasks
# ============================================================

@dag(
    dag_id="dag_summarize_paragraph",
    description="Génère un résumé d'un paragraphe pour chaque livre",
    start_date=datetime(2024, 1, 1),
    schedule=None,
    catchup=False,
    tags=["book_pipeline", "summarize", "ollama", "q5"],
)
def dag_summarize_paragraph():


    # ----------------------------------------------------------
    # Task 1 — Vérifier que le dossier des résumés deux pages existe
    # ----------------------------------------------------------
    @task
    def verify_two_pages_dir():
        """
        Vérifie que le dossier data/summaries/two_pages/ existe.
        Produit par dag_summarize_two_pages (DAG 4).
        """

        if not TWO_PAGE_SUMMARY_DIR.exists():
            raise FileNotFoundError(
                f"Le dossier {TWO_PAGE_SUMMARY_DIR} n'existe pas. "
                "Il faut d'abord exécuter dag_summarize_two_pages (DAG 4)."
            )

        print(f"Dossier résumés deux pages trouvé : {TWO_PAGE_SUMMARY_DIR}")


    # ----------------------------------------------------------
    # Task 2 — Générer les résumés d'un paragraphe avec Ollama
    # ----------------------------------------------------------
    @task
    def task_summarize_paragraph() -> dict:
        """
        Lit chaque résumé deux pages et demande à Ollama
        de le réduire à un unique paragraphe de 5 à 8 phrases.

        Pas besoin de chunking ici : l'entrée (~1000 mots)
        rentre entièrement dans le contexte du modèle.

        Retourne un dictionnaire :
        { chemin_fichier : texte_résumé_paragraphe }
        """

        all_paragraph_summaries = {}

        for file_path in TWO_PAGE_SUMMARY_DIR.iterdir():

            if file_path.suffix.lower() != ".txt":
                continue

            print(f"Génération du résumé paragraphe : {file_path.name}")

            two_page_text = file_path.read_text(encoding="utf-8")
            paragraph_summary = summarize_paragraph(two_page_text)

            all_paragraph_summaries[str(file_path)] = paragraph_summary

            print(f"Résumé paragraphe terminé : {file_path.name}")

        if not all_paragraph_summaries:
            raise ValueError(
                f"Aucun fichier .txt trouvé dans {TWO_PAGE_SUMMARY_DIR}. "
                "Vérifie que le DAG 4 a bien été exécuté."
            )

        return all_paragraph_summaries


    # ----------------------------------------------------------
    # Task 3 — Sauvegarder les résumés d'un paragraphe
    # ----------------------------------------------------------
    @task
    def save_all_paragraph_summaries(all_paragraph_summaries: dict):
        """
        Sauvegarde le résumé paragraphe de chaque livre.

        Appelle save_paragraph_summary() pour chaque livre
        et sauvegarde dans data/summaries/paragraph/.
        """

        PARAGRAPH_SUMMARY_DIR.mkdir(parents=True, exist_ok=True)

        for file_str, summary in all_paragraph_summaries.items():
            file_path = Path(file_str)
            print(f"Sauvegarde du résumé paragraphe : {file_path.name}")

            save_paragraph_summary(file_path, summary)

        print(f"{len(all_paragraph_summaries)} résumé(s) sauvegardé(s).")


    # ----------------------------------------------------------
    # Orchestration
    # ----------------------------------------------------------

    verify_two_pages_dir()
    all_paragraph_summaries = task_summarize_paragraph()
    save_all_paragraph_summaries(all_paragraph_summaries)


dag_summarize_paragraph()
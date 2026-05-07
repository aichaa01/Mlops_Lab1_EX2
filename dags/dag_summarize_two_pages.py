# ============================================================
# DAG 4 — Résumé de deux pages avec Ollama
# ============================================================

# Ce DAG correspond à la Question 4 du projet.
# Il traduit la fonction principale summarize_two_pages_all() du fichier
# summarize_two_pages.py en un ensemble de tasks Airflow ordonnées.

# Flux des tasks :
#
# verify_chapter_dir >> task_summarize_two_pages >> save_two_page_summaries

# ============================================================

from airflow.sdk import dag, task
from datetime import datetime
import sys
from pathlib import Path

sys.path.append(str(Path(__file__).parent.parent / "book_pipeline" / "scripts"))

from summarize_two_pages import (
    summarize_two_pages,
    save_two_page_summary,
    CHAPTER_SUMMARY_DIR,
    TWO_PAGE_SUMMARY_DIR,
)


# ============================================================
# Définition du DAG et de ses tasks
# ============================================================

@dag(
    dag_id="dag_summarize_two_pages",
    description="Génère un résumé de deux pages pour chaque livre",
    start_date=datetime(2024, 1, 1),
    schedule=None,
    catchup=False,
    tags=["book_pipeline", "summarize", "ollama", "q4"],
)
def dag_summarize_two_pages():


    # ----------------------------------------------------------
    # Task 1 — Vérifier que le dossier des résumés chapitres existe
    # ----------------------------------------------------------
    @task
    def verify_chapter_dir():
        """
        Vérifie que le dossier data/summaries/chapter/ existe.
        Produit par dag_summarize_chapters (DAG 3).
        """

        if not CHAPTER_SUMMARY_DIR.exists():
            raise FileNotFoundError(
                f"Le dossier {CHAPTER_SUMMARY_DIR} n'existe pas. "
                "Il faut d'abord exécuter dag_summarize_chapters (DAG 3)."
            )

        print(f"Dossier résumés chapitres trouvé : {CHAPTER_SUMMARY_DIR}")


    # ----------------------------------------------------------
    # Task 2 — Générer les résumés de deux pages avec Ollama
    # ----------------------------------------------------------
    @task
    def task_summarize_two_pages() -> dict:
        """
        Lit chaque résumé par chapitre et demande à Ollama
        de le condenser en un résumé de deux pages (~1000 mots).

        Appelle summarize_two_pages() pour chaque fichier.

        Retourne un dictionnaire :
        { chemin_fichier : texte_résumé_deux_pages }
        """

        all_two_page_summaries = {}

        for file_path in CHAPTER_SUMMARY_DIR.iterdir():

            if file_path.suffix.lower() != ".txt":
                continue

            print(f"Génération du résumé deux pages : {file_path.name}")

            chapter_summary_text = file_path.read_text(encoding="utf-8")
            two_page_summary = summarize_two_pages(chapter_summary_text)

            all_two_page_summaries[str(file_path)] = two_page_summary

            print(f"Résumé deux pages terminé : {file_path.name}")

        if not all_two_page_summaries:
            raise ValueError(
                f"Aucun fichier .txt trouvé dans {CHAPTER_SUMMARY_DIR}. "
                "Vérifie que le DAG 3 a bien été exécuté."
            )

        return all_two_page_summaries


    # ----------------------------------------------------------
    # Task 3 — Sauvegarder les résumés de deux pages
    # ----------------------------------------------------------
    @task
    def save_all_two_page_summaries(all_two_page_summaries: dict):
        """
        Sauvegarde le résumé deux pages de chaque livre.

        Appelle save_two_page_summary() pour chaque livre
        et sauvegarde dans data/summaries/two_pages/.
        """

        TWO_PAGE_SUMMARY_DIR.mkdir(parents=True, exist_ok=True)

        for file_str, summary in all_two_page_summaries.items():
            file_path = Path(file_str)
            print(f"Sauvegarde du résumé deux pages : {file_path.name}")

            save_two_page_summary(file_path, summary)

        print(f"{len(all_two_page_summaries)} résumé(s) sauvegardé(s).")


    # ----------------------------------------------------------
    # Orchestration
    # ----------------------------------------------------------

    verify_chapter_dir()
    all_two_page_summaries = task_summarize_two_pages()
    save_all_two_page_summaries(all_two_page_summaries)


dag_summarize_two_pages()
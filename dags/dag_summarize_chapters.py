# ============================================================
# DAG 3 — Résumé étoffé par chapitre avec Ollama
# ============================================================

# Ce DAG correspond à la Question 3 du projet.
# Il traduit la fonction principale run_chapter_summaries() du fichier
# summarize_chapters.py en un ensemble de tasks Airflow ordonnées.

# Flux des tasks :
#
# verify_parsed_dir >> detect_chapters >> summarize_chapters >> save_chapter_summaries

# ============================================================

from airflow.sdk import dag, task
from datetime import datetime
import sys
from pathlib import Path

sys.path.append(str(Path(__file__).parent.parent / "book_pipeline" / "scripts"))

from summarize_chapter import (
    detect_chapters,
    split_into_blocks,
    summarize_chapter,
    save_chapter_summary,
    PARSED_DIR,
    CHAPTER_SUMMARY_DIR,
)


# ============================================================
# Définition du DAG et de ses tasks
# ============================================================

@dag(
    dag_id="dag_summarize_chapters",
    description="Génère un résumé étoffé par chapitre pour chaque livre",
    start_date=datetime(2024, 1, 1),
    schedule=None,
    catchup=False,
    tags=["book_pipeline", "summarize", "ollama", "q3"],
)
def dag_summarize_chapters():


    # ----------------------------------------------------------
    # Task 1 — Vérifier que le dossier parsé existe
    # ----------------------------------------------------------
    @task
    def verify_parsed_dir():
        """
        Vérifie que le dossier data/parsed/ existe.
        Produit par dag_parse_livres (DAG 1).
        """

        if not PARSED_DIR.exists():
            raise FileNotFoundError(
                f"Le dossier {PARSED_DIR} n'existe pas. "
                "Il faut d'abord exécuter dag_parse_livres (DAG 1)."
            )

        print(f"Dossier parsé trouvé : {PARSED_DIR}")


    # ----------------------------------------------------------
    # Task 2 — Détecter les chapitres dans chaque livre
    # ----------------------------------------------------------
    @task
    def task_detect_chapters() -> dict:
        """
        Lit chaque livre parsé et détecte ses chapitres.

        Appelle detect_chapters() sur chaque fichier .txt.
        Si aucun chapitre n'est détecté, bascule automatiquement
        en découpage par blocs fixes via split_into_blocks().

        Retourne un dictionnaire :
        { chemin_fichier : [chapitre1, chapitre2, ...] }
        """

        all_chapters = {}

        for file_path in PARSED_DIR.iterdir():

            if file_path.suffix.lower() != ".txt":
                continue

            print(f"Détection des chapitres : {file_path.name}")

            text = file_path.read_text(encoding="utf-8")
            chapters = detect_chapters(text)

            all_chapters[str(file_path)] = chapters

            print(f"  {len(chapters)} chapitre(s) détecté(s) pour : {file_path.name}")

        if not all_chapters:
            raise ValueError(
                f"Aucun fichier .txt trouvé dans {PARSED_DIR}. "
                "Vérifie que le DAG 1 a bien été exécuté."
            )

        return all_chapters


    # ----------------------------------------------------------
    # Task 3 — Résumer chaque chapitre avec Ollama
    # ----------------------------------------------------------
    @task
    def task_summarize_chapters(all_chapters: dict) -> dict:
        """
        Pour chaque livre, envoie chaque chapitre à Ollama
        et génère un résumé étoffé et structuré.

        Appelle summarize_chapter() sur chaque chapitre détecté.

        Retourne un dictionnaire :
        { chemin_fichier : texte_résumé_complet }
        """

        all_summaries = {}

        for file_str, chapters in all_chapters.items():
            file_path = Path(file_str)
            print(f"Résumé par chapitre : {file_path.name}")

            book_summary_parts = []

            for index, chapter_text in enumerate(chapters, start=1):
                print(f"  Résumé du chapitre {index}/{len(chapters)}...")

                chapter_summary = summarize_chapter(chapter_text, index)

                book_summary_parts.append(f"{'=' * 60}")
                book_summary_parts.append(f"CHAPITRE {index}")
                book_summary_parts.append(f"{'=' * 60}")
                book_summary_parts.append(chapter_summary)

            all_summaries[file_str] = "\n\n".join(book_summary_parts)

            print(f"Résumé terminé : {file_path.name}")

        return all_summaries


    # ----------------------------------------------------------
    # Task 4 — Sauvegarder les résumés par chapitre
    # ----------------------------------------------------------
    @task
    def save_all_chapter_summaries(all_summaries: dict):
        """
        Sauvegarde le résumé par chapitre de chaque livre.

        Appelle save_chapter_summary() pour chaque livre
        et sauvegarde dans data/summaries/chapter/.
        """

        CHAPTER_SUMMARY_DIR.mkdir(parents=True, exist_ok=True)

        for file_str, summary in all_summaries.items():
            file_path = Path(file_str)
            print(f"Sauvegarde du résumé : {file_path.name}")

            save_chapter_summary(file_path, summary)

        print(f"{len(all_summaries)} résumé(s) sauvegardé(s).")


    # ----------------------------------------------------------
    # Orchestration
    # ----------------------------------------------------------

    verify_parsed_dir()
    all_chapters = task_detect_chapters()
    all_summaries = task_summarize_chapters(all_chapters)
    save_all_chapter_summaries(all_summaries)


dag_summarize_chapters()
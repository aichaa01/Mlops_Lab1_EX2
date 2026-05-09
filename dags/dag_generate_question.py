# ============================================================
# DAG 7 — Génération de Q&A avec Ollama
# ============================================================
#
# Ce DAG correspond à la Question 7 du projet.
# Il génère des paires Question/Réponse pour chaque livre,
# à partir des résumés par chapitre.
#
# Outils utilisés :
# - Ollama (gemma3:4b) pour générer les questions et les réponses
# - pathlib pour la gestion des chemins
# - re pour parser les questions numérotées
#
# Flux des tasks :
#
# verify_chapter_dir >> load_chapter_summaries >> generate_questions >> answer_questions >> save_qa
#
# ============================================================

from airflow.sdk import dag, task
from datetime import datetime
import sys
from pathlib import Path

# Ajouter le dossier scripts/ au path Python
sys.path.append(str(Path(__file__).parent.parent / "book_pipeline" / "scripts"))

from generate_questions import (
    generate_questions_from_summary,
    answer_question,
    save_qa_pairs,
    CHAPTER_SUMMARY_DIR,
    QA_DIR,
)


@dag(
    dag_id="dag_generate_question",
    description="Génère des paires Q&A pour chaque livre à partir des résumés par chapitre avec Ollama",
    start_date=datetime(2024, 1, 1),
    schedule=None,
    catchup=False,
    tags=["book_pipeline", "qa", "ollama", "q7"],
)
def dag_generate_question():

    # ----------------------------------------------------------
    # Task 1 — Vérifier que le dossier des résumés chapitres existe
    # ----------------------------------------------------------
    @task
    def verify_chapter_dir():
        """
        Vérifie que le dossier data/summaries/chapter/ existe.
        Produit par dag_summarize_chapters (DAG 3).

        Si il n'existe pas, la task échoue immédiatement
        avec un message clair.
        """

        if not CHAPTER_SUMMARY_DIR.exists():
            raise FileNotFoundError(
                f"Le dossier {CHAPTER_SUMMARY_DIR} n'existe pas. "
                "Il faut d'abord exécuter dag_summarize_chapters (DAG 3)."
            )

        txt_files = list(CHAPTER_SUMMARY_DIR.glob("*.txt"))
        if not txt_files:
            raise FileNotFoundError(
                f"Aucun fichier .txt trouvé dans {CHAPTER_SUMMARY_DIR}. "
                "Vérifie que dag_summarize_chapters a bien produit des résumés."
            )

        print(f"Dossier résumés chapitres trouvé : {CHAPTER_SUMMARY_DIR}")
        print(f"{len(txt_files)} fichier(s) trouvé(s).")

    # ----------------------------------------------------------
    # Task 2 — Charger les résumés par chapitre
    # ----------------------------------------------------------
    @task
    def load_chapter_summaries() -> dict:
        """
        Lit chaque fichier .txt du dossier chapter/ et retourne
        un dictionnaire { nom_fichier: texte_résumé }.

        On ne passe que les chemins (strings) via XCom pour éviter
        de surcharger la base de métadonnées Airflow avec de grands textes.

        Retourne :
        { "nom_fichier.txt": "texte du résumé..." }
        """

        summaries = {}

        for file_path in CHAPTER_SUMMARY_DIR.glob("*.txt"):
            text = file_path.read_text(encoding="utf-8")
            summaries[file_path.name] = text
            print(f"  Chargé : {file_path.name} ({len(text)} caractères)")

        print(f"\n{len(summaries)} fichier(s) chargé(s).")
        return summaries

    # ----------------------------------------------------------
    # Task 3 — Générer les questions pour chaque résumé
    # ----------------------------------------------------------
    @task
    def generate_questions(all_summaries: dict) -> dict:
        """
        Pour chaque résumé, appelle generate_questions_from_summary()
        et retourne un dictionnaire { nom_fichier: [liste de questions] }.

        Les questions sont générées par Ollama (gemma3:4b) à partir
        du résumé par chapitre de chaque livre.
        """

        all_questions = {}

        for filename, summary_text in all_summaries.items():
            print(f"\nGénération des questions pour : {filename}")
            questions = generate_questions_from_summary(summary_text)
            all_questions[filename] = questions
            print(f"  {len(questions)} question(s) générée(s).")

        return all_questions

    # ----------------------------------------------------------
    # Task 4 — Répondre aux questions avec le contexte du résumé
    # ----------------------------------------------------------
    @task
    def answer_questions(all_summaries: dict, all_questions: dict) -> dict:
        """
        Pour chaque question générée, appelle answer_question()
        en passant le résumé comme contexte.

        Ollama répond en se basant uniquement sur le contenu du livre,
        sans dériver vers des informations extérieures.

        Retourne un dictionnaire :
        {
            "nom_fichier.txt": [
                {"numero": 1, "question": "...", "reponse": "..."},
                ...
            ]
        }
        """

        all_qa_pairs = {}

        for filename, questions in all_questions.items():
            context = all_summaries.get(filename, "")
            qa_pairs = []

            print(f"\nRéponses pour : {filename}")
            for i, question in enumerate(questions, 1):
                print(f"  Réponse à Q{i} / {len(questions)}...")
                reponse = answer_question(question, context)
                qa_pairs.append({
                    "numero": i,
                    "question": question,
                    "reponse": reponse,
                })

            all_qa_pairs[filename] = qa_pairs
            print(f"  {len(qa_pairs)} paire(s) Q&A générée(s).")

        return all_qa_pairs

    # ----------------------------------------------------------
    # Task 5 — Sauvegarder les paires Q&A dans des fichiers
    # ----------------------------------------------------------
    @task
    def save_qa(all_qa_pairs: dict):
        """
        Sauvegarde les paires Q&A de chaque livre dans un fichier .txt.

        Le nom du fichier de sortie est dérivé du nom du fichier source,
        avec le suffixe _qa.txt.

        Format de sortie :
            ============================================================
            LIVRE : <nom du livre>
            Nombre de paires Q&A : <n>
            ============================================================

            Q1. <question>
            R1. <réponse>

            Q2. <question>
            R2. <réponse>
            ...

        Les fichiers sont sauvegardés dans book_pipeline/data/qa/.
        """

        QA_DIR.mkdir(parents=True, exist_ok=True)
        total = 0

        for filename, qa_pairs in all_qa_pairs.items():
            source_path = CHAPTER_SUMMARY_DIR / filename
            save_qa_pairs(source_path, qa_pairs)
            total += len(qa_pairs)

        print(f"\n✓ {total} paire(s) Q&A sauvegardée(s) au total dans {QA_DIR}")

    # -------------------------------------------------------
    # Définition du flux du DAG
    # -------------------------------------------------------

    verified = verify_chapter_dir()
    summaries = load_chapter_summaries()
    questions = generate_questions(summaries)
    qa_pairs = answer_questions(summaries, questions)
    save_qa(qa_pairs)

    # Assurer que verify_chapter_dir s'exécute en premier
    verified >> summaries


dag_generate_question()
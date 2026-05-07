# ============================================================
# DAG 1 — Parsing des livres PDF / EPUB
# ============================================================

# Ce DAG correspond à la Question 1 du projet.
# Il traduit la fonction principale parse_documents() du fichier
# parse_livres.py en un ensemble de tasks Airflow ordonnées.

# Flux des tasks :
#
#                          >> parse_pdfs  >>
# verify_input_dir >> detect_files              >> clean_and_save
#                          >> parse_epubs >>
#
# parse_pdfs et parse_epubs tournent en parallèle car indépendantes.
# clean_and_save attend les deux avant de s'exécuter.

# ============================================================

# Imports Airflow TaskFlow API
from airflow.sdk import dag, task

# datetime pour définir la date de début du DAG
from datetime import datetime

# sys et Path pour importer les fonctions depuis scripts/
import sys
from pathlib import Path

# On ajoute le dossier scripts/ au path Python
# pour pouvoir importer les fonctions de parse_livres.py
sys.path.append(str(Path(__file__).parent.parent / "book_pipeline" / "scripts"))

# On importe les fonctions élémentaires de parse_livres.py

from parse_livres import (
    parse_pdf_with_docling,
    parse_epub,
    clean_text,
    save_parsed_text,
    INPUT_DIR,
    OUTPUT_DIR,
)


# ============================================================
# Définition du DAG et de ses tasks
# ============================================================

@dag(
    dag_id="dag_parse_livres",
    description="Parse les livres PDF et EPUB et sauvegarde le texte extrait",
    start_date=datetime(2026, 1, 1),
    schedule=None,   # Déclenchement manuel uniquement
    catchup=False,            # Pas de rattrapage des runs passés
    tags=["book_pipeline", "parsing", "q1"],
)
def dag_parse_livres():


    # ----------------------------------------------------------
    # Task 1 — Vérifier que le dossier d'entrée existe
    # ----------------------------------------------------------
    @task
    def verify_input_dir():
        """
        Vérifie que le dossier d'entrée existe.

        Si INPUT_DIR n'existe pas, la task échoue immédiatement
        avec un message clair pour éviter que les tasks suivantes
        tournent pour rien.
        """

        if not INPUT_DIR.exists():
            raise FileNotFoundError(
                f"Le dossier d'entrée {INPUT_DIR} n'existe pas. "
                "Crée le dossier et ajoute tes fichiers PDF/EPUB."
            )

        print(f"Dossier d'entrée trouvé : {INPUT_DIR}")


    # ----------------------------------------------------------
    # Task 2 — Détecter et lister les fichiers PDF et EPUB
    # ----------------------------------------------------------
    @task
    def detect_files() -> dict:
        """
        Détecte et liste les fichiers PDF et EPUB dans INPUT_DIR.

        Retourne un dictionnaire avec deux listes :
        - "pdf_files" : chemins des fichiers PDF
        - "epub_files" : chemins des fichiers EPUB

        Avec @task, la valeur retournée est automatiquement
        transmise via XCom à la task suivante qui la reçoit
        en paramètre — pas besoin de xcom_push / xcom_pull.
        """

        pdf_files = []
        epub_files = []

        for file_path in INPUT_DIR.iterdir():

            if not file_path.is_file():
                continue

            extension = file_path.suffix.lower()

            if extension == ".pdf":
                pdf_files.append(str(file_path))

            elif extension == ".epub":
                epub_files.append(str(file_path))

            else:
                print(f"Fichier ignoré (format non supporté) : {file_path.name}")

        print(f"PDF détectés : {len(pdf_files)}")
        print(f"EPUB détectés : {len(epub_files)}")

        return {"pdf_files": pdf_files, "epub_files": epub_files}


    # ----------------------------------------------------------
    # Task 3a — Parser les fichiers PDF
    # ----------------------------------------------------------
    @task
    def parse_pdfs(files: dict) -> dict:
        """
        Parse tous les fichiers PDF détectés.

        Reçoit le dictionnaire retourné par detect_files(),
        appelle parse_pdf_with_docling() pour chaque PDF,
        et retourne un dictionnaire { chemin : texte_brut }.
        """

        parsed_pdfs = {}

        for file_str in files["pdf_files"]:
            file_path = Path(file_str)
            print(f"Parsing PDF : {file_path.name}")

            raw_text = parse_pdf_with_docling(file_path)
            parsed_pdfs[file_str] = raw_text

            print(f"PDF parsé : {file_path.name}")

        return parsed_pdfs


    # ----------------------------------------------------------
    # Task 3b — Parser les fichiers EPUB
    # ----------------------------------------------------------
    @task
    def parse_epubs(files: dict) -> dict:
        """
        Parse tous les fichiers EPUB détectés.

        Reçoit le dictionnaire retourné par detect_files(),
        appelle parse_epub() pour chaque EPUB,
        et retourne un dictionnaire { chemin : texte_brut }.
        """

        parsed_epubs = {}

        for file_str in files["epub_files"]:
            file_path = Path(file_str)
            print(f"Parsing EPUB : {file_path.name}")

            raw_text = parse_epub(file_path)
            parsed_epubs[file_str] = raw_text

            print(f"EPUB parsé : {file_path.name}")

        return parsed_epubs


    # ----------------------------------------------------------
    # Task 4 — Nettoyer et sauvegarder tous les textes extraits
    # ----------------------------------------------------------
    @task
    def clean_and_save(parsed_pdfs: dict, parsed_epubs: dict):
        """
        Nettoie tous les textes extraits et les sauvegarde.

        Reçoit les deux dictionnaires retournés par parse_pdfs()
        et parse_epubs(), les fusionne, puis pour chaque fichier :
        - appelle clean_text() pour nettoyer le texte brut
        - appelle save_parsed_text() pour sauvegarder dans data/parsed/

        Cette task attend automatiquement que parse_pdfs ET
        parse_epubs soient toutes les deux terminées, car elle
        reçoit leurs valeurs de retour en paramètres.
        """

        # On fusionne les deux dictionnaires en un seul
        all_parsed = {**(parsed_pdfs or {}), **(parsed_epubs or {})}

        if not all_parsed:
            raise ValueError(
                "Aucun fichier n'a été parsé. "
                "Vérifie que le dossier d'entrée contient des PDF ou EPUB."
            )

        # On crée le dossier de sortie s'il n'existe pas encore
        OUTPUT_DIR.mkdir(parents=True, exist_ok=True)

        for file_str, raw_text in all_parsed.items():
            file_path = Path(file_str)
            print(f"Nettoyage et sauvegarde : {file_path.name}")

            cleaned_text = clean_text(raw_text)
            save_parsed_text(file_path, cleaned_text)

        print(f"{len(all_parsed)} fichier(s) traité(s) et sauvegardé(s).")


    # ----------------------------------------------------------
    # Orchestration des tasks
    #
    #                           >> parse_pdfs  >>
    # verify >> detect_files >>                   >> clean_and_save
    #                           >> parse_epubs >>
    #
    # Airflow déduit automatiquement les dépendances depuis
    # les valeurs passées en paramètres entre les tasks.
    # ----------------------------------------------------------

    verify_input_dir()
    files = detect_files()
    parsed_pdfs = parse_pdfs(files)
    parsed_epubs = parse_epubs(files)
    clean_and_save(parsed_pdfs, parsed_epubs)
  
# Instanciation du DAG
dag_parse_livres()
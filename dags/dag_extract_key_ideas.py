# ============================================================
# DAG 2 — Extraction des idées clés avec Ollama
# ============================================================

# Ce DAG correspond à la Question 2 du projet.
# Il traduit la fonction principale extract_key_ideas() du fichier
# extract_key_ideas.py en un ensemble de tasks Airflow ordonnées.

# Flux des tasks :
#
# verify_parsed_dir >> split_texts >> extract_key_ideas >> save_key_ideas

# ============================================================

# Imports Airflow TaskFlow API
from airflow.sdk import dag, task

# datetime pour définir la date de début du DAG
from datetime import datetime

# sys et Path pour importer les fonctions depuis scripts/
import sys
from pathlib import Path

# On ajoute le dossier scripts/ au path Python
# pour pouvoir importer les fonctions de extract_key_ideas.py
sys.path.append(str(Path(__file__).parent.parent / "book_pipeline" / "scripts"))

# On importe les fonctions élémentaires de extract_key_ideas.py
from extract_key_ideas import (
    split_text,
    extract_key_ideas_from_chunk,
    save_key_ideas,
    PARSED_DIR,
    KEY_IDEAS_DIR,
)


# ============================================================
# Définition du DAG et de ses tasks
# ============================================================

@dag(
    dag_id="dag_extract_key_ideas",
    description="Extrait les idées clés de chaque livre avec Ollama",
    start_date=datetime(2024, 1, 1),
    schedule=None,   # Déclenchement manuel uniquement
    catchup=False,            # Pas de rattrapage des runs passés
    tags=["book_pipeline", "key_ideas", "ollama", "q2"],
)
def dag_extract_key_ideas():


    # ----------------------------------------------------------
    # Task 1 — Vérifier que le dossier parsé existe
    # ----------------------------------------------------------
    @task
    def verify_parsed_dir():
        """
        Vérifie que le dossier data/parsed/ existe.

        Ce dossier est produit par le DAG 1 (dag_parse_livres).
        Si il n'existe pas, cela signifie que le parsing
        n'a pas encore été exécuté.
        """

        if not PARSED_DIR.exists():
            raise FileNotFoundError(
                f"Le dossier {PARSED_DIR} n'existe pas. "
                "Il faut d'abord exécuter dag_parse_livres (DAG 1)."
            )

        print(f"Dossier parsé trouvé : {PARSED_DIR}")


    # ----------------------------------------------------------
    # Task 2 — Découper chaque livre en chunks
    # ----------------------------------------------------------
    @task
    def split_texts() -> dict:
        """
        Lit tous les fichiers .txt du dossier data/parsed/
        et découpe chaque livre en morceaux de taille fixe.

        Retourne un dictionnaire :
        { chemin_fichier : [chunk1, chunk2, ...] }

        C'est le même principe que split_text() dans
        extract_key_ideas.py — on ne peut pas envoyer un livre
        entier en une seule fois au modèle Ollama.
        """

        all_chunks = {}

        for file_path in PARSED_DIR.iterdir():

            if file_path.suffix.lower() != ".txt":
                continue

            print(f"Découpage en chunks : {file_path.name}")

            text = file_path.read_text(encoding="utf-8")
            chunks = split_text(text)

            all_chunks[str(file_path)] = chunks

            print(f"  {len(chunks)} chunk(s) produit(s) pour : {file_path.name}")

        if not all_chunks:
            raise ValueError(
                f"Aucun fichier .txt trouvé dans {PARSED_DIR}. "
                "Vérifie que le DAG 1 a bien été exécuté."
            )

        return all_chunks


    # ----------------------------------------------------------
    # Task 3 — Extraire les idées clés de chaque chunk
    # ----------------------------------------------------------
    @task
    def extract_key_ideas(all_chunks: dict) -> dict:
        """
        Pour chaque livre, envoie chaque chunk à Ollama
        et extrait les idées clés.

        Reçoit le dictionnaire retourné par split_texts(),
        appelle extract_key_ideas_from_chunk() sur chaque chunk,
        et retourne un dictionnaire :
        { chemin_fichier : texte_idées_clés_complet }
        """

        all_key_ideas = {}

        for file_str, chunks in all_chunks.items():
            file_path = Path(file_str)
            print(f"Extraction des idées clés : {file_path.name}")

            book_key_ideas = []

            for index, chunk in enumerate(chunks, start=1):
                print(f"  Traitement du chunk {index}/{len(chunks)}...")

                key_ideas = extract_key_ideas_from_chunk(chunk)

                # On structure le résultat avec un titre de partie
                book_key_ideas.append(f"\n# Idées clés - Partie {index}\n")
                book_key_ideas.append(key_ideas)

            # On assemble toutes les idées clés du livre en un seul texte
            all_key_ideas[file_str] = "\n\n".join(book_key_ideas)

            print(f"Idées clés extraites : {file_path.name}")

        return all_key_ideas


    # ----------------------------------------------------------
    # Task 4 — Sauvegarder les idées clés
    # ----------------------------------------------------------
    @task
    def save_all_key_ideas(all_key_ideas: dict):
        """
        Sauvegarde les idées clés de chaque livre dans un fichier .txt.

        Reçoit le dictionnaire retourné par extract_key_ideas(),
        appelle save_key_ideas() pour chaque livre,
        et sauvegarde le résultat dans data/key_ideas/.
        """

        # On crée le dossier de sortie s'il n'existe pas encore
        KEY_IDEAS_DIR.mkdir(parents=True, exist_ok=True)

        for file_str, key_ideas_text in all_key_ideas.items():
            file_path = Path(file_str)
            print(f"Sauvegarde des idées clés : {file_path.name}")

            save_key_ideas(file_path, key_ideas_text)

        print(f"{len(all_key_ideas)} fichier(s) traité(s) et sauvegardé(s).")


    # ----------------------------------------------------------
    # Orchestration des tasks
    #
    # verify_parsed_dir >> split_texts >> extract_key_ideas >> save_all_key_ideas
    #
    # ----------------------------------------------------------

    verify_parsed_dir()
    all_chunks = split_texts()
    all_key_ideas = extract_key_ideas(all_chunks)
    save_all_key_ideas(all_key_ideas)


# Instanciation du DAG
dag_extract_key_ideas()
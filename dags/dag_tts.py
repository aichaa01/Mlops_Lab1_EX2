# ============================================================
# DAG 6 — Conversion texte vers audio avec gTTS
# ============================================================

# Ce DAG correspond à la Question 6 du projet.
# Il traduit la fonction principale run_tts() du fichier
# tts.py en un ensemble de tasks Airflow ordonnées.

# Flux des tasks :
#
# verify_paragraph_dir >> clean_texts >> generate_audio

# Pourquoi gTTS et pas Coqui TTS ?
# Coqui TTS impose pandas<2.0, incompatible avec langchain-docling
# qui impose pandas>=2.1.4. gTTS n'a aucun conflit de dépendances.

# ============================================================

from airflow.sdk import dag, task
from datetime import datetime
import sys
from pathlib import Path

# Chemin correct vers les scripts — book_pipeline/scripts/
sys.path.append(str(Path(__file__).parent.parent / "book_pipeline" / "scripts"))

from tts import (
    text_to_speech,
    clean_text_for_tts,
    PARAGRAPH_SUMMARY_DIR,
    AUDIO_DIR,
)


# ============================================================
# Définition du DAG et de ses tasks
# ============================================================

@dag(
    dag_id="dag_tts",
    description="Convertit les résumés paragraphe en fichiers audio .mp3 avec gTTS",
    start_date=datetime(2024, 1, 1),
    schedule=None,
    catchup=False,
    tags=["book_pipeline", "tts", "audio", "q6"],
)
def dag_tts():


    # ----------------------------------------------------------
    # Task 1 — Vérifier que le dossier des résumés paragraphe existe
    # ----------------------------------------------------------
    @task
    def verify_paragraph_dir():
        """
        Vérifie que le dossier data/summaries/paragraph/ existe.
        Produit par dag_summarize_paragraph (DAG 5).

        Si il n'existe pas, la task échoue immédiatement
        avec un message clair.
        """

        if not PARAGRAPH_SUMMARY_DIR.exists():
            raise FileNotFoundError(
                f"Le dossier {PARAGRAPH_SUMMARY_DIR} n'existe pas. "
                "Il faut d'abord exécuter dag_summarize_paragraph (DAG 5)."
            )

        print(f"Dossier résumés paragraphe trouvé : {PARAGRAPH_SUMMARY_DIR}")


    # ----------------------------------------------------------
    # Task 2 — Nettoyer les textes pour la synthèse vocale
    # ----------------------------------------------------------
    @task
    def clean_texts() -> dict:
        """
        Lit tous les résumés paragraphe et nettoie leur contenu
        pour la synthèse vocale.

        Appelle clean_text_for_tts() sur chaque fichier .txt
        pour supprimer le Markdown résiduel (**, ##, ---, ===...)
        qu'un moteur TTS lirait mot à mot.

        Retourne un dictionnaire :
        { chemin_fichier : texte_nettoyé }
        """

        all_cleaned = {}

        for file_path in PARAGRAPH_SUMMARY_DIR.iterdir():

            if file_path.suffix.lower() != ".txt":
                continue

            print(f"Nettoyage du texte : {file_path.name}")

            raw_text = file_path.read_text(encoding="utf-8")
            cleaned = clean_text_for_tts(raw_text)

            all_cleaned[str(file_path)] = cleaned

            print(f"  Texte nettoyé : {len(cleaned)} caractères")

        if not all_cleaned:
            raise ValueError(
                f"Aucun fichier .txt trouvé dans {PARAGRAPH_SUMMARY_DIR}. "
                "Vérifie que le DAG 5 a bien été exécuté."
            )

        return all_cleaned


    # ----------------------------------------------------------
    # Task 3 — Générer les fichiers audio .mp3 avec gTTS
    # ----------------------------------------------------------
    @task
    def generate_audio(all_cleaned: dict):
        """
        Génère un fichier audio .mp3 pour chaque résumé nettoyé.

        Reçoit le dictionnaire retourné par clean_texts(),
        appelle text_to_speech() pour chaque livre,
        et sauvegarde les .mp3 dans data/audio/.

        Contrairement à Coqui TTS, gTTS n'a pas de modèle
        à initialiser — chaque appel est autonome.
        """

        # On crée le dossier de sortie s'il n'existe pas encore
        AUDIO_DIR.mkdir(parents=True, exist_ok=True)

        for file_str, cleaned_text in all_cleaned.items():
            file_path = Path(file_str)
            print(f"Synthèse vocale : {file_path.name}")

            # On retire le suffixe "_paragraph_summary" pour un nommage propre
            stem = file_path.stem.replace("_paragraph_summary", "")
            output_path = AUDIO_DIR / f"{stem}_audio.mp3"

            # On génère le fichier audio .mp3
            text_to_speech(cleaned_text, output_path)

            print(f"Fichier audio généré : {output_path.name}")

        print(f"{len(all_cleaned)} fichier(s) audio généré(s).")


    # ----------------------------------------------------------
    # Orchestration
    #
    # verify_paragraph_dir >> clean_texts >> generate_audio
    # ----------------------------------------------------------

    verify_paragraph_dir()
    all_cleaned = clean_texts()
    generate_audio(all_cleaned)


# Instanciation du DAG
dag_tts()
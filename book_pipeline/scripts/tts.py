# ============================================================
# QUESTION 6 — Conversion texte vers audio avec gTTS
# ============================================================

# Outils utilisés :
# - gTTS (Google Text-to-Speech) pour convertir le texte en audio
# - pathlib pour la gestion des chemins

# POURQUOI gTTS et pas Coqui TTS (TTS>=0.22) ?
# Coqui TTS impose pandas>=1.4,<2.0, incompatible avec
# langchain-docling qui impose pandas>=2.1.4.
# gTTS n'a aucune dépendance sur pandas → pas de conflit.

# Différences à noter par rapport à Coqui TTS :
# - Génère des .mp3 (au lieu de .wav)
# - Nécessite une connexion internet
# - Pas de modèle à charger en local → plus simple à utiliser
# - Qualité audio correcte pour un usage académique

# Installation :
# pip install gtts

# ============================================================


# pathlib pour manipuler les chemins de fichiers proprement
from pathlib import Path

# gTTS est la bibliothèque de synthèse vocale Google
from gtts import gTTS


# ============================================================
# Définition des chemins du projet
# ============================================================

# On utilise Path(__file__) pour construire des chemins absolus.
# Cela garantit que les chemins sont corrects quel que soit
# le répertoire courant au moment de l'exécution (important
# quand Airflow lance les tâches depuis un autre dossier).
BASE_DIR = Path(__file__).parent.parent

# Dossier contenant les résumés d'un paragraphe (sortie de Q5)
PARAGRAPH_SUMMARY_DIR = BASE_DIR / "data" / "summaries" / "paragraph"

# Dossier où on va sauvegarder les fichiers audio générés
AUDIO_DIR = BASE_DIR / "data" / "audio"

# Langue utilisée pour la synthèse vocale
TTS_LANGUAGE = "fr"


# ============================================================
# Fonction 1 : Convertir un texte en fichier audio .mp3
# ============================================================

def text_to_speech(text: str, output_path: Path) -> None:
    """
    Cette fonction convertit un texte en fichier audio .mp3.

    Elle utilise gTTS (Google Text-to-Speech) qui envoie
    le texte à l'API Google et retourne un fichier audio.

    Contrairement à Coqui TTS, il n'y a pas de modèle
    à initialiser : chaque appel est autonome.

    Paramètres :
    - text        : le texte à convertir en audio
    - output_path : chemin du fichier .mp3 à créer
    """

    # On crée l'objet gTTS avec le texte et la langue
    tts = gTTS(text=text, lang=TTS_LANGUAGE)

    # On sauvegarde le fichier audio au format .mp3
    tts.save(str(output_path))

    print(f"Fichier audio généré : {output_path}")


# ============================================================
# Fonction 2 : Nettoyer le texte avant la synthèse vocale
# ============================================================

def clean_text_for_tts(text: str) -> str:
    """
    Cette fonction prépare le texte pour la synthèse vocale.

    Les modèles TTS lisent mieux un texte sans caractères spéciaux
    ni formatage Markdown résiduel (**, #, tirets multiples...).

    On nettoie légèrement le texte sans en modifier le sens.
    """

    import re

    # Suppression des balises Markdown résiduelles
    text = re.sub(r'\*{1,2}', '', text)        # ** et *
    text = re.sub(r'#{1,6}\s?', '', text)       # # ## ###
    text = re.sub(r'-{2,}', ' ', text)          # --- ou --
    text = re.sub(r'={2,}', ' ', text)          # ===

    # Suppression des espaces et sauts de ligne excessifs
    text = re.sub(r'\n{2,}', ' ', text)         # Plusieurs sauts → espace
    text = re.sub(r'\s{2,}', ' ', text)         # Plusieurs espaces → un seul

    text = text.strip()

    return text


# ============================================================
# Fonction 3 : Fonction principale
# ============================================================

def run_tts():
    """
    Fonction principale de la Question 6.

    Elle automatise tout le processus :
    1. Lire tous les fichiers .txt du dossier data/summaries/paragraph
    2. Nettoyer le texte pour la synthèse vocale
    3. Générer un fichier audio .mp3 par livre avec gTTS
    4. Sauvegarder les fichiers dans data/audio
    """

    # On vérifie que le dossier d'entrée existe (produit par Q5)
    if not PARAGRAPH_SUMMARY_DIR.exists():
        raise FileNotFoundError(
            f"Le dossier {PARAGRAPH_SUMMARY_DIR} n'existe pas. "
            "Il faut d'abord exécuter summarize_paragraph.py (Q5)."
        )

    # On crée le dossier de sortie s'il n'existe pas encore
    AUDIO_DIR.mkdir(parents=True, exist_ok=True)

    print("Dossier d'entrée :", PARAGRAPH_SUMMARY_DIR)
    print("Dossier de sortie :", AUDIO_DIR)
    print("-" * 60)

    # On parcourt tous les fichiers de résumés paragraphe
    for file_path in PARAGRAPH_SUMMARY_DIR.iterdir():

        # On traite uniquement les fichiers texte
        if file_path.suffix.lower() != ".txt":
            continue

        print(f"Synthèse vocale pour : {file_path.name}")

        try:
            # On lit le résumé paragraphe produit à l'étape Q5
            raw_text = file_path.read_text(encoding="utf-8")

            # On nettoie le texte pour la synthèse vocale
            cleaned = clean_text_for_tts(raw_text)

            # On retire le suffixe "_paragraph_summary" pour un nommage propre
            # et on utilise .mp3 (format gTTS) à la place de .wav (Coqui)
            stem = file_path.stem.replace("_paragraph_summary", "")
            output_path = AUDIO_DIR / f"{stem}_audio.mp3"

            # On génère le fichier audio
            text_to_speech(cleaned, output_path)

            print(f"Traitement terminé : {file_path.name}")
            print("-" * 60)

        except Exception as e:
            print(f"Erreur avec le fichier : {file_path.name}")
            print(f"Détail de l'erreur : {e}")
            print("-" * 60)
            continue


# ============================================================
# Point d'entrée du script
# ============================================================

if __name__ == "__main__":
    run_tts()
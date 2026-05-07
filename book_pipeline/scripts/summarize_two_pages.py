# ============================================================
# QUESTION 4 — Résumé de deux pages avec Ollama
# ============================================================

# Outils utilisés :
# - Ollama (gemma:2b) pour condenser les résumés de chapitres
# - pathlib pour la gestion des chemins

# L'entrée de cette étape est la sortie de la Question 3 :
# on part des résumés de chapitres déjà produits, plus courts
# et plus structurés que le texte brut, ce qui donne
# de meilleurs résultats au modèle.

# ============================================================


# pathlib pour manipuler les chemins de fichiers proprement
from pathlib import Path

# ollama permet d'interagir avec le modèle local
import ollama


# ============================================================
# Définition des chemins du projet
# ============================================================

# Dossier contenant les résumés par chapitre (sortie de Q3)
CHAPTER_SUMMARY_DIR = Path("book_pipeline/data/summaries/chapter")

# Dossier où on va sauvegarder les résumés de deux pages
TWO_PAGE_SUMMARY_DIR = Path("book_pipeline/data/summaries/two_pages")

# Modèle local utilisé avec Ollama (même modèle que les étapes précédentes)
MODEL_NAME = "gemma3:4b"


# ============================================================
# Fonction 1 : Générer un résumé de deux pages avec Ollama
# ============================================================

def summarize_two_pages(chapter_summary_text: str) -> str:
    """
    Cette fonction prend le résumé par chapitre d'un livre
    et demande à Ollama de le condenser en un résumé de deux pages.

    On cible environ 1000 à 1200 mots, structurés en 5 à 6 paragraphes.
    L'entrée est le fichier produit par summarize_chapters.py (Q3).
    """

    prompt = f"""
Tu es un assistant spécialisé dans la synthèse de livres.

Voici le résumé détaillé par chapitre d'un livre.

Produis un résumé complet de deux pages (environ 1000 à 1200 mots) en respectant ces consignes :

- Commence par une introduction qui présente le livre et son propos général.
- Développe les idées principales en 4 à 5 paragraphes bien construits.
- Chaque paragraphe traite d'un thème ou d'une idée forte du livre.
- Termine par une conclusion qui résume la leçon ou le message central.
- Écris en français, avec des phrases fluides et bien articulées.
- Ne fais pas une liste de points : écris en prose continue.

Résumé par chapitre :
{chapter_summary_text}
"""

    response = ollama.chat(
        model=MODEL_NAME,
        messages=[
            {
                "role": "user",
                "content": prompt
            }
        ]
    )

    return response["message"]["content"]


# ============================================================
# Fonction 2 : Sauvegarder le résumé de deux pages
# ============================================================

def save_two_page_summary(file_path: Path, summary: str) -> None:
    """
    Cette fonction sauvegarde le résumé de deux pages dans un fichier .txt.
    """

    # On crée le dossier de sortie s'il n'existe pas encore
    TWO_PAGE_SUMMARY_DIR.mkdir(parents=True, exist_ok=True)

    # On retire le suffixe "_chapter_summary" ajouté par Q3
    # pour garder un nommage propre et cohérent
    stem = file_path.stem.replace("_chapter_summary", "")
    output_file = TWO_PAGE_SUMMARY_DIR / f"{stem}_two_pages_summary.txt"

    # On écrit le résumé dans le fichier avec l'encodage UTF-8
    output_file.write_text(summary, encoding="utf-8")

    print(f"Résumé deux pages sauvegardé : {output_file}")


# ============================================================
# Fonction 3 : Fonction principale
# ============================================================

def summarize_two_pages_all():
    """
    Fonction principale de la Question 4.

    Elle automatise tout le processus :
    1. Lire tous les fichiers .txt du dossier data/summaries/chapter
    2. Envoyer chaque résumé de chapitres à Ollama
    3. Demander un résumé condensé de deux pages (~1000 mots)
    4. Sauvegarder le résultat dans data/summaries/two_pages
    """

    # On vérifie que le dossier d'entrée existe (produit par Q3)
    if not CHAPTER_SUMMARY_DIR.exists():
        raise FileNotFoundError(
            f"Le dossier {CHAPTER_SUMMARY_DIR} n'existe pas. "
            "Il faut d'abord exécuter summarize_chapters.py (Q3)."
        )

    # On crée le dossier de sortie s'il n'existe pas encore
    TWO_PAGE_SUMMARY_DIR.mkdir(parents=True, exist_ok=True)

    print("Dossier d'entrée :", CHAPTER_SUMMARY_DIR)
    print("Dossier de sortie :", TWO_PAGE_SUMMARY_DIR)
    print("-" * 60)

    # On parcourt tous les fichiers de résumés de chapitres
    for file_path in CHAPTER_SUMMARY_DIR.iterdir():

        # On traite uniquement les fichiers texte
        if file_path.suffix.lower() != ".txt":
            continue

        print(f"Génération du résumé deux pages pour : {file_path.name}")

        try:
            # On lit le résumé par chapitre produit à l'étape Q3
            chapter_summary_text = file_path.read_text(encoding="utf-8")

            # On demande à Ollama de condenser en deux pages
            two_page_summary = summarize_two_pages(chapter_summary_text)

            # On sauvegarde le résultat
            save_two_page_summary(file_path, two_page_summary)

            print(f"Traitement terminé : {file_path.name}")
            print("-" * 60)

        except Exception as e:
            # Si un fichier pose problème, on affiche l'erreur
            # puis on continue avec les autres fichiers
            print(f"Erreur avec le fichier : {file_path.name}")
            print(f"Détail de l'erreur : {e}")
            print("-" * 60)
            continue


# ============================================================
# Point d'entrée du script
# ============================================================

# Cette condition permet de lancer le script directement avec :
# python3 scripts/summarize_two_pages.py
if __name__ == "__main__":
    summarize_two_pages_all()
# ============================================================
# QUESTION 5 — Résumé d'un paragraphe avec Ollama
# ============================================================

# Outils utilisés :
# - Ollama (gemma:2b) pour condenser le résumé deux pages
# - pathlib pour la gestion des chemins

# L'entrée de cette étape est la sortie de la Question 4 :
# on part du résumé deux pages déjà condensé (~1000 mots),
# ce qui permet au modèle de produire un paragraphe précis
# sans être noyé par le texte brut du livre entier.

# ============================================================


# pathlib pour manipuler les chemins de fichiers proprement
from pathlib import Path

# ollama permet d'interagir avec le modèle local
import ollama


# ============================================================
# Définition des chemins du projet
# ============================================================

# Dossier contenant les résumés deux pages (sortie de Q4)
TWO_PAGE_SUMMARY_DIR = Path("book_pipeline/data/summaries/two_pages")

# Dossier où on va sauvegarder les résumés d'un paragraphe
PARAGRAPH_SUMMARY_DIR = Path("book_pipeline/data/summaries/paragraph")

# Modèle local utilisé avec Ollama (même modèle que les étapes précédentes)
MODEL_NAME = "gemma3:4b"

# ============================================================
# Fonction 1 : Générer un résumé d'un paragraphe avec Ollama
# ============================================================

def summarize_paragraph(two_page_text: str) -> str:
    """
    Cette fonction prend le résumé deux pages d'un livre
    et demande à Ollama de le réduire à un unique paragraphe.

    L'entrée est courte (~1000 mots), donc pas besoin de chunking.
    On cible 5 à 8 phrases qui capturent l'essentiel du livre.
    """

    prompt = f"""
Tu es un assistant spécialisé dans la synthèse de livres.

Voici le résumé de deux pages d'un livre.

Produis un résumé d'un seul paragraphe en respectant ces consignes :

- Écris entre 5 et 8 phrases maximum.
- Capture l'idée centrale du livre, son message principal et sa valeur ajoutée.
- Écris en français, avec des phrases claires et fluides.
- Ne fais pas de liste, écris un seul bloc de texte continu.
- Ce paragraphe doit pouvoir se lire seul et donner envie de lire le livre.

Résumé deux pages :
{two_page_text}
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
# Fonction 2 : Sauvegarder le résumé d'un paragraphe
# ============================================================

def save_paragraph_summary(file_path: Path, summary: str) -> None:
    """
    Cette fonction sauvegarde le résumé d'un paragraphe dans un fichier .txt.
    """

    # On crée le dossier de sortie s'il n'existe pas encore
    PARAGRAPH_SUMMARY_DIR.mkdir(parents=True, exist_ok=True)

    # On retire le suffixe "_two_pages_summary" ajouté par Q4
    # pour garder un nommage propre et cohérent
    stem = file_path.stem.replace("_two_pages_summary", "")
    output_file = PARAGRAPH_SUMMARY_DIR / f"{stem}_paragraph_summary.txt"

    # On écrit le résumé dans le fichier avec l'encodage UTF-8
    output_file.write_text(summary, encoding="utf-8")

    print(f"Résumé paragraphe sauvegardé : {output_file}")


# ============================================================
# Fonction 3 : Fonction principale
# ============================================================

def summarize_paragraph_all():
    """
    Fonction principale de la Question 5.

    Elle automatise tout le processus :
    1. Lire tous les fichiers .txt du dossier data/summaries/two_pages
    2. Envoyer chaque résumé deux pages à Ollama
    3. Demander un résumé condensé d'un seul paragraphe (5 à 8 phrases)
    4. Sauvegarder le résultat dans data/summaries/paragraph
    """

    # On vérifie que le dossier d'entrée existe (produit par Q4)
    if not TWO_PAGE_SUMMARY_DIR.exists():
        raise FileNotFoundError(
            f"Le dossier {TWO_PAGE_SUMMARY_DIR} n'existe pas. "
            "Il faut d'abord exécuter summarize_two_pages.py (Q4)."
        )

    # On crée le dossier de sortie s'il n'existe pas encore
    PARAGRAPH_SUMMARY_DIR.mkdir(parents=True, exist_ok=True)

    print("Dossier d'entrée :", TWO_PAGE_SUMMARY_DIR)
    print("Dossier de sortie :", PARAGRAPH_SUMMARY_DIR)
    print("-" * 60)

    # On parcourt tous les fichiers de résumés deux pages
    for file_path in TWO_PAGE_SUMMARY_DIR.iterdir():

        # On traite uniquement les fichiers texte
        if file_path.suffix.lower() != ".txt":
            continue

        print(f"Génération du résumé paragraphe pour : {file_path.name}")

        try:
            # On lit le résumé deux pages produit à l'étape Q4
            two_page_text = file_path.read_text(encoding="utf-8")

            # On demande à Ollama de condenser en un paragraphe
            paragraph_summary = summarize_paragraph(two_page_text)

            # On sauvegarde le résultat
            save_paragraph_summary(file_path, paragraph_summary)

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
# python3 scripts/summarize_paragraph.py
if __name__ == "__main__":
    summarize_paragraph_all()
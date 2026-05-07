# ============================================================
# QUESTION 3 — Résumé étoffé par chapitre avec Ollama
# ============================================================

# Outils utilisés :
# - Ollama (gemma:2b) pour générer les résumés localement
# - re (regex) pour détecter les chapitres dans le texte parsé
# - pathlib pour la gestion des chemins

# ============================================================

# pathlib pour manipuler les chemins de fichiers proprement
from pathlib import Path

# re permet de chercher des patterns de chapitres dans le texte
import re

# ollama permet d'interagir avec le modèle local
import ollama


# ============================================================
# Définition des chemins du projet
# ============================================================

# Dossier contenant les textes déjà parsés (sortie de parse_livres.py)
PARSED_DIR = Path("book_pipeline/data/parsed")

# Dossier où on va sauvegarder les résumés par chapitre
CHAPTER_SUMMARY_DIR = Path("book_pipeline/data/summaries/chapter")

# Modèle local utilisé avec Ollama (même modèle que extract_key_ideas.py)
MODEL_NAME = "gemma3:4b"


# ============================================================
# Fonction 1 : Détecter les chapitres dans le texte
# ============================================================

def detect_chapters(text: str) -> list:
    """
    Cette fonction découpe le texte en chapitres.

    Elle cherche dans le texte des marqueurs de chapitres courants :
    - "Chapter 1", "Chapter I", "CHAPTER ONE"
    - "Chapitre 1", "Chapitre I"
    - "PART 1", "PARTIE 1"
    - Lignes entièrement en majuscules (souvent des titres)

    Si aucun marqueur n'est trouvé, la fonction fait un fallback
    en découpant le texte en blocs de taille fixe,
    comme split_text() dans extract_key_ideas.py.
    """

    # Pattern regex qui couvre les formes de titres de chapitres les plus courantes
    # On cherche des lignes qui ressemblent à un début de chapitre
    chapter_pattern = re.compile(
        r'(?m)^(?:'
        r'chapter\s+[\dIVXivx\w]+'        # "Chapter 1", "Chapter IV"
        r'|chapitre\s+[\dIVXivx\w]+'      # "Chapitre 1", "Chapitre IV"
        r'|part\s+[\dIVXivx\w]+'          # "Part 1", "Part Two"
        r'|partie\s+[\dIVXivx\w]+'        # "Partie 1"
        r'|[A-Z][A-Z\s]{4,50}$'           # Ligne entière en majuscules (min 5 cars)
        r')',
        re.IGNORECASE
    )

    # On cherche toutes les positions des titres de chapitres dans le texte
    matches = list(chapter_pattern.finditer(text))

    # Si aucun chapitre détecté : fallback en blocs de taille fixe
    if len(matches) < 2:
        print("  Aucun chapitre détecté — découpage en blocs de taille fixe.")
        return split_into_blocks(text)

    # On découpe le texte à chaque position de titre trouvée
    chapters = []

    for i, match in enumerate(matches):

        # Le début de ce chapitre est la position du titre trouvé
        start = match.start()

        # La fin de ce chapitre est le début du chapitre suivant
        # Pour le dernier chapitre, on va jusqu'à la fin du texte
        end = matches[i + 1].start() if i + 1 < len(matches) else len(text)

        # On extrait le contenu du chapitre
        chapter_text = text[start:end].strip()

        # On garde seulement les chapitres qui ont un contenu réel
        if chapter_text:
            chapters.append(chapter_text)

    print(f"  {len(chapters)} chapitre(s) détecté(s).")
    return chapters


# ============================================================
# Fonction 2 : Fallback — découper en blocs de taille fixe
# ============================================================

def split_into_blocks(text: str, max_chars: int = 6000) -> list:
    """
    Cette fonction découpe le texte en blocs de taille fixe.

    C'est le même principe que split_text() dans extract_key_ideas.py.
    On l'utilise ici comme fallback quand aucun chapitre n'est détecté.
    """

    blocks = []

    for i in range(0, len(text), max_chars):
        block = text[i:i + max_chars]
        if block.strip():
            blocks.append(block.strip())

    return blocks


# ============================================================
# Fonction 3 : Résumer un seul chapitre avec Ollama
# ============================================================

def summarize_chapter(chapter_text: str, chapter_index: int) -> str:
    """
    Cette fonction envoie un chapitre à Ollama
    et demande un résumé étoffé et structuré.

    Le résumé demandé contient :
    - Le thème principal du chapitre
    - Les points clés développés
    - Les exemples ou anecdotes notables
    """

    prompt = f"""
Tu es un assistant spécialisé dans l'analyse et le résumé de livres.

Voici le contenu du chapitre {chapter_index} d'un livre.

Produis un résumé étoffé de ce chapitre en respectant la structure suivante :

1. **Thème principal** : en une phrase, de quoi parle ce chapitre ?
2. **Points clés** : liste les idées importantes développées dans ce chapitre.
3. **Exemples ou anecdotes** : cite les exemples concrets ou histoires mentionnés.
4. **Ce qu'il faut retenir** : en 2 à 3 phrases, quelle est la leçon principale ?

Consignes :
- Écris en français.
- Sois précis et complet, ce n'est pas un simple résumé court.
- Utilise le format demandé ci-dessus.

Texte du chapitre :
{chapter_text}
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
# Fonction 4 : Orchestrer le résumé d'un livre entier par chapitre
# ============================================================

def summarize_book_by_chapter(file_path: Path) -> str:
    """
    Cette fonction gère tout le processus pour un livre :

    1. Lire le fichier texte parsé
    2. Détecter les chapitres
    3. Résumer chaque chapitre avec Ollama
    4. Assembler tous les résumés en un seul document
    """

    # On lit le contenu du fichier texte parsé
    text = file_path.read_text(encoding="utf-8")

    # On détecte les chapitres dans le texte
    chapters = detect_chapters(text)

    # Cette liste va contenir les résumés de chaque chapitre
    all_chapter_summaries = []

    # On traite chaque chapitre un par un
    for index, chapter_text in enumerate(chapters, start=1):

        print(f"  Résumé du chapitre {index}/{len(chapters)}...")

        # On envoie le chapitre à Ollama pour résumé
        chapter_summary = summarize_chapter(chapter_text, index)

        # On ajoute un titre de section pour bien séparer les chapitres
        all_chapter_summaries.append(f"{'=' * 60}")
        all_chapter_summaries.append(f"CHAPITRE {index}")
        all_chapter_summaries.append(f"{'=' * 60}")
        all_chapter_summaries.append(chapter_summary)

    # On assemble tous les résumés en un seul texte
    return "\n\n".join(all_chapter_summaries)


# ============================================================
# Fonction 5 : Sauvegarder le résumé par chapitre
# ============================================================

def save_chapter_summary(file_path: Path, summary: str) -> None:
    """
    Cette fonction sauvegarde le résumé par chapitre dans un fichier .txt.
    """

    # On crée le dossier de sortie s'il n'existe pas encore
    CHAPTER_SUMMARY_DIR.mkdir(parents=True, exist_ok=True)

    # Nom du fichier de sortie basé sur le nom du livre
    output_file = CHAPTER_SUMMARY_DIR / f"{file_path.stem}_chapter_summary.txt"

    # On écrit le résumé dans le fichier
    output_file.write_text(summary, encoding="utf-8")

    print(f"  Résumé sauvegardé : {output_file}")


# ============================================================
# Fonction 6 : Fonction principale — Q3
# ============================================================

def run_chapter_summaries():
    """
    Fonction principale de la Question 3.

    Elle automatise tout le processus :
    1. Lire tous les fichiers .txt du dossier data/parsed
    2. Détecter les chapitres dans chaque livre
    3. Résumer chaque chapitre avec Ollama
    4. Sauvegarder le résultat dans data/summaries/chapter
    """

    # On vérifie que le dossier d'entrée existe
    if not PARSED_DIR.exists():
        raise FileNotFoundError(
            f"Le dossier {PARSED_DIR} n'existe pas. "
            "Il faut d'abord exécuter parse_livres.py."
        )

    # On crée le dossier de sortie s'il n'existe pas encore
    CHAPTER_SUMMARY_DIR.mkdir(parents=True, exist_ok=True)

    print("Dossier d'entrée :", PARSED_DIR)
    print("Dossier de sortie :", CHAPTER_SUMMARY_DIR)
    print("-" * 60)

    # On parcourt tous les fichiers .txt du dossier parsé
    for file_path in PARSED_DIR.iterdir():

        # On traite uniquement les fichiers texte
        if file_path.suffix.lower() != ".txt":
            continue

        print(f"Traitement du livre : {file_path.name}")

        try:
            # On résume le livre chapitre par chapitre
            chapter_summary = summarize_book_by_chapter(file_path)

            # On sauvegarde le résultat
            save_chapter_summary(file_path, chapter_summary)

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
# python3 scripts/summarize.py
if __name__ == "__main__":
    run_chapter_summaries()
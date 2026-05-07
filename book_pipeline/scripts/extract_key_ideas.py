# ============================================================
# QUESTION 2 — Extraction des idées clés avec Ollama
# ============================================================

from pathlib import Path
import ollama


# Dossier contenant les textes déjà parsés
BASE_DIR = Path(__file__).parent.parent
PARSED_DIR = BASE_DIR / "data" / "parsed"

# Dossier où on va sauvegarder les idées clés
KEY_IDEAS_DIR = BASE_DIR / "data" / "key_ideas"

# Modèle local utilisé avec Ollama
MODEL_NAME = "gemma3:4b"


def split_text(text: str, max_chars: int = 6000) -> list:
    """
    Cette fonction découpe le texte en morceaux.
    C'est important parce qu'un livre entier est souvent trop long
    pour être envoyé en une seule fois au modèle.
    """

    chunks = []

    for i in range(0, len(text), max_chars):
        chunk = text[i:i + max_chars]
        chunks.append(chunk)

    return chunks


def extract_key_ideas_from_chunk(chunk: str) -> str:
    """
    Cette fonction envoie un morceau de texte à Ollama
    et demande au modèle d'extraire les idées clés.
    """

    prompt = f"""
Tu es un assistant spécialisé dans l'analyse de livres.

À partir du texte suivant, extrais les idées clés les plus importantes, juste les idées principales,
ceux sur lesquels le livre insiste le plus et l'idée centrale du livre repose sur.

Consignes :
- Donne uniquement les idées importantes.
- Écris en français.
- Utilise des phrases claires et courtes.
- Ne fais pas un résumé complet.
- Présente le résultat sous forme de tirets.

Texte :
{chunk}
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


def extract_key_ideas_for_file(file_path: Path) -> str:
    """
    Cette fonction lit un fichier texte parsé,
    le découpe en morceaux,
    puis extrait les idées clés de chaque morceau.
    """

    text = file_path.read_text(encoding="utf-8")

    chunks = split_text(text)

    all_key_ideas = []

    for index, chunk in enumerate(chunks, start=1):
        print(f"Traitement du morceau {index}/{len(chunks)}")

        key_ideas = extract_key_ideas_from_chunk(chunk)

        all_key_ideas.append(f"\n# Idées clés - Partie {index}\n")
        all_key_ideas.append(key_ideas)

    return "\n\n".join(all_key_ideas)


def save_key_ideas(file_path: Path, key_ideas: str) -> None:
    """
    Cette fonction sauvegarde les idées clés dans un fichier .txt.
    """

    KEY_IDEAS_DIR.mkdir(parents=True, exist_ok=True)

    output_file = KEY_IDEAS_DIR / f"{file_path.stem}_key_ideas.txt"

    output_file.write_text(key_ideas, encoding="utf-8")

    print(f"Idées clés sauvegardées : {output_file}")


def extract_key_ideas():
    """
    Fonction principale de l'étape 2.

    Elle lit tous les fichiers .txt du dossier data/parsed,
    extrait les idées clés avec Ollama,
    puis sauvegarde le résultat dans data/key_ideas.
    """

    if not PARSED_DIR.exists():
        raise FileNotFoundError(
            f"Le dossier {PARSED_DIR} n'existe pas. "
            "Il faut d'abord exécuter l'étape de parsing."
        )

    KEY_IDEAS_DIR.mkdir(parents=True, exist_ok=True)

    for file_path in PARSED_DIR.iterdir():

        if file_path.suffix.lower() != ".txt":
            continue

        print(f"Extraction des idées clés pour : {file_path.name}")

        key_ideas = extract_key_ideas_for_file(file_path)

        save_key_ideas(file_path, key_ideas)

        print("-" * 60)


if __name__ == "__main__":
    extract_key_ideas()
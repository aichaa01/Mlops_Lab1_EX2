# ============================================================
# QUESTION 7 — Génération de Q&A avec Ollama
# ============================================================
#
# Ce script implémente la génération de paires Question/Réponse
# pour chaque livre, à partir des résumés par chapitre.
# Outils utilisés :
# - Ollama (gemma3:4b) pour générer les questions et les réponses
# - pathlib pour la gestion des chemins
# - re pour parser les questions numérotées
#
# Flux :
#   résumé_chapitre → [generate_questions_from_summary] → liste de questions
#   question + contexte → [answer_question] → réponse
#   liste de Q&A → [save_qa_pairs] → fichier .txt
# ============================================================

from pathlib import Path
import re
import ollama


# ============================================================
# Définition des chemins du projet
# ============================================================

# Dossier contenant les résumés par chapitre (sortie de DAG 3)
CHAPTER_SUMMARY_DIR = Path("book_pipeline/data/summaries/chapter")

# Dossier où on va sauvegarder les paires Q&A
QA_DIR = Path("book_pipeline/data/qa")

# Modèle local utilisé avec Ollama
MODEL_NAME = "gemma3:4b"

# Nombre minimum de questions à générer par livre
MIN_QUESTIONS = 20


# ============================================================
# Fonction 1 : Générer des questions à partir d'un résumé
# ============================================================

def generate_questions_from_summary(summary_text: str) -> list:
    """
    Envoie le résumé à Ollama et lui demande de générer
    au moins 20 questions pertinentes sur le contenu du livre.

    Les questions sont de types variés :
    - Compréhension (Qu'est-ce que ...)
    - Analyse (Pourquoi ...)
    - Application (Comment appliquer ...)
    - Synthèse (Quelles sont les idées principales ...)

    Retourne une liste de chaînes de caractères (les questions).
    """

    prompt = f"""Tu es un assistant pédagogique expert.
À partir du résumé suivant, génère EXACTEMENT {MIN_QUESTIONS} questions pertinentes et variées.
Ces questions doivent couvrir les idées principales, les concepts clés et les applications pratiques du livre.

Utilise ce format STRICT, une question par ligne :
1. [question]
2. [question]
...
{MIN_QUESTIONS}. [question]

Ne génère rien d'autre que la liste numérotée.

RÉSUMÉ :
{summary_text[:4000]}
"""

    response = ollama.chat(
        model=MODEL_NAME,
        messages=[{"role": "user", "content": prompt}],
    )

    raw_text = response["message"]["content"]

    # Parser les questions numérotées
    questions = _parse_numbered_list(raw_text)

    # Si le parsing échoue, fallback : on découpe par lignes non vides
    if len(questions) < 5:
        lines = [line.strip() for line in raw_text.split("\n") if line.strip()]
        questions = [line for line in lines if "?" in line or line[0].isdigit()]

    print(f"  {len(questions)} question(s) extraite(s) depuis la réponse Ollama.")
    return questions


# ============================================================
# Fonction 2 : Répondre à une question avec un contexte
# ============================================================

def answer_question(question: str, context: str) -> str:
    """
    Envoie la question à Ollama accompagnée du résumé comme contexte.
    Ollama répond en s'appuyant uniquement sur ce contexte.

    Cela garantit que les réponses restent ancrées dans le contenu
    du livre et ne dérivent pas vers des informations extérieures.

    Retourne la réponse sous forme de chaîne de caractères.
    """

    prompt = f"""Tu es un assistant expert qui répond à des questions sur des livres.
Réponds à la question suivante en te basant UNIQUEMENT sur le contexte fourni.
Sois précis, concis et utile. Réponds en 2-4 phrases maximum.

CONTEXTE :
{context[:3000]}

QUESTION : {question}

RÉPONSE :"""

    response = ollama.chat(
        model=MODEL_NAME,
        messages=[{"role": "user", "content": prompt}],
    )

    return response["message"]["content"].strip()


# ============================================================
# Fonction 3 : Sauvegarder les paires Q&A dans un fichier
# ============================================================

def save_qa_pairs(source_file_path: Path, qa_pairs: list):
    """
    Sauvegarde les paires Q&A dans un fichier texte structuré.

    Le nom du fichier de sortie est dérivé du nom du fichier source
    (résumé par chapitre), avec le suffixe _qa.txt.

    Format de sortie :
        =============================================
        LIVRE : <nom du livre>
        =============================================

        Q1. <question>
        R1. <réponse>

        Q2. <question>
        R2. <réponse>
        ...

    Le fichier est encodé en UTF-8.
    """

    QA_DIR.mkdir(parents=True, exist_ok=True)

    # Dériver le nom du fichier de sortie depuis le fichier source
    stem = Path(source_file_path).stem
    # Enlever le suffixe _chapter_summary si présent
    stem = stem.replace("_chapter_summary", "").replace("_summary", "")
    output_path = QA_DIR / f"{stem}_qa.txt"

    lines = []
    lines.append("=" * 60)
    lines.append(f"LIVRE : {stem}")
    lines.append(f"Nombre de paires Q&A : {len(qa_pairs)}")
    lines.append("=" * 60)
    lines.append("")

    for pair in qa_pairs:
        num = pair.get("numero", "?")
        question = pair.get("question", "").strip()
        reponse = pair.get("reponse", "").strip()

        lines.append(f"Q{num}. {question}")
        lines.append(f"R{num}. {reponse}")
        lines.append("")

    output_path.write_text("\n".join(lines), encoding="utf-8")
    print(f"  Q&A sauvegardées → {output_path}")


# ============================================================
# Fonction utilitaire : parser une liste numérotée
# ============================================================

def _parse_numbered_list(text: str) -> list:
    """
    Extrait les éléments d'une liste numérotée du type :
        1. Question un ?
        2. Question deux ?

    Retourne une liste de chaînes (sans les numéros).
    """
    pattern = re.compile(r"^\s*\d+[\.\)]\s+(.+)$", re.MULTILINE)
    matches = pattern.findall(text)
    return [m.strip() for m in matches if m.strip()]


# ============================================================
# Point d'entrée pour test direct (hors Airflow)
# ============================================================

if __name__ == "__main__":
    print("=== Test de generate_questions.py ===")

    if not CHAPTER_SUMMARY_DIR.exists():
        print(f"ERREUR : {CHAPTER_SUMMARY_DIR} n'existe pas.")
        print("Lance d'abord le DAG dag_summarize_chapters.")
    else:
        for summary_file in CHAPTER_SUMMARY_DIR.glob("*.txt"):
            
            summary_text = summary_file.read_text(encoding="utf-8")

            questions = generate_questions_from_summary(summary_text)
            

            qa_pairs = []
            for i, q in enumerate(questions, 1):
                
                r = answer_question(q, summary_text)
                qa_pairs.append({"numero": i, "question": q, "reponse": r})

            save_qa_pairs(summary_file, qa_pairs)

  